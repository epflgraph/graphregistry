# graphregistry/adapters/persistence/mysql/repositories/rpo_indexdeploy_.py
# Deploy GraphSearch materialized tables between two schemas on one MySQL engine.
# The adapter compares business keys and common business payload columns, writes
# independent forward and rollback gzip artifacts, and can evaluate or directly
# apply the same diff. Source/target metadata stays untouched, each generated
# file has its own transaction, and callers receive the root containing patch/
# and rollback/ rather than either child directory. Generation also supports an
# introspection-only exact dry-run, resumable non-empty artifact pairs, and selectable
# live or plain row progress without changing generated SQL or its deterministic topology.
# Optional local timestamps and shared consoles affect operator messages only, never artifact contents.
# Operations over patch_max_rows warn and skip only their physical table; each public generation call
# exposes fresh pair/table totals and ignored reasons while unrelated failures remain fatal.
from __future__ import annotations
from contextlib import nullcontext
from datetime import datetime
import gzip
from itertools import chain
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
from typing import Callable, TYPE_CHECKING, Iterator, TextIO
import rich
from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.rule import Rule
from graphdb.adapters.rendering.rdr_sqlquery import print_sql
from pymysql.converters import escape_string
from graphregistry.application.ports.repositories.prt_indexdeploy import (
    IndexDeployRepository,
    IndexTableSpec,
)
from graphregistry.common.dbstruct import resolve_sql_query, sql_queries_paths

# Import configuration and database protocols only for static annotations.
if TYPE_CHECKING:
    from graphregistry.application.ports.repositories.prt_databaseclient import DatabaseClient
    from graphregistry.common.config import GlobalConfig

# Carry the externally inspectable outcome of one public patch-generation call.
# A fresh instance is assigned for every call, pair totals count only completed tables,
# and insertion-ordered ignored reasons let scripts display every skipped physical table.
#==================#
# Class Definition #
#==================#
class GenerationReport:

    # Public Method: Initialize an empty report or retain the count from a newly started public run.
    # Mutable ignored state belongs to this instance, preventing one generation from leaking into another.
    def __init__(self, selected_tables: int = 0) -> None:
        self.selected_tables = selected_tables
        self.completed_tables = 0
        self.planned_tables = 0
        self.generated_pairs = 0
        self.resumed_pairs = 0
        self.ignored_tables: dict[str, str] = {}

    # Public Method: Record one cap reason per physical table without hiding its first cause.
    def ignore(self, table_name: str, reason: str) -> None:
        self.ignored_tables.setdefault(table_name, reason)

# Identify only operation-cap skips, separating their controlled continuation from real failures.
# Streamed pair writers attach their two new artifact paths so generation can remove exactly those
# untrusted files while preflight failures and resumed/preexisting artifacts remain untouched.
#==================#
# Class Definition #
#==================#
class _PatchCapExceeded(RuntimeError):

    # Public Method: Retain the physical table, operation, observed count, cap, and cleanup scope.
    def __init__(
        self,
        table_name: str,
        operation: str,
        observed_count: int,
        patch_max_rows: int,
    ) -> None:
        super().__init__(table_name, operation, observed_count, patch_max_rows)
        self.table_name = table_name
        self.operation = operation
        self.observed_count = observed_count
        self.patch_max_rows = patch_max_rows
        self.cleanup_paths: tuple[Path, ...] = ()

    # Public Method: Mark only newly streamed current-operation files as untrusted and removable.
    def mark_artifacts_for_cleanup(self, forward_path: Path, rollback_path: Path) -> None:
        self.cleanup_paths = (forward_path, rollback_path)

# Report generation through Rich's small add_task/update interface without opening
# a live terminal display. Each task emits one start and one idempotent completion
# line; periodic updates use an injected monotonic clock and never sleep, making the
# seam suitable for redirected nohup logs as well as deterministic unit tests.
#==================#
# Class Definition #
#==================#
class _PlainProgress:

    # Public Method: Retain the adapter logger, throttling interval, and monotonic clock.
    # No output occurs until a caller adds a task, and task state stays local to this display.
    def __init__(
        self,
        log: Callable[[str, str], None],
        interval: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._log = log
        self._interval = interval
        self._clock = clock
        self._tasks: dict[TaskID, dict] = {}

    # Public Method: Register one operation direction and immediately expose its known or unknown total.
    # Rich-compatible extra task options are accepted and ignored because plain output has no bar styling.
    def add_task(self, description: str, total: int | None = None, **kwargs) -> TaskID:
        task_id = TaskID(len(self._tasks))
        self._tasks[task_id] = {
            "completed"  : 0,
            "description": description,
            "finished"   : False,
            "last_emit"  : self._clock(),
            "total"      : total,
        }
        total_label = f"{total:,} rows" if total is not None else "unknown"
        self._log("bright_black", f"📊 {description}: started; total={total_label}")
        return task_id

    # Public Method: Accumulate actual retrieved rows and emit at most one throttled intermediate entry.
    # Completed tasks ignore later calls so their final count cannot be duplicated by downstream batching.
    def update(self, task_id: TaskID, advance: float = 0.0, **kwargs) -> None:
        task = self._tasks[task_id]
        if task["finished"]:
            return
        task["completed"] += advance
        now = self._clock()
        if now - task["last_emit"] < self._interval:
            return
        task["last_emit"] = now
        self._log("bright_black", f"📊 {task['description']}: processed {self._row_status(task)}")

    # Public Method: Emit the authoritative row total exactly once when its stream has finished.
    # Unknown totals therefore receive the same completion guarantee as preflight-counted tasks.
    def complete_task(self, task_id: TaskID) -> None:
        task = self._tasks[task_id]
        if task["finished"]:
            return
        task["finished"] = True
        self._log("green", f"✅ {task['description']}: completed {self._row_status(task)}")

    # Internal Method: Format known totals with percentages and unknown totals with completed rows only.
    @staticmethod
    def _row_status(task: dict) -> str:
        completed = task["completed"]
        total = task["total"]
        if total is None:
            return f"{completed:,.0f} rows (total unknown)"
        percent = completed / total * 100 if total else 100.0
        return f"{completed:,.0f}/{total:,} rows ({percent:.1f}%)"

# Coordinate same-server diffs through the injected client and patch configuration.
# Forward/rollback artifacts synchronize only business keys and common payload while
# production identity/processing metadata stays untouched; record_deleted remains
# ordinary payload, and each non-empty file has an independent transaction.
#==================#
# Class Definition #
#==================#
class MySQLIndexDeploy(IndexDeployRepository):
    META_COLUMNS = frozenset(
        {
            "row_id",
            "to_process",
            "deleted",
            "last_date_cached",
            "checksum_val",
        }
    )

    # Public Method: Retain the injected database client, rendering options, and progress policy.
    # SQL is not executed during construction. Invalid output modes fail immediately; auto resolves
    # against real stdout terminal status so unattended default runs never select live ANSI bars.
    def __init__(
        self,
        db: DatabaseClient,
        glbcfg: GlobalConfig,
        debug: bool = False,
        use_unhex: bool = False,
        output_mode: str = "auto",
        include_timestamps: bool = False,
        console: Console | None = None,
    ) -> None:
        if output_mode not in {"auto", "interactive", "log"}:
            raise ValueError("output_mode must be one of: auto, interactive, log.")
        self.db = db
        self.glbcfg = glbcfg
        self.debug = debug
        self.use_unhex = use_unhex
        self.output_mode = output_mode
        self.include_timestamps = include_timestamps
        self.console = console
        self.last_generation_report = GenerationReport()

        # Rich exposes forced terminal selection at construction; propagate explicit interactivity to shared consoles.
        if output_mode == "interactive" and self.console is not None:
            self.console._force_terminal = True
        interactive = output_mode == "interactive" or (output_mode == "auto" and sys.stdout.isatty())
        self.effective_output_mode = "interactive" if interactive else "log"

    # Internal Method: Prefix an operator message only when local timestamps were explicitly enabled.
    def _message_text(self, message: str) -> str:
        if not self.include_timestamps:
            return message
        return f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {message}"

    # Internal Method: Render through an injected recording console or preserve module-level Rich output.
    def _emit(self, *objects, **kwargs) -> None:
        if self.console is None:
            rich.print(*objects, **kwargs)
            return
        self.console.print(*objects, **kwargs)

    # Internal Method: Emit one consistently coloured operational status message.
    def _log(self, color: str, message: str) -> None:
        self._emit(f"[{color}]{self._message_text(message)}[/{color}]")

    # Internal Method: Separate one deployment phase or physical table with a visible heading.
    def _section(self, title: str) -> None:
        self._emit()
        self._emit(Rule(
            f"[bold cyan]{self._message_text(title)}[/bold cyan]",
            style="bright_black",
        ))

    # Public Method: Count every requested table diff without modifying either schema.
    # Tables are resolved independently so the returned mapping retains the
    # physical table names and real insert, delete, and changed-row totals.
    def create_patch(
        self,
        source_engine: str,
        target_engine: str,
        table_specs: list[IndexTableSpec],
        actions: tuple[str, ...] = (),
        schema_overrides: dict[str, str] | None = None,
    ) -> dict[str, dict[str, int]]:
        self._require_same_server(source_engine, target_engine)
        results: dict[str, dict[str, int]] = {}

        # Evaluate each requested physical table and preserve its operation counts.
        for spec in table_specs:
            table_name = self._table_name(spec)
            self._section(f"🔍 Evaluating {table_name}")
            results[table_name] = self.count_table_changes(
                source_engine    = source_engine,
                target_engine    = target_engine,
                spec             = spec,
                schema_overrides = schema_overrides,
            )
        return results

    # Public Method: Apply the live same-server diff only when commit was requested.
    # Evaluation-only action sets return before any table introspection or write.
    def apply_patch(
        self,
        source_engine: str,
        target_engine: str,
        table_specs: list[IndexTableSpec],
        actions: tuple[str, ...] = (),
        schema_overrides: dict[str, str] | None = None,
    ) -> None:
        self._require_same_server(source_engine, target_engine)

        # Preserve the explicit commit gate for callers using this adapter directly.
        if "commit" not in actions:
            self._log("yellow", "No 'commit' in actions; patch not applied.")
            return

        # Resolve, compare, and write one table at a time in replace/insert/delete order.
        for spec in table_specs:
            self.commit_table_changes(
                source_engine    = source_engine,
                target_engine    = target_engine,
                spec             = spec,
                actions          = actions,
                schema_overrides = schema_overrides,
            )

    # Public Method: Apply existing forward artifacts to the selected target schema.
    # Missing operation files are legitimate zero-row operations. Existing files
    # are decompressed to temporary SQL and executed in replace/insert/delete order;
    # a false executor result raises instead of being reported as success. Dry-run
    # only reads snippets and returns zero applied-file counts.
    def apply_patch_files(
        self,
        patch_dir: Path,
        target_engine: str,
        target_schema: str,
        table_specs: list[IndexTableSpec],
        dry_run: bool = False,
    ) -> dict[str, int]:
        if not patch_dir.is_dir():
            raise FileNotFoundError(f"Patch directory does not exist: {patch_dir}")
        applied = {"replace": 0, "insert": 0, "delete": 0}
        mode_label = "DRY-RUN — no SQL writes" if dry_run else "EXECUTE — apply forward SQL"
        self._section("📥 GraphSearch forward patch application")
        self._log("cyan", f"📁 Artifact directory: {patch_dir}")
        self._log("cyan", f"🎯 Target: {target_engine} / {target_schema}")
        self._log("yellow" if dry_run else "magenta", f"🧭 Mode: {mode_label}")

        # Validate every selected destination before considering its operation files.
        for spec in table_specs:
            table_name = self._table_name(spec)
            self._section(f"🗄️ {table_name}")
            if not self.db.table_exists(
                engine_name = target_engine,
                schema_name = target_schema,
                table_name  = table_name,
            ):
                raise FileNotFoundError(
                    f"Required target table is missing: {target_schema}.{table_name}"
                )

            # Each operation is a separate transaction and no cross-file atomicity is implied.
            for op in ("replace", "insert", "delete"):
                file_path = patch_dir / f"{table_name}_{op.upper()}.sql.gz"
                if not file_path.exists():
                    continue
                self._log(
                    "cyan" if dry_run else "magenta",
                    f"{'Dry-run' if dry_run else 'Applying'} {file_path.name} "
                    f"for target {target_schema}",
                )

                # Inspection has no database write side effects and needs no temporary SQL file.
                if dry_run:
                    with gzip.open(file_path, "rt", encoding="utf-8") as gz:
                        snippet = gz.read(256)
                    self._log("cyan", f"{file_path.name}: {snippet}")
                    continue

                # Materialize the gzip beside the artifacts and always remove the temporary copy.
                with tempfile.NamedTemporaryFile(
                    mode       = "w",
                    encoding   = "utf-8",
                    suffix     = ".sql",
                    prefix     = ".apply_",
                    dir        = patch_dir,
                    delete     = False,
                ) as tmp:
                    tmp_path = Path(tmp.name)
                    with gzip.open(file_path, "rt", encoding="utf-8") as gz:
                        shutil.copyfileobj(gz, tmp)
                try:
                    succeeded = self.db.execute_query_from_file(
                        engine_name = target_engine,
                        file_path   = tmp_path,
                        database    = target_schema,
                        verbose     = False,
                    )
                    if not succeeded:
                        raise RuntimeError(
                            f"MySQL rejected or could not execute patch file: {file_path}"
                        )
                finally:
                    os.unlink(tmp_path)
                applied[op] += 1
                self._log("green", f"Applied {file_path.name}")

        # Close with operation totals that distinguish inspection from actual SQL execution.
        if dry_run:
            self._log("green", "🧪 Dry-run complete; no generated SQL was executed.")
        else:
            self._log(
                "green",
                f"✅ Executed files: REPLACE={applied['replace']}, "
                f"INSERT={applied['insert']}, DELETE={applied['delete']}",
            )
        return applied

    # Public Method: Plan or generate patch/rollback pairs under an isolated or supplied run root.
    # Dry-run performs only discovery, introspection, and exact counted planning before returning
    # None without a root. Cap overflows warn, clean only new overflowing pairs, and continue other
    # tables; resume reuses only complete non-empty pairs. Unrelated failures remove newly owned roots
    # but preserve supplied roots, and every call refreshes last_generation_report for final summaries.
    def generate_patch_files(
        self,
        source_engine: str,
        target_engine: str,
        table_specs: list[IndexTableSpec],
        actions: tuple[str, ...] = (),
        schema_overrides: dict[str, str] | None = None,
        replace_batch_size: int = 100,
        delete_batch_size: int = 100,
        insert_batch_size: int = 100,
        skip_count: bool = False,
        dry_run: bool = False,
        output_folder: Path | None = None,
    ) -> Path | None:
        self.last_generation_report = GenerationReport(selected_tables=len(table_specs))
        self._require_same_server(source_engine, target_engine)
        self._validate_batch_sizes(replace_batch_size, delete_batch_size, insert_batch_size)

        # Reject ambiguous modes and child-directory handoffs before any query or filesystem change.
        if dry_run and skip_count:
            raise ValueError("Generation dry-run requires COUNT(*) preflights; do not use --skip-count.")
        if dry_run and output_folder is not None:
            raise ValueError("Generation dry-run writes no files, so --output-folder is meaningless.")
        if output_folder is not None and output_folder.name in {"patch", "rollback"}:
            raise ValueError(
                "The output folder must be the run ROOT containing patch/ and rollback/, "
                f"not the {output_folder.name!r} child directory."
            )

        # Prepare directories only for real generation and remember whether failure cleanup owns the root.
        owns_patch_root = output_folder is None and not dry_run
        patch_root: Path | None = None
        patch_dir: Path | None = None
        rollback_dir: Path | None = None
        if not dry_run:
            patch_root = output_folder if output_folder is not None else self._create_patch_root()
            patch_dir = patch_root / "patch"
            rollback_dir = patch_root / "rollback"
            if output_folder is not None:
                patch_root.mkdir(parents=True, exist_ok=True)
                patch_dir.mkdir(exist_ok=True)
                rollback_dir.mkdir(exist_ok=True)
            else:
                patch_dir.mkdir()
                rollback_dir.mkdir()

        # Expose the selected mode and safety limits without implying that dry-run created artifacts.
        self._section("🚀 GraphSearch differential patch generation")
        if patch_root is not None:
            self._log("blue", f"📁 Run root: {patch_root}")
        else:
            self._log("cyan", "🧪 Generation dry-run: exact counts only; no run root or SQL files")
        self._log("blue", f"🗄️ Shared MySQL engine: {source_engine}")
        self._log(
            "blue",
            f"🛡️ Row cap per operation: {self.glbcfg.patch_max_rows:,}; "
            f"count preflight: {'OFF' if skip_count else 'ON'}",
        )
        self._log(
            "blue",
            f"📦 Batch sizes: UPDATE fetch={replace_batch_size}, "
            f"INSERT={insert_batch_size}, DELETE={delete_batch_size}",
        )

        # Continue only for cap skips; every unrelated failure retains the existing root-cleanup policy.
        report = self.last_generation_report
        try:
            for spec in table_specs:
                if self._table_name(spec) in report.ignored_tables:
                    continue
                try:
                    generated_pairs, resumed_pairs = self._generate_table_patch_files(
                        source_engine      = source_engine,
                        target_engine      = target_engine,
                        spec               = spec,
                        patch_dir          = patch_dir,
                        rollback_dir       = rollback_dir,
                        schema_overrides   = schema_overrides,
                        replace_batch_size = replace_batch_size,
                        delete_batch_size  = delete_batch_size,
                        insert_batch_size  = insert_batch_size,
                        skip_count         = skip_count,
                        dry_run            = dry_run,
                    )
                except _PatchCapExceeded as error:
                    self._ignore_table_for_cap(error)
                    continue

                # Counts and pairs from a cap-skipped table never reach this successful-table accounting.
                report.planned_tables += 1
                if not dry_run:
                    report.completed_tables += 1
                    report.generated_pairs += generated_pairs
                    report.resumed_pairs += resumed_pairs
        except Exception:
            if owns_patch_root and patch_root is not None:
                shutil.rmtree(patch_root)
            raise

        # Dry-run ends after all exact plans and has no artifact or application handoff to display.
        if dry_run:
            self._section("🧪 Generation dry-run complete")
            self._log("green", "No files were written and no SQL was applied.")
            return None

        # Return the supplied or unique root because forward application consumes its patch child.
        self._section("✅ Patch generation complete")
        self._log("green", f"📂 Forward files: {patch_dir}")
        self._log("green", f"↩️ Rollback files: {rollback_dir}")
        return patch_root

    # Internal Method: Remove only newly streamed overflow files and record one visible table skip.
    # Preflight skips have no cleanup paths, and resumed/preexisting artifacts are therefore never deleted.
    def _ignore_table_for_cap(self, error: _PatchCapExceeded) -> None:
        for artifact_path in error.cleanup_paths:
            artifact_path.unlink(missing_ok=True)
        operation = error.operation.upper()
        reason = (
            f"{operation}={error.observed_count:,} > "
            f"patch_max_rows={error.patch_max_rows:,}"
        )
        report = self.last_generation_report
        if error.table_name in report.ignored_tables:
            return
        report.ignore(error.table_name, reason)
        self._log(
            "bold yellow",
            f"⚠️ IGNORED {error.table_name}: {reason}; "
            "all remaining work for this exact physical table was skipped",
        )

    # Public Method: Return actual insert, delete, and changed-row counts for one table.
    # The same ordered SELECT statements used for artifact generation are wrapped
    # in COUNT(*) queries, eliminating the former hardcoded changed-row total.
    def count_table_changes(
        self,
        source_engine: str,
        target_engine: str,
        spec: IndexTableSpec,
        schema_overrides: dict[str, str] | None = None,
    ) -> dict[str, int]:
        context = self._table_context(
            source_engine    = source_engine,
            target_engine    = target_engine,
            spec             = spec,
            schema_overrides = schema_overrides,
        )
        table_name, key_columns, payload_columns, queries = context
        counts: dict[str, int] = {}

        # All joins run on the shared engine; deleting reads the target-side anti-join.
        for op in ("insert", "delete", "replace"):
            engine_name = target_engine if op == "delete" else source_engine
            counts[op] = self._count_rows(engine_name, queries[f"forward_{op}"])
        self._log(
            "cyan",
            f"{table_name}: insert={counts['insert']}, delete={counts['delete']}, "
            f"replace={counts['replace']}; keys={key_columns}, payload={payload_columns}",
        )
        return counts

    # Public Method: Directly synchronize one existing same-server table in commit mode.
    # Changed rows are updated rather than physically replaced, inserts carry keys
    # and qualified source payload, and deletes remove target-only business keys.
    # An empty payload produces no UPDATE because there is no business value to set.
    def commit_table_changes(
        self,
        source_engine: str,
        target_engine: str,
        spec: IndexTableSpec,
        actions: tuple[str, ...],
        schema_overrides: dict[str, str] | None = None,
    ) -> None:
        source_schema, target_schema = self._resolve_schemas(
            source_engine    = source_engine,
            target_engine    = target_engine,
            spec             = spec,
            schema_overrides = schema_overrides,
        )
        table_name = self._table_name(spec)
        self._require_table_pair(
            source_engine = source_engine,
            target_engine = target_engine,
            source_schema = source_schema,
            target_schema = target_schema,
            table_name    = table_name,
        )
        key_columns = self._key_columns(spec.table_type)
        payload_columns = self._payload_columns(
            source_engine = source_engine,
            source_schema = source_schema,
            target_engine = target_engine,
            target_schema = target_schema,
            table_name    = table_name,
            key_columns   = key_columns,
        )
        kwargs = self._base_kwargs(
            source_schema     = source_schema,
            target_schema     = target_schema,
            spec              = spec,
            insert_columns    = ", ".join(key_columns + payload_columns),
            select_columns    = self._qualified_columns("t", key_columns + payload_columns),
            update_set_clause = self._build_update_set_clause(payload_columns),
            changed_condition = self._build_changed_condition(payload_columns),
        )
        self._section(f"⚙️ Applying direct patch to {table_name}")

        # Skip only the changed-row write when no comparable payload exists.
        if payload_columns:
            replace_query = self._render(
                "commit", self._commit_query_name(spec, "replace"), **kwargs
            )
            self.db.execute_query_in_shell(engine_name=target_engine, query=replace_query)
        else:
            self._log("yellow", f"{table_name}: no common payload; changed-row UPDATE skipped")

        # Insert source-only rows with their complete business key even without payload.
        insert_query = self._render(
            "commit", self._commit_query_name(spec, "insert"), **kwargs
        )
        self.db.execute_query_in_shell(engine_name=target_engine, query=insert_query)

        # Delete target-only physical rows without referring to processing metadata.
        delete_query = self._render(
            "commit", self._commit_query_name(spec, "delete"), **kwargs
        )
        self.db.execute_query_in_shell(engine_name=target_engine, query=delete_query)

    # Internal Method: Reserve a timestamped run root atomically and never merge runs.
    # Microseconds make normal handoffs readable and unique; a numeric suffix handles
    # a fixed clock or simultaneous creator, and exist_ok=False closes the race.
    def _create_patch_root(self) -> Path:
        timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S_%f")
        base_path = self.glbcfg.index_patch_path / timestamp
        suffix = 0
        while True:
            patch_root = base_path if suffix == 0 else Path(f"{base_path}-{suffix:02d}")
            try:
                patch_root.mkdir(parents=True, exist_ok=False)
                return patch_root
            except FileExistsError:
                suffix += 1

    # Internal Method: Reject invalid statement/chunk sizes before creating artifacts.
    @staticmethod
    def _validate_batch_sizes(*batch_sizes: int) -> None:
        if any(size <= 0 for size in batch_sizes):
            raise ValueError("Patch batch sizes must be positive integers.")

    # Internal Method: Create the selected plain logger or transient live Rich display.
    # Explicit interactive mode forces terminal rendering even when redirected; operators should
    # therefore avoid redirecting that mode unless ANSI control sequences are acceptable in the file.
    def _create_progress(self) -> Progress | _PlainProgress:
        if self.effective_output_mode == "log":
            return _PlainProgress(log=self._log)
        progress_console = self.console if self.console is not None else Console(force_terminal=True)
        return Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            MofNCompleteColumn(),
            TimeElapsedColumn(),
            TimeRemainingColumn(),
            console   = progress_console,
            transient = True,
        )

    # Internal Method: Plan one table or generate its three matching forward/rollback pairs.
    # Shared count preflights drive the compact plan and each known progress total. Dry-run stops
    # immediately after that plan; real generation uses one table-scoped selected display, while
    # pair-level validation protects resumed artifacts and returns new/resumed pair counts only on success.
    def _generate_table_patch_files(
        self,
        source_engine: str,
        target_engine: str,
        spec: IndexTableSpec,
        patch_dir: Path | None,
        rollback_dir: Path | None,
        schema_overrides: dict[str, str] | None = None,
        replace_batch_size: int = 100,
        delete_batch_size: int = 100,
        insert_batch_size: int = 100,
        skip_count: bool = False,
        dry_run: bool = False,
    ) -> tuple[int, int]:
        table_name, key_columns, payload_columns, queries = self._table_context(
            source_engine    = source_engine,
            target_engine    = target_engine,
            spec             = spec,
            schema_overrides = schema_overrides,
        )
        self._section(f"🧩 {table_name}")
        self._log("cyan", f"🔑 Business keys: {', '.join(key_columns)}")
        self._log("cyan", f"🧱 Synchronised payload: {', '.join(payload_columns) or '(keys only)'}")
        counts: dict[str, int | None] = {}

        # Preflight every operation before writing any pair for this table.
        for op in ("insert", "delete", "replace"):
            if skip_count:
                counts[op] = None
                continue
            engine_name = target_engine if op == "delete" else source_engine
            count = self._count_rows(engine_name, queries[f"forward_{op}"])
            if count > self.glbcfg.patch_max_rows:
                raise _PatchCapExceeded(
                    table_name     = table_name,
                    operation      = op,
                    observed_count = count,
                    patch_max_rows = self.glbcfg.patch_max_rows,
                )
            counts[op] = count

        # Present one compact plan before either returning from dry-run or writing any pairs.
        insert_label = "streamed" if counts["insert"] is None else f"{counts['insert']:,}"
        delete_label = "streamed" if counts["delete"] is None else f"{counts['delete']:,}"
        replace_label = "streamed" if counts["replace"] is None else f"{counts['replace']:,}"
        self._log(
            "magenta",
            f"📊 Diff plan: INSERT={insert_label}, DELETE={delete_label}, "
            f"UPDATE={replace_label} rows",
        )
        if dry_run:
            return 0, 0
        if patch_dir is None or rollback_dir is None:
            raise ValueError("Real patch generation requires patch and rollback directories.")

        # Keep one table's tasks in the selected display; plain logging needs no live context cleanup.
        generated_pairs = 0
        resumed_pairs = 0
        progress = self._create_progress()
        progress_context = progress if isinstance(progress, Progress) else nullcontext(progress)
        with progress_context:
            # Source-only rows become INSERT statements and their rollback deletes those keys.
            new_generated, new_resumed = self._generate_insert_pair(
                patch_dir       = patch_dir,
                rollback_dir    = rollback_dir,
                table_name      = table_name,
                key_columns     = key_columns,
                payload_columns = payload_columns,
                queries         = queries,
                source_engine   = source_engine,
                expected_count  = counts["insert"],
                batch_size      = insert_batch_size,
                progress        = progress,
            )
            generated_pairs += new_generated
            resumed_pairs += new_resumed

            # Target-only keys become DELETE statements and rollback restores full target rows.
            new_generated, new_resumed = self._generate_delete_pair(
                patch_dir       = patch_dir,
                rollback_dir    = rollback_dir,
                table_name      = table_name,
                key_columns     = key_columns,
                payload_columns = payload_columns,
                queries         = queries,
                target_engine   = target_engine,
                expected_count  = counts["delete"],
                batch_size      = delete_batch_size,
                progress        = progress,
            )
            generated_pairs += new_generated
            resumed_pairs += new_resumed

            # Changed rows retain REPLACE filenames while progress accurately labels UPDATE direction.
            new_generated, new_resumed = self._generate_replace_pair(
                patch_dir       = patch_dir,
                rollback_dir    = rollback_dir,
                table_name      = table_name,
                key_columns     = key_columns,
                payload_columns = payload_columns,
                queries         = queries,
                source_engine   = source_engine,
                target_engine   = target_engine,
                expected_count  = counts["replace"],
                batch_size      = replace_batch_size,
                progress        = progress,
            )
            generated_pairs += new_generated
            resumed_pairs += new_resumed
        return generated_pairs, resumed_pairs

    # Internal Method: Reuse a valid existing operation pair without requerying or rewriting either side.
    # Missing pairs are eligible for generation, whereas one-sided, unreadable, empty, or uncommitted
    # files fail. A complete pair is stale when the current exact count is zero; otherwise it is
    # preserved byte for byte and its resumed status is reported as trusted existing work.
    def _reuse_existing_pair(
        self,
        forward_path: Path,
        rollback_path: Path,
        table_name: str,
        op: str,
        expected_count: int | None,
    ) -> bool:
        forward_exists = forward_path.exists()
        rollback_exists = rollback_path.exists()

        # Absence on both sides is the only state that permits fresh pair generation.
        if not forward_exists and not rollback_exists:
            return False

        # Never truncate or mix snapshots when either artifact is absent, empty, or not a regular file.
        invalid_pair = (
            not forward_exists
            or not rollback_exists
            or not forward_path.is_file()
            or not rollback_path.is_file()
            or forward_path.stat().st_size == 0
            or rollback_path.stat().st_size == 0
        )
        if invalid_pair:
            raise RuntimeError(
                f"{table_name} {op.upper()}: partial/corrupt existing pair; both forward and "
                "rollback files must exist and be nonempty. Existing files were left unchanged."
            )

        # Executable SQL cannot remain silently valid when its operation now has an exact zero count.
        if expected_count == 0:
            raise RuntimeError(
                f"{table_name} {op.upper()}: stale existing pair; current expected_count is 0 "
                "but populated forward/rollback files already exist."
            )

        # A killed writer can leave nonempty gzip files whose SQL body never reached COMMIT.
        # Validate the complete stream before trusting either artifact as resumable work.
        if not self._is_complete_artifact(forward_path) or not self._is_complete_artifact(rollback_path):
            raise RuntimeError(
                f"{table_name} {op.upper()}: partial/corrupt existing pair; each gzip file must "
                "be readable and end with COMMIT;. Existing files were left unchanged."
            )
        self._log(
            "yellow",
            f"⏭️ {table_name} {op.upper()}: resumed existing forward/rollback pair; "
            "files unchanged and row retrieval skipped",
        )
        return True

    # Internal Method: Verify a generated gzip SQL stream without retaining its payload in memory.
    # Reading the entire stream checks gzip integrity and CRC, while the exact transaction envelope
    # and terminal COMMIT distinguish finished files from gzip-closed but logically partial writes.
    @staticmethod
    def _is_complete_artifact(file_path: Path) -> bool:
        header = "SET NAMES utf8mb4;\nSTART TRANSACTION;\n"
        tail = ""
        try:
            with gzip.open(file_path, "rt", encoding="utf-8") as artifact:
                if artifact.read(len(header)) != header:
                    return False
                while chunk := artifact.read(1024 * 1024):
                    tail = chunk[-16:]
        except (OSError, EOFError, UnicodeError):
            return False
        return tail.endswith("COMMIT;\n")

    # Internal Method: Add one known or unknown-total row task to the current table display.
    @staticmethod
    def _add_progress_task(
        progress: Progress | _PlainProgress | None,
        table_name: str,
        operation: str,
        direction: str,
        expected_count: int | None,
    ) -> TaskID | None:
        if progress is None:
            return None
        return progress.add_task(
            description = f"{table_name}: {operation} {direction}",
            total       = expected_count,
        )

    # Internal Method: Close plain tasks after streaming without changing live Rich task behavior.
    @staticmethod
    def _complete_progress_task(
        progress: Progress | _PlainProgress | None,
        task_id: TaskID | None,
    ) -> None:
        if isinstance(progress, _PlainProgress) and task_id is not None:
            progress.complete_task(task_id)

    # Internal Method: Reuse or write and validate the source-only insert/delete rollback pair.
    # Existing valid pairs return before zero-count handling or row retrieval. New files receive
    # separate direction tasks and are reported ready only after their shared parity/cap validation.
    def _generate_insert_pair(
        self,
        patch_dir: Path,
        rollback_dir: Path,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        queries: dict[str, str],
        source_engine: str,
        expected_count: int | None,
        batch_size: int,
        progress: Progress | None = None,
    ) -> tuple[int, int]:
        forward_path = patch_dir / f"{table_name}_INSERT.sql.gz"
        rollback_path = rollback_dir / f"{table_name}_INSERT.sql.gz"
        if self._reuse_existing_pair(forward_path, rollback_path, table_name, "insert", expected_count):
            return 0, 1
        if expected_count == 0:
            return 0, 0

        # Forward rows carry keys and payload while rollback needs only the same business keys.
        forward_task = self._add_progress_task(progress, table_name, "INSERT", "forward", expected_count)
        forward_count = self._stream_insert_from_query(
            file_path       = forward_path,
            table_name      = table_name,
            key_columns     = key_columns,
            payload_columns = payload_columns,
            engine_name     = source_engine,
            query           = queries["forward_insert"],
            batch_size      = batch_size,
            progress        = progress,
            task_id         = forward_task,
        )
        self._complete_progress_task(progress, forward_task)
        rollback_task = self._add_progress_task(progress, table_name, "INSERT", "rollback", expected_count)
        rollback_count = self._stream_delete_from_query(
            file_path   = rollback_path,
            table_name  = table_name,
            key_columns = key_columns,
            engine_name = source_engine,
            query       = queries["rollback_insert"],
            batch_size  = batch_size,
            progress    = progress,
            task_id     = rollback_task,
        )
        self._complete_progress_task(progress, rollback_task)
        try:
            self._verify_pair_counts(
                table_name     = table_name,
                op             = "insert",
                expected_count = expected_count,
                forward_count  = forward_count,
                rollback_count = rollback_count,
            )
        except _PatchCapExceeded as error:
            error.mark_artifacts_for_cleanup(forward_path, rollback_path)
            raise
        return int(forward_path.is_file() and rollback_path.is_file()), 0

    # Internal Method: Reuse or write and validate the target-only delete/insert rollback pair.
    # Complete existing pairs are untouched, while new forward keys and rollback payload images
    # stream under their own exact or unknown-total progress tasks before pair validation succeeds.
    def _generate_delete_pair(
        self,
        patch_dir: Path,
        rollback_dir: Path,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        queries: dict[str, str],
        target_engine: str,
        expected_count: int | None,
        batch_size: int,
        progress: Progress | None = None,
    ) -> tuple[int, int]:
        forward_path = patch_dir / f"{table_name}_DELETE.sql.gz"
        rollback_path = rollback_dir / f"{table_name}_DELETE.sql.gz"
        if self._reuse_existing_pair(forward_path, rollback_path, table_name, "delete", expected_count):
            return 0, 1
        if expected_count == 0:
            return 0, 0

        # The forward file stores keys while rollback captures all old target payload values.
        forward_task = self._add_progress_task(progress, table_name, "DELETE", "forward", expected_count)
        forward_count = self._stream_delete_from_query(
            file_path   = forward_path,
            table_name  = table_name,
            key_columns = key_columns,
            engine_name = target_engine,
            query       = queries["forward_delete"],
            batch_size  = batch_size,
            progress    = progress,
            task_id     = forward_task,
        )
        self._complete_progress_task(progress, forward_task)
        rollback_task = self._add_progress_task(progress, table_name, "DELETE", "rollback", expected_count)
        rollback_count = self._stream_insert_from_query(
            file_path       = rollback_path,
            table_name      = table_name,
            key_columns     = key_columns,
            payload_columns = payload_columns,
            engine_name     = target_engine,
            query           = queries["rollback_delete"],
            batch_size      = batch_size,
            progress        = progress,
            task_id         = rollback_task,
        )
        self._complete_progress_task(progress, rollback_task)
        try:
            self._verify_pair_counts(
                table_name     = table_name,
                op             = "delete",
                expected_count = expected_count,
                forward_count  = forward_count,
                rollback_count = rollback_count,
            )
        except _PatchCapExceeded as error:
            error.mark_artifacts_for_cleanup(forward_path, rollback_path)
            raise
        return int(forward_path.is_file() and rollback_path.is_file()), 0

    # Internal Method: Reuse or write per-key updates from new source and old target values.
    # Existing pairs are checked before payload/count shortcuts so stale SQL cannot evade validation.
    # No new statements are generated without common payload; new UPDATE directions retain their
    # public REPLACE filenames and reach success logging only after pair-count safety checks.
    def _generate_replace_pair(
        self,
        patch_dir: Path,
        rollback_dir: Path,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        queries: dict[str, str],
        source_engine: str,
        target_engine: str,
        expected_count: int | None,
        batch_size: int,
        progress: Progress | None = None,
    ) -> tuple[int, int]:
        forward_path = patch_dir / f"{table_name}_REPLACE.sql.gz"
        rollback_path = rollback_dir / f"{table_name}_REPLACE.sql.gz"
        if self._reuse_existing_pair(forward_path, rollback_path, table_name, "replace", expected_count):
            return 0, 1
        if expected_count == 0 or not payload_columns:
            if expected_count not in (None, 0) and not payload_columns:
                raise ValueError(f"{table_name} changed rows exist without comparable payload.")
            return 0, 0

        # Both directions use one UPDATE per key and differ only in captured payload origin.
        forward_task = self._add_progress_task(progress, table_name, "UPDATE", "forward", expected_count)
        forward_count = self._stream_update_from_query(
            file_path       = forward_path,
            table_name      = table_name,
            key_columns     = key_columns,
            payload_columns = payload_columns,
            engine_name     = source_engine,
            query           = queries["forward_replace"],
            chunk_size      = batch_size,
            progress        = progress,
            task_id         = forward_task,
        )
        self._complete_progress_task(progress, forward_task)
        rollback_task = self._add_progress_task(progress, table_name, "UPDATE", "rollback", expected_count)
        rollback_count = self._stream_update_from_query(
            file_path       = rollback_path,
            table_name      = table_name,
            key_columns     = key_columns,
            payload_columns = payload_columns,
            engine_name     = target_engine,
            query           = queries["rollback_replace"],
            chunk_size      = batch_size,
            progress        = progress,
            task_id         = rollback_task,
        )
        self._complete_progress_task(progress, rollback_task)
        try:
            self._verify_pair_counts(
                table_name     = table_name,
                op             = "replace",
                expected_count = expected_count,
                forward_count  = forward_count,
                rollback_count = rollback_count,
            )
        except _PatchCapExceeded as error:
            error.mark_artifacts_for_cleanup(forward_path, rollback_path)
            raise
        return int(forward_path.is_file() and rollback_path.is_file()), 0

    # Internal Method: Accept paired zero-row streams, enforce the cap, and reject mismatched totals.
    def _verify_pair_counts(
        self,
        table_name: str,
        op: str,
        expected_count: int | None,
        forward_count: int,
        rollback_count: int,
    ) -> None:
        # Direct streaming legitimately creates no files when both directions contain no rows.
        if expected_count is None and forward_count == 0 and rollback_count == 0:
            self._log("bright_black", f"⏭️ {table_name} {op.upper()}: no changed rows; no files needed")
            return
        if forward_count == 0 or rollback_count == 0 or forward_count != rollback_count:
            raise RuntimeError(
                f"{table_name} {op.upper()} forward/rollback retrieval mismatch: "
                f"forward={forward_count}, rollback={rollback_count}."
            )
        if expected_count is not None and forward_count != expected_count:
            raise RuntimeError(
                f"{table_name} {op.upper()} count changed during generation: "
                f"expected={expected_count}, retrieved={forward_count}."
            )
        if forward_count > self.glbcfg.patch_max_rows:
            raise _PatchCapExceeded(
                table_name     = table_name,
                operation      = op,
                observed_count = forward_count,
                patch_max_rows = self.glbcfg.patch_max_rows,
            )
        self._log(
            "green",
            f"💾 {table_name} {op.upper()}: {forward_count:,} forward rows and "
            f"{rollback_count:,} rollback rows ready",
        )

    # Internal Method: Resolve and validate one table, then construct all six diff SELECTs.
    # The returned query dictionary contains forward rows plus rollback images for
    # insert, delete, and replace; every query orders by its selected business keys.
    def _table_context(
        self,
        source_engine: str,
        target_engine: str,
        spec: IndexTableSpec,
        schema_overrides: dict[str, str] | None,
    ) -> tuple[str, list[str], list[str], dict[str, str]]:
        source_schema, target_schema = self._resolve_schemas(
            source_engine    = source_engine,
            target_engine    = target_engine,
            spec             = spec,
            schema_overrides = schema_overrides,
        )
        table_name = self._table_name(spec)
        self._require_table_pair(
            source_engine = source_engine,
            target_engine = target_engine,
            source_schema = source_schema,
            target_schema = target_schema,
            table_name    = table_name,
        )
        key_columns = self._key_columns(spec.table_type)
        payload_columns = self._payload_columns(
            source_engine = source_engine,
            source_schema = source_schema,
            target_engine = target_engine,
            target_schema = target_schema,
            table_name    = table_name,
            key_columns   = key_columns,
        )
        queries = self._build_diff_queries(
            source_schema   = source_schema,
            target_schema   = target_schema,
            table_name      = table_name,
            key_columns     = key_columns,
            payload_columns = payload_columns,
        )
        return table_name, key_columns, payload_columns, queries

    # Internal Method: Build deterministic source/target joins for forward and rollback images.
    # Physical rows are never filtered through deleted. Payload-free tables retain
    # valid key-only SELECT lists and a false changed predicate instead of dangling commas.
    def _build_diff_queries(
        self,
        source_schema: str,
        target_schema: str,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
    ) -> dict[str, str]:
        source_table = f"{source_schema}.{table_name}"
        target_table = f"{target_schema}.{table_name}"
        keys = ", ".join(key_columns)
        source_all = self._qualified_columns("t", key_columns + payload_columns)
        target_all = self._qualified_columns("p", key_columns + payload_columns)
        source_keys = self._qualified_columns("t", key_columns)
        target_keys = self._qualified_columns("p", key_columns)
        source_order = self._qualified_columns("t", key_columns)
        target_order = self._qualified_columns("p", key_columns)
        join_condition = " AND ".join(f"p.{column} = t.{column}" for column in key_columns)
        missing_target = f"p.{key_columns[0]} IS NULL"
        missing_source = f"t.{key_columns[0]} IS NULL"
        changed_condition = self._build_changed_condition(payload_columns)
        queries = {
            "forward_insert"  : f"""
                SELECT {source_all}
                  FROM {source_table} t
                  LEFT JOIN {target_table} p USING ({keys})
                 WHERE {missing_target}
                 ORDER BY {source_order}
            """,
            "rollback_insert" : f"""
                SELECT {source_keys}
                  FROM {source_table} t
                  LEFT JOIN {target_table} p USING ({keys})
                 WHERE {missing_target}
                 ORDER BY {source_order}
            """,
            "forward_delete"  : f"""
                SELECT {target_keys}
                  FROM {target_table} p
                  LEFT JOIN {source_table} t ON {join_condition}
                 WHERE {missing_source}
                 ORDER BY {target_order}
            """,
            "rollback_delete" : f"""
                SELECT {target_all}
                  FROM {target_table} p
                  LEFT JOIN {source_table} t ON {join_condition}
                 WHERE {missing_source}
                 ORDER BY {target_order}
            """,
            "forward_replace" : f"""
                SELECT {source_all}
                  FROM {source_table} t
                  JOIN {target_table} p USING ({keys})
                 WHERE {changed_condition}
                 ORDER BY {source_order}
            """,
            "rollback_replace": f"""
                SELECT {target_all}
                  FROM {target_table} p
                  JOIN {source_table} t USING ({keys})
                 WHERE {changed_condition}
                 ORDER BY {target_order}
            """,
        }
        return queries

    # Internal Method: Fail before comparison when either required physical table is absent.
    def _require_table_pair(
        self,
        source_engine: str,
        target_engine: str,
        source_schema: str,
        target_schema: str,
        table_name: str,
    ) -> None:
        source_exists = self.db.table_exists(
            engine_name = source_engine,
            schema_name = source_schema,
            table_name  = table_name,
        )
        target_exists = self.db.table_exists(
            engine_name = target_engine,
            schema_name = target_schema,
            table_name  = table_name,
        )
        missing = []
        if not source_exists:
            missing.append(f"source {source_schema}.{table_name}")
        if not target_exists:
            missing.append(f"target {target_schema}.{table_name}")
        if missing:
            raise FileNotFoundError("Required patch table(s) missing: " + ", ".join(missing))

    # Internal Method: Yield ordered rows using LIMIT/OFFSET and advance each artifact task exactly once.
    # Queries lacking ORDER BY are rejected because offset pagination could otherwise duplicate or omit
    # business keys. Only actual retrieved rows advance the optional known or unknown-total task;
    # downstream statement batching counts writes separately and never double-advances this display.
    def _fetch_rows_chunked(
        self,
        engine_name: str,
        query: str,
        chunk_size: int = 5000,
        progress: Progress | None = None,
        task_id: TaskID | None = None,
    ) -> Iterator[list[tuple]]:
        if chunk_size <= 0:
            raise ValueError("Patch query chunk size must be positive.")
        if "ORDER BY" not in " ".join(query.upper().split()):
            raise ValueError("Chunked patch queries must include ORDER BY business keys.")
        offset = 0

        # Retrieve one deterministic window at a time until a short or empty page ends the query.
        while True:
            chunk_query = f"{query.rstrip()} LIMIT {chunk_size} OFFSET {offset}"
            if self.debug:
                print_sql(chunk_query, title=f"patch fetch chunk offset={offset}")
            rows = self.db.execute_query(engine_name=engine_name, query=chunk_query)
            if not rows:
                break

            # Reflect precisely the fetched row count before consumers rebatch those unchanged rows into SQL.
            if progress is not None and task_id is not None:
                progress.update(task_id, advance=len(rows))
            yield rows
            if len(rows) < chunk_size:
                break
            offset += chunk_size

    # Internal Method: Count a complete diff SELECT through the database COUNT(*) wrapper.
    def _count_rows(self, engine_name: str, query: str) -> int:
        count_query = f"SELECT COUNT(*) FROM ({query.strip()}) AS _patch_count"
        if self.debug:
            print_sql(count_query, title="patch count")
        rows = self.db.execute_query(engine_name=engine_name, query=count_query)
        return int(rows[0][0]) if rows else 0

    # Internal Method: Rebatch retrieved rows into bounded multi-row value statements.
    @staticmethod
    def _batched_rows(
        first_chunk: list[tuple],
        chunks: Iterator[list[tuple]],
        batch_size: int,
    ) -> Iterator[list[tuple]]:
        batch: list[tuple] = []

        # Preserve retrieval order while crossing chunk boundaries at exact batch sizes.
        for chunk in chain((first_chunk,), chunks):
            for row in chunk:
                batch.append(row)
                if len(batch) == batch_size:
                    yield batch
                    batch = []
        if batch:
            yield batch

    # Internal Method: Write batched VALUES or tuple-IN bodies and return their row total.
    def _write_batched_value_rows(
        self,
        f: TextIO,
        header: str,
        first_chunk: list[tuple],
        chunks: Iterator[list[tuple]],
        batch_size: int = 100,
        footer: str = "",
    ) -> int:
        rows_written = 0
        first_statement = True

        # A comma is emitted between rows, never after the final row in a statement.
        for batch in self._batched_rows(first_chunk, chunks, batch_size):
            if not first_statement:
                f.write(header)
            for index, row in enumerate(batch):
                values = ", ".join(self._sql_literal(value) for value in row)
                prefix = "    " if index == 0 else "  , "
                f.write(f"{prefix}({values})\n")
            f.write(f"{footer};\n")
            first_statement = False
            rows_written += len(batch)
        return rows_written

    # Internal Method: Stream one transaction-wrapped INSERT artifact or leave no file for zero rows.
    # The optional task advances only in the retrieval iterator; this writer retains its independent
    # returned row total and existing statement batching for pair-count validation and SQL compatibility.
    def _stream_insert_from_query(
        self,
        file_path: Path,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        engine_name: str,
        query: str,
        chunk_size: int = 5000,
        batch_size: int = 100,
        progress: Progress | None = None,
        task_id: TaskID | None = None,
    ) -> int:
        all_columns = key_columns + payload_columns
        header = f"INSERT INTO {table_name} ({', '.join(all_columns)})\nVALUES\n"
        chunks = self._fetch_rows_chunked(
            engine_name = engine_name,
            query       = query,
            chunk_size  = chunk_size,
            progress    = progress,
            task_id     = task_id,
        )
        first_chunk = next(chunks, None)
        if first_chunk is None:
            return 0

        # Commit only a completely written gzip file; failed generation removes the partial artifact.
        try:
            with gzip.open(file_path, "wt", encoding="utf-8", compresslevel=9) as f:
                f.write("SET NAMES utf8mb4;\nSTART TRANSACTION;\n")
                f.write(header)
                rows_written = self._write_batched_value_rows(
                    f           = f,
                    header      = header,
                    first_chunk = first_chunk,
                    chunks      = chunks,
                    batch_size  = batch_size,
                )
                f.write("COMMIT;\n")
        except Exception:
            file_path.unlink(missing_ok=True)
            raise
        return rows_written

    # Internal Method: Stream one transaction-wrapped DELETE tuple-IN artifact for business keys.
    # Optional row progress is reported by chunk retrieval, never by the independently batched SQL
    # writer, and its returned total remains available for final forward/rollback parity checking.
    def _stream_delete_from_query(
        self,
        file_path: Path,
        table_name: str,
        key_columns: list[str],
        engine_name: str,
        query: str,
        chunk_size: int = 5000,
        batch_size: int = 100,
        progress: Progress | None = None,
        task_id: TaskID | None = None,
    ) -> int:
        header = f"DELETE FROM {table_name}\n WHERE ({', '.join(key_columns)}) IN (\n"
        chunks = self._fetch_rows_chunked(
            engine_name = engine_name,
            query       = query,
            chunk_size  = chunk_size,
            progress    = progress,
            task_id     = task_id,
        )
        first_chunk = next(chunks, None)
        if first_chunk is None:
            return 0

        # Close each tuple-IN statement and commit only after every batch has been written.
        try:
            with gzip.open(file_path, "wt", encoding="utf-8", compresslevel=9) as f:
                f.write("SET NAMES utf8mb4;\nSTART TRANSACTION;\n")
                f.write(header)
                rows_written = self._write_batched_value_rows(
                    f           = f,
                    header      = header,
                    first_chunk = first_chunk,
                    chunks      = chunks,
                    batch_size  = batch_size,
                    footer      = ")",
                )
                f.write("COMMIT;\n")
        except Exception:
            file_path.unlink(missing_ok=True)
            raise
        return rows_written

    # Internal Method: Preserve the public REPLACE artifact name while generating UPDATE SQL.
    # Batch-size validation remains here for direct callers, and optional retrieval progress passes
    # through to the UPDATE writer without altering its statements or independent row return total.
    def _stream_replace_from_query(
        self,
        file_path: Path,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        engine_name: str,
        query: str,
        chunk_size: int = 5000,
        batch_size: int = 100,
        progress: Progress | None = None,
        task_id: TaskID | None = None,
    ) -> int:
        self._validate_batch_sizes(batch_size)
        return self._stream_update_from_query(
            file_path       = file_path,
            table_name      = table_name,
            key_columns     = key_columns,
            payload_columns = payload_columns,
            engine_name     = engine_name,
            query           = query,
            chunk_size      = chunk_size,
            progress        = progress,
            task_id         = task_id,
        )

    # Internal Method: Write one UPDATE per business key inside a single file transaction.
    # Chunk retrieval owns optional progress advancement while the writer returns the same row total
    # used by final pair validation, keeping SQL content and per-key emission completely unchanged.
    def _stream_update_from_query(
        self,
        file_path: Path,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        engine_name: str,
        query: str,
        chunk_size: int = 5000,
        progress: Progress | None = None,
        task_id: TaskID | None = None,
    ) -> int:
        if not payload_columns:
            return 0
        chunks = self._fetch_rows_chunked(
            engine_name = engine_name,
            query       = query,
            chunk_size  = chunk_size,
            progress    = progress,
            task_id     = task_id,
        )
        first_chunk = next(chunks, None)
        if first_chunk is None:
            return 0

        # Source values drive forward files and target values drive rollback files.
        try:
            with gzip.open(file_path, "wt", encoding="utf-8", compresslevel=9) as f:
                f.write("SET NAMES utf8mb4;\nSTART TRANSACTION;\n")
                rows_written = self._write_update_rows(
                    f               = f,
                    table_name      = table_name,
                    key_columns     = key_columns,
                    payload_columns = payload_columns,
                    rows            = first_chunk,
                )
                for chunk in chunks:
                    rows_written += self._write_update_rows(
                        f               = f,
                        table_name      = table_name,
                        key_columns     = key_columns,
                        payload_columns = payload_columns,
                        rows            = chunk,
                    )
                f.write("COMMIT;\n")
        except Exception:
            file_path.unlink(missing_ok=True)
            raise
        return rows_written

    # Internal Method: Render literal business values into key-predicated UPDATE statements.
    def _write_update_rows(
        self,
        f: TextIO,
        table_name: str,
        key_columns: list[str],
        payload_columns: list[str],
        rows: list[tuple],
    ) -> int:
        key_len = len(key_columns)

        # Keys stay in WHERE and only declared payload appears in SET, preserving row_id and metadata.
        for row in rows:
            key_values = row[:key_len]
            payload_values = row[key_len:]
            set_clause = ", ".join(
                f"{column} = {self._sql_literal(value)}"
                for column, value in zip(payload_columns, payload_values)
            )
            where_clause = " AND ".join(
                f"{column} = {self._sql_literal(value)}"
                for column, value in zip(key_columns, key_values)
            )
            f.write(
                f"UPDATE {table_name}\n"
                f"   SET {set_clause}\n"
                f" WHERE {where_clause};\n"
            )
        return len(rows)

    # Internal Method: Render Python values as deterministic MySQL literals for generated artifacts.
    def _sql_literal(self, value) -> str:
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "1" if value else "0"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, bytes):
            return f"UNHEX('{value.hex()}')"

        # UNHEX avoids string escaping when requested; other values use readable UTF-8 strings.
        text = str(value)
        if self.use_unhex:
            return f"UNHEX('{text.encode('utf-8').hex()}')"
        return f"'{escape_string(text)}'"

    # Internal Method: Select the existing direct-apply template for this table and operation.
    @staticmethod
    def _commit_query_name(spec: IndexTableSpec, op: str) -> str:
        if spec.table_type == "page_profile":
            return f"page_profile_{op}_rows"
        return f"index_{spec.table_type}s_{op}_rows"

    # Internal Method: Resolve a registered patching template with explicit placeholders.
    @staticmethod
    def _render(group: str, name: str, **kwargs) -> str:
        file_path = sql_queries_paths["patching"][group][name]
        return resolve_sql_query(file_path, **kwargs)

    # Internal Method: Supply schema and table-name placeholders shared by direct templates.
    @staticmethod
    def _base_kwargs(
        source_schema: str,
        target_schema: str,
        spec: IndexTableSpec,
        **extra: str,
    ) -> dict[str, str]:
        kwargs: dict[str, str] = {
            "graphsearch_test"       : source_schema,
            "graphsearch_prod_mirror": target_schema,
        }
        if spec.table_type in ("doc", "doclink"):
            kwargs["doc_type"] = spec.doc_type or ""
        if spec.table_type == "doclink":
            kwargs["link_type"] = spec.link_type or ""
            kwargs["sem_or_org"] = spec.link_subtype or ""
            kwargs["special_suffix"] = spec.special_suffix
        kwargs.update(extra)
        return kwargs

    # Internal Method: Restrict this implementation to same-engine SQL joins explicitly.
    @staticmethod
    def _require_same_server(source_engine: str, target_engine: str) -> None:
        if source_engine != target_engine:
            raise ValueError(
                "Index deployment supports same-server schemas only; "
                f"received source_engine={source_engine!r}, target_engine={target_engine!r}."
            )

    # Internal Method: Resolve every materialized table through GraphSearch schemas.
    # Page profiles follow the same source_graphsearch/target_graphsearch overrides
    # as docs and links; graph_cache configuration is never consulted by this flow.
    def _resolve_schemas(
        self,
        source_engine: str,
        target_engine: str,
        spec: IndexTableSpec,
        schema_overrides: dict[str, str] | None = None,
    ) -> tuple[str, str]:
        self._require_same_server(source_engine, target_engine)
        overrides = schema_overrides or {}
        source_schema = overrides.get(
            "source_graphsearch",
            self.glbcfg.mysql_schema_names[source_engine]["graphsearch"],
        )
        target_schema = overrides.get(
            "target_graphsearch",
            self.glbcfg.mysql_schema_names[target_engine]["graphsearch"],
        )
        return source_schema, target_schema

    # Internal Method: Translate one declarative table specification to its physical name.
    @staticmethod
    def _table_name(spec: IndexTableSpec) -> str:
        if spec.table_type == "doc":
            return f"Index_D_{spec.doc_type}"
        if spec.table_type == "doclink":
            return (
                f"Index_D_{spec.doc_type}_L_{spec.link_type}_T_{spec.link_subtype}"
                f"{spec.special_suffix}"
            )
        if spec.table_type == "page_profile":
            return "Data_N_Object_T_PageProfile"
        raise ValueError(f"Unknown table_type: {spec.table_type}")

    # Internal Method: Return only the declared business key for each materialized table family.
    @staticmethod
    def _key_columns(table_type: str) -> list[str]:
        if table_type == "doc":
            return ["doc_type", "doc_id"]
        if table_type == "doclink":
            return ["doc_type", "doc_id", "link_type", "link_subtype", "link_id"]
        if table_type == "page_profile":
            return ["object_type", "object_id"]
        raise ValueError(f"Unknown table_type: {table_type}")

    # Internal Method: Intersect source/target business payload while preserving production metadata.
    # Source column order is retained for stable SQL and record_deleted is copied ordinarily.
    def _payload_columns(
        self,
        source_engine: str,
        source_schema: str,
        target_engine: str,
        target_schema: str,
        table_name: str,
        key_columns: list[str],
    ) -> list[str]:
        source_columns = self.db.get_column_names(
            engine_name = source_engine,
            schema_name = source_schema,
            table_name  = table_name,
        )
        target_columns = self.db.get_column_names(
            engine_name = target_engine,
            schema_name = target_schema,
            table_name  = table_name,
        )
        excluded = set(key_columns) | self.META_COLUMNS
        return [
            column
            for column in source_columns
            if column in target_columns and column not in excluded
        ]

    # Internal Method: Qualify every selected column with its source or target join alias.
    @staticmethod
    def _qualified_columns(alias: str, columns: list[str]) -> str:
        return ", ".join(f"{alias}.{column}" for column in columns)

    # Internal Method: Build direct UPDATE assignments only for common business payload.
    @staticmethod
    def _build_update_set_clause(payload_columns: list[str]) -> str:
        return ", ".join(f"p.{column} = t.{column}" for column in payload_columns)

    # Internal Method: Parenthesize the full null-safe change predicate or return false when empty.
    @staticmethod
    def _build_changed_condition(payload_columns: list[str]) -> str:
        if not payload_columns:
            return "0 = 1"
        comparisons = " OR ".join(
            f"NOT (p.{column} <=> t.{column})" for column in payload_columns
        )
        return f"({comparisons})"
