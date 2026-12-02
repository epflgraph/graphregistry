# graphregistry/tests/unit_tests/adapters/persistence/mysql/test_rpo_indexdeploy.py
# Verify same-server GraphSearch deployment entirely with in-memory database fakes.
# Canned COUNT(*) responses and ordered chunk rows exercise direct SQL, forward and
# rollback artifacts, generation/apply dry-runs, exact progress accounting, safe
# resume behavior, safety failures, run isolation, object/table exclusions, selectable
# progress, optional timestamps/log capture, SQL presentation independence, cap-skip continuation,
# fresh generation reports and summaries, and the canonical import alias without connecting to MySQL.
from __future__ import annotations
import gzip
from pathlib import Path
import re
import pytest
import graphregistry.adapters.persistence.mysql.repositories.rpo_indexdeploy as canonical_module
import graphregistry.adapters.persistence.mysql.repositories.rpo_indexdeploy_ as implementation_module
from graphregistry.adapters.persistence.mysql.repositories.rpo_indexdeploy_ import MySQLIndexDeploy
from graphregistry.application.ports.repositories.prt_indexdeploy import IndexTableSpec
import scripts_buffer.ukn_apply_data_patch as apply_patch_script
import scripts_buffer.ukn_create_data_patch as create_patch_script

# Use the authoritative literal GraphSearch source and production-mirror target in every test.
SCHEMA_OVERRIDES = {
    "source_graphsearch": "graphsearch_test",
    "target_graphsearch": "graphsearch_prod_mirror",
}

# Supply only the configuration consumed by this adapter. In particular, no
# graph_cache entry exists, which proves page profiles cannot silently use one.
#==================#
# Class Definition #
#==================#
class FakeConfig:

    # Public Method: Store isolated artifact paths, a safety cap, and literal GraphSearch schema config.
    def __init__(self, patch_path: Path, patch_max_rows: int = 100) -> None:
        self.index_patch_path = patch_path
        self.patch_max_rows = patch_max_rows
        self.mysql_schema_names = {"coresrv": {"graphsearch": "graphsearch_test"}}

# Serve positional rows from deterministic queues and record every query and file call.
# Table and column metadata are local dictionaries, while file execution captures
# temporary SQL text and returns a configurable boolean like the production client.
#==================#
# Class Definition #
#==================#
class FakeDB:

    # Public Method: Initialize metadata, empty canned queues, and write/execution logs.
    def __init__(self) -> None:
        self.count_results: list[int] = []
        self.chunk_results: list[list[tuple]] = []
        self.read_calls: list[dict[str, str]] = []
        self.write_calls: list[dict[str, str]] = []
        self.file_calls: list[dict[str, str]] = []
        self.executed_sql: list[str] = []
        self.missing_tables: set[str] = set()
        self.file_result = True
        self.columns_by_table: dict[str, list[str]] = {}

    # Public Method: Return the next count or ordered chunk and retain the exact SQL for assertions.
    def execute_query(self, engine_name: str, query: str, **kwargs) -> list[tuple]:
        self.read_calls.append({"engine": engine_name, "query": query})
        if query.lstrip().startswith("SELECT COUNT(*)"):
            count = self.count_results.pop(0) if self.count_results else 0
            return [(count,)]
        return self.chunk_results.pop(0) if self.chunk_results else []

    # Public Method: Record direct SQL writes without contacting a database.
    def execute_query_in_shell(self, engine_name: str, query: str, **kwargs) -> None:
        self.write_calls.append({"engine": engine_name, "query": query})

    # Public Method: Capture generated temporary SQL and emulate executor success or rejection.
    def execute_query_from_file(
        self,
        engine_name: str,
        file_path: Path,
        database: str,
        verbose: bool,
    ) -> bool:
        self.file_calls.append(
            {"engine": engine_name, "file_path": str(file_path), "database": database}
        )
        self.executed_sql.append(file_path.read_text(encoding="utf-8"))
        return self.file_result

    # Public Method: Report table existence from an explicit missing-table set.
    def table_exists(self, engine_name: str, schema_name: str, table_name: str) -> bool:
        return f"{schema_name}.{table_name}" not in self.missing_tables

    # Public Method: Return local column metadata for either side of a same-server comparison.
    def get_column_names(self, engine_name: str, schema_name: str, table_name: str) -> list[str]:
        return self.columns_by_table.get(f"{schema_name}.{table_name}", [])

# Record retrieval-seam updates without requiring a terminal or a real Rich live display.
# Each tuple retains the task identifier and one actual chunk-row advancement so tests
# can prove downstream SQL batching did not contribute duplicate updates.
#==================#
# Class Definition #
#==================#
class RecordingProgress:

    # Public Method: Initialize an empty sequence of observed task-row advancements.
    def __init__(self) -> None:
        self.updates: list[tuple[int, float]] = []

    # Public Method: Record Rich-compatible update calls with their actual advance amount.
    def update(self, task_id: int, advance: float = 0.0, **kwargs) -> None:
        self.updates.append((task_id, advance))

# Internal Function: Build one repository with common source/target metadata and local fakes.
# The default columns include physical metadata and record_deleted so tests verify
# that processing columns are preserved while business deletion state is synchronized.
def _make_repo(
    tmp_path: Path,
    columns: list[str] | None = None,
    patch_max_rows: int = 100,
    output_mode: str = "auto",
    include_timestamps: bool = False,
    console = None,
) -> tuple[MySQLIndexDeploy, FakeDB]:
    db = FakeDB()
    table_name = "Index_D_Person"
    selected_columns = columns or [
        "row_id",
        "doc_type",
        "doc_id",
        "title",
        "record_deleted",
        "deleted",
        "checksum_val",
    ]
    db.columns_by_table[f"graphsearch_test.{table_name}"] = selected_columns
    db.columns_by_table[f"graphsearch_prod_mirror.{table_name}"] = selected_columns
    config = FakeConfig(tmp_path / "runs", patch_max_rows=patch_max_rows)
    repo = MySQLIndexDeploy(
        db                 = db,
        glbcfg             = config,
        output_mode        = output_mode,
        include_timestamps = include_timestamps,
        console            = console,
    )
    return repo, db

# Internal Function: Select a document specification, defaulting to the standard Person fixture.
def _doc_spec(doc_type: str = "Person") -> IndexTableSpec:
    return IndexTableSpec(table_type="doc", doc_type=doc_type)

# Internal Function: Register another document table with the standard fixture's source/target columns.
def _register_doc_table(db: FakeDB, doc_type: str) -> None:
    columns = db.columns_by_table["graphsearch_test.Index_D_Person"]
    db.columns_by_table[f"graphsearch_test.Index_D_{doc_type}"] = list(columns)
    db.columns_by_table[f"graphsearch_prod_mirror.Index_D_{doc_type}"] = list(columns)

# Internal Function: Read a generated or manually prepared gzip artifact as normalized SQL text.
def _read_gzip(path: Path) -> str:
    with gzip.open(path, "rt", encoding="utf-8") as artifact:
        return artifact.read()

# Internal Function: Create a non-generated artifact to test explicit apply failure handling.
def _write_gzip(path: Path, sql: str) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as artifact:
        artifact.write(sql)

# Public Function: Verify direct SQL preserves metadata, qualifies source values, and parenthesizes changes.
def test_direct_apply_insert_and_changed_predicate(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)

    # Direct commit emits changed-row UPDATE, source-only INSERT, then target-only DELETE.
    repo.commit_table_changes(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        spec             = _doc_spec(),
        actions          = ("commit",),
        schema_overrides = SCHEMA_OVERRIDES,
    )

    # Business keys precede payload in target and SELECT, and every selected value has alias t.
    assert len(db.write_calls) == 3
    replace_sql, insert_sql, delete_sql = [call["query"] for call in db.write_calls]
    assert "(doc_type, doc_id, title, record_deleted)" in insert_sql
    assert "SELECT t.doc_type, t.doc_id, t.title, t.record_deleted" in insert_sql
    assert "WHERE (NOT (p.title <=> t.title) OR NOT (p.record_deleted <=> t.record_deleted))" in replace_sql
    assert "p.title = t.title" in replace_sql

    # row_id and generic deleted metadata are absent from comparison/filter predicates.
    for sql in (replace_sql, insert_sql, delete_sql):
        assert "t.deleted" not in sql
        assert "p.row_id" not in sql

# Public Function: Verify key-only tables produce valid INSERT SQL and skip empty UPDATE statements.
def test_direct_apply_without_payload_inserts_keys_only(tmp_path) -> None:
    repo, db = _make_repo(tmp_path, columns=["row_id", "doc_type", "doc_id", "deleted"])

    # Only insert and delete are executable because there is no common business payload.
    repo.commit_table_changes(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        spec             = _doc_spec(),
        actions          = ("commit",),
        schema_overrides = SCHEMA_OVERRIDES,
    )

    # No trailing comma or invalid empty SET survives the payload-free branch.
    assert len(db.write_calls) == 2
    insert_sql = db.write_calls[0]["query"]
    assert "(doc_type, doc_id)" in insert_sql
    assert "SELECT t.doc_type, t.doc_id" in insert_sql
    assert "UPDATE" not in insert_sql
    assert repo._build_changed_condition([]) == "0 = 1"
    assert repo._build_changed_condition(["title"]).startswith("(NOT")

# Public Function: Verify evaluation uses real wrapped counts for inserts, deletes, and changed rows.
def test_count_table_changes_reports_replace_total(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [4, 2, 3]

    # The former hardcoded replacement zero is replaced with the third actual COUNT(*) response.
    counts = repo.count_table_changes(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        spec             = _doc_spec(),
        schema_overrides = SCHEMA_OVERRIDES,
    )

    # Every operation has a COUNT wrapper and physical-row filters never reference deleted.
    assert counts == {"insert": 4, "delete": 2, "replace": 3}
    assert len(db.read_calls) == 3
    assert all("SELECT COUNT(*) FROM (" in call["query"] for call in db.read_calls)
    assert all("t.deleted" not in call["query"] for call in db.read_calls)

# Public Function: Verify generated insert/delete/update pairs preserve business values and transactions.
def test_generated_forward_and_rollback_sql_for_all_operations(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [1, 1, 1]
    db.chunk_results = [
        [("Person", "p2", "new title", 0)],
        [("Person", "p2")],
        [("Person", "old")],
        [("Person", "old", "old title", 1)],
        [("Person", "p1", "new title", 0)],
        [("Person", "p1", "old title", 1)],
    ]

    # Generate one source-only, target-only, and changed row in each forward/rollback pair.
    patch_root = repo.generate_patch_files(
        source_engine      = "coresrv",
        target_engine      = "coresrv",
        table_specs        = [_doc_spec()],
        schema_overrides   = SCHEMA_OVERRIDES,
        replace_batch_size = 10,
        delete_batch_size  = 10,
        insert_batch_size  = 10,
    )
    patch_dir = patch_root / "patch"
    rollback_dir = patch_root / "rollback"
    forward = {
        op: _read_gzip(patch_dir / f"Index_D_Person_{op.upper()}.sql.gz")
        for op in ("insert", "delete", "replace")
    }
    rollback = {
        op: _read_gzip(rollback_dir / f"Index_D_Person_{op.upper()}.sql.gz")
        for op in ("insert", "delete", "replace")
    }

    # Changed files retain their REPLACE names but use source/target values in key-predicated UPDATEs.
    assert "UPDATE Index_D_Person" in forward["replace"]
    assert "SET title = 'new title', record_deleted = 0" in forward["replace"]
    assert "WHERE doc_type = 'Person' AND doc_id = 'p1'" in forward["replace"]
    assert "SET title = 'old title', record_deleted = 1" in rollback["replace"]
    assert "REPLACE INTO" not in forward["replace"] + rollback["replace"]

    # Insert and delete directions capture the necessary keys and old/new payload images.
    assert "INSERT INTO Index_D_Person (doc_type, doc_id, title, record_deleted)" in forward["insert"]
    assert "('Person', 'p2', 'new title', 0)" in forward["insert"]
    assert "DELETE FROM Index_D_Person" in rollback["insert"]
    assert "('Person', 'p2')" in rollback["insert"]
    assert "('Person', 'old')" in forward["delete"]
    assert "('Person', 'old', 'old title', 1)" in rollback["delete"]

    # Every generated file owns exactly one transaction and every retrieval is deterministically ordered.
    for sql in [*forward.values(), *rollback.values()]:
        assert sql.startswith("SET NAMES utf8mb4;\nSTART TRANSACTION;\n")
        assert sql.endswith("COMMIT;\n")
    chunk_queries = [call["query"] for call in db.read_calls if "LIMIT" in call["query"]]
    assert len(chunk_queries) == 6
    assert all("ORDER BY" in query for query in chunk_queries)

# Public Function: Verify dry-run and legitimate absent operation files execute zero writes.
def test_apply_patch_files_dry_run_and_missing_operations(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    patch_dir = tmp_path / "patch"
    patch_dir.mkdir()
    _write_gzip(
        patch_dir / "Index_D_Person_INSERT.sql.gz",
        "SET NAMES utf8mb4;\nSTART TRANSACTION;\nCOMMIT;\n",
    )

    # Only INSERT exists; missing REPLACE/DELETE are legitimate zero-row operations.
    applied = repo.apply_patch_files(
        patch_dir     = patch_dir,
        target_engine = "coresrv",
        target_schema = "graphsearch_prod_mirror",
        table_specs   = [_doc_spec()],
        dry_run       = True,
    )

    # Dry-run reads metadata/snippets only and does not claim any applied-file counts.
    assert applied == {"replace": 0, "insert": 0, "delete": 0}
    assert db.file_calls == []
    assert db.write_calls == []

# Public Function: Verify a false file-executor result raises and temporary SQL is cleaned up.
def test_apply_patch_files_rejects_non_generated_or_failed_file(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    patch_dir = tmp_path / "patch"
    patch_dir.mkdir()
    _write_gzip(patch_dir / "Index_D_Person_INSERT.sql.gz", "START TRANSACTION;\nCOMMIT;\n")
    db.file_result = False

    # The adapter cannot mistake execute_query_from_file=False for a successful application.
    with pytest.raises(RuntimeError, match="could not execute|rejected"):
        repo.apply_patch_files(
            patch_dir     = patch_dir,
            target_engine = "coresrv",
            target_schema = "graphsearch_prod_mirror",
            table_specs   = [_doc_spec()],
        )

    # The decompressed file is local to the patch handoff and removed despite executor failure.
    assert len(db.file_calls) == 1
    assert list(patch_dir.glob(".apply_*.sql")) == []

# Public Function: Verify cross-engine joins are rejected and page profiles never resolve graph_cache.
def test_same_server_requirement_and_page_profile_schema(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)

    # Rejection happens before any table query because this adapter implements SQL joins only.
    with pytest.raises(ValueError, match="same-server"):
        repo.create_patch(
            source_engine = "coresrv",
            target_engine = "other",
            table_specs   = [_doc_spec()],
        )
    assert db.read_calls == []

    # FakeConfig deliberately has no graph_cache key, so successful resolution proves GraphSearch use.
    schemas = repo._resolve_schemas(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        spec             = IndexTableSpec(table_type="page_profile"),
        schema_overrides = SCHEMA_OVERRIDES,
    )
    assert schemas == ("graphsearch_test", "graphsearch_prod_mirror")

# Public Function: Verify count-preflight cap overflow warns, skips one table, and continues generation.
def test_generation_cap_overflow_skips_table_and_continues(tmp_path, monkeypatch) -> None:
    repo, db = _make_repo(tmp_path, patch_max_rows=1)
    _register_doc_table(db, "Course")
    db.count_results = [2, 1, 0, 0]
    db.chunk_results = [
        [("Course", "c1", "course title", 0)],
        [("Course", "c1")],
    ]
    messages = []
    monkeypatch.setattr(repo, "_log", lambda color, message: messages.append(message))

    # Person overflows before chunk retrieval, then Course emits its valid forward/rollback INSERT pair.
    patch_root = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec(), _doc_spec("Course")],
        schema_overrides = SCHEMA_OVERRIDES,
    )

    # The root remains for successful work, while Person has no files and no paginated row queries.
    assert (patch_root / "patch" / "Index_D_Course_INSERT.sql.gz").is_file()
    assert (patch_root / "rollback" / "Index_D_Course_INSERT.sql.gz").is_file()
    assert list(patch_root.glob("*/*Person*.sql.gz")) == []
    person_chunks = [
        call["query"] for call in db.read_calls
        if "LIMIT" in call["query"] and "Index_D_Person" in call["query"]
    ]
    assert person_chunks == []
    assert sum("⚠️ IGNORED Index_D_Person" in message for message in messages) == 1
    report = repo.last_generation_report
    assert report.ignored_tables == {"Index_D_Person": "INSERT=2 > patch_max_rows=1"}
    assert (report.selected_tables, report.planned_tables, report.completed_tables) == (2, 1, 1)
    assert report.generated_pairs == 1

# Public Function: Verify streamed overflow deletes only its new pair and preserves resumed/other-table work.
def test_streamed_cap_overflow_cleans_current_pair_and_continues(tmp_path) -> None:
    repo, db = _make_repo(tmp_path / "stream", patch_max_rows=1)
    _register_doc_table(db, "Course")
    run_root = tmp_path / "resume-root"
    patch_dir = run_root / "patch"
    rollback_dir = run_root / "rollback"
    patch_dir.mkdir(parents=True)
    rollback_dir.mkdir()
    preserved_paths = (
        patch_dir / "Index_D_Person_INSERT.sql.gz",
        rollback_dir / "Index_D_Person_INSERT.sql.gz",
    )
    complete_sql = "SET NAMES utf8mb4;\nSTART TRANSACTION;\nCOMMIT;\n"
    for path in preserved_paths:
        _write_gzip(path, complete_sql)
    original_bytes = {path: path.read_bytes() for path in preserved_paths}
    db.chunk_results = [
        [("Person", "p1"), ("Person", "p2")],
        [("Person", "p1", "first", 0), ("Person", "p2", "second", 0)],
        [("Course", "c1", "course title", 0)],
        [("Course", "c1")],
    ]

    # Person resumes INSERT, overflows newly streamed DELETE, and leaves Course eligible to finish afterward.
    result_root = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec(), _doc_spec("Course")],
        schema_overrides = SCHEMA_OVERRIDES,
        skip_count       = True,
        output_folder    = run_root,
    )

    # Only the untrusted DELETE pair disappears; resumed INSERT bytes and later Course artifacts survive.
    assert result_root == run_root
    for path, content in original_bytes.items():
        assert path.read_bytes() == content
    assert not (patch_dir / "Index_D_Person_DELETE.sql.gz").exists()
    assert not (rollback_dir / "Index_D_Person_DELETE.sql.gz").exists()
    assert (patch_dir / "Index_D_Course_INSERT.sql.gz").is_file()
    assert (rollback_dir / "Index_D_Course_INSERT.sql.gz").is_file()
    report = repo.last_generation_report
    assert report.ignored_tables == {"Index_D_Person": "DELETE=2 > patch_max_rows=1"}
    assert report.generated_pairs == 1
    assert report.resumed_pairs == 0
    assert report.completed_tables == 1

# Public Function: Verify dry-run cap overflow continues exact planning without creating an artifact root.
def test_generation_dry_run_cap_overflow_is_reported(tmp_path) -> None:
    repo, db = _make_repo(tmp_path, patch_max_rows=1)
    _register_doc_table(db, "Course")
    db.count_results = [2, 0, 0, 0]

    # Person is skipped after its first COUNT while Course still receives all three exact preflights.
    result = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec(), _doc_spec("Course")],
        schema_overrides = SCHEMA_OVERRIDES,
        dry_run          = True,
    )

    # Planning returns the historical None shape and exposes the ignored reason through its fresh report.
    assert result is None
    assert len(db.read_calls) == 4
    assert not (tmp_path / "runs").exists()
    assert repo.last_generation_report.planned_tables == 1
    assert repo.last_generation_report.completed_tables == 0
    assert repo.last_generation_report.ignored_tables == {
        "Index_D_Person": "INSERT=2 > patch_max_rows=1",
    }

# Public Function: Verify absent required tables remain fatal and remove a newly owned incomplete root.
def test_generation_missing_table_still_fails_and_cleans_new_root(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.missing_tables.add("graphsearch_test.Index_D_Person")
    with pytest.raises(FileNotFoundError, match="Required patch table"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
        )
    assert list((tmp_path / "runs").iterdir()) == []

# Public Function: Verify consecutive zero-row runs receive isolated roots with both expected children.
def test_generation_uses_unique_run_directories(tmp_path) -> None:
    repo, _db = _make_repo(tmp_path)

    # Zero-row operations are valid and omitted while each run retains empty patch/rollback directories.
    first_root = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
    )
    second_root = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
        skip_count       = True,
    )

    # Distinct roots prevent same-minute reuse; exclusive directory creation also handles fixed-clock collisions.
    assert first_root != second_root
    assert (first_root / "patch").is_dir() and (first_root / "rollback").is_dir()
    assert (second_root / "patch").is_dir() and (second_root / "rollback").is_dir()

# Public Function: Verify canonical and legacy module paths expose the identical implementation class.
def test_canonical_module_reexports_repaired_implementation() -> None:
    assert canonical_module.MySQLIndexDeploy is implementation_module.MySQLIndexDeploy

# Internal Function: Supply documents, links, and a shared page profile for exclusion tests.
def _object_type_filter_specs() -> list[IndexTableSpec]:
    return [
        IndexTableSpec(table_type="doc", doc_type="Course"),
        IndexTableSpec(
            table_type   = "doclink",
            doc_type     = "Course",
            link_type    = "Lecture",
            link_subtype = "SEM",
        ),
        IndexTableSpec(table_type="doc", doc_type="Person"),
        IndexTableSpec(table_type="page_profile"),
    ]

# Public Function: Verify both CLIs exclude matching document/link tables with normalized comma lists.
@pytest.mark.parametrize("script_module", [create_patch_script, apply_patch_script])
def test_object_type_exclusions_preserve_other_tables(script_module) -> None:
    specs = _object_type_filter_specs()
    person_and_profile = script_module._filter_excluded_object_types(specs, " Course ")
    only_profile = script_module._filter_excluded_object_types(specs, "Course, Person, Course")

    # Course's doc and link disappear together, while Person and the type-independent profile survive.
    assert [spec.doc_type for spec in person_and_profile] == ["Person", None]
    assert [spec.table_type for spec in only_profile] == ["page_profile"]
    assert script_module._filter_excluded_object_types(specs, None) == specs
    assert script_module._filter_excluded_object_types(specs, " , ") == specs

# Public Function: Verify exclusion typos fail explicitly instead of widening generation or application.
@pytest.mark.parametrize("script_module", [create_patch_script, apply_patch_script])
def test_object_type_exclusions_reject_unknown_types(script_module) -> None:
    with pytest.raises(ValueError, match="Unknown or undiscovered.*MissingType"):
        script_module._filter_excluded_object_types(
            _object_type_filter_specs(),
            "Course, MissingType",
        )

# Public Function: Verify generation dry-run emits the exact counted plan without files or row chunks.
def test_generation_dry_run_counts_and_plans_without_artifacts(tmp_path, monkeypatch) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [4, 2, 3]
    messages = []
    monkeypatch.setattr(repo, "_log", lambda color, message: messages.append(message))

    # Discovery metadata and the three normal COUNT(*) preflights are sufficient for the exact plan.
    result = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
        dry_run          = True,
    )

    # No unique root, chunk retrieval, or write survives dry-run, while its familiar operation totals remain visible.
    assert result is None
    assert len(db.read_calls) == 3
    assert all("SELECT COUNT(*) FROM (" in call["query"] for call in db.read_calls)
    assert all("LIMIT" not in call["query"] for call in db.read_calls)
    assert db.write_calls == []
    assert not (tmp_path / "runs").exists()
    assert "📊 Diff plan: INSERT=4, DELETE=2, UPDATE=3 rows" in messages

# Public Function: Verify dry-run rejects unknown-total planning before queries or root creation.
def test_generation_dry_run_rejects_skip_count_without_artifacts(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)

    # The exact-count dependency is enforced at the public adapter boundary used by the CLI.
    with pytest.raises(ValueError, match="dry-run requires COUNT"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
            skip_count       = True,
            dry_run          = True,
        )

    # Rejection leaves both the database fake and the configured artifact parent untouched.
    assert db.read_calls == []
    assert db.write_calls == []
    assert not (tmp_path / "runs").exists()

# Public Function: Verify resume preserves all six generated gzip bytes and mtimes without requerying rows.
def test_generation_resume_reuses_complete_pairs_without_retrieval(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [1, 1, 1]
    db.chunk_results = [
        [("Person", "p2", "new title", 0)],
        [("Person", "p2")],
        [("Person", "old")],
        [("Person", "old", "old title", 1)],
        [("Person", "p1", "new title", 0)],
        [("Person", "p1", "old title", 1)],
    ]
    original_root = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
    )
    artifact_paths = sorted(original_root.glob("*/*.sql.gz"))
    original_bytes = {path: path.read_bytes() for path in artifact_paths}
    original_mtimes = {path: path.stat().st_mtime_ns for path in artifact_paths}

    # A fresh metadata-capable fake has current counts but deliberately supplies no chunk results.
    resume_repo, resume_db = _make_repo(tmp_path)
    resume_db.count_results = [1, 1, 1]
    resumed_root = resume_repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
        output_folder    = original_root,
    )

    # Only COUNT(*) preflights repeat; every resumed artifact is the identical untouched inode content.
    assert len(artifact_paths) == 6
    assert resumed_root == original_root
    assert len(resume_db.read_calls) == 3
    assert all("COUNT(*)" in call["query"] for call in resume_db.read_calls)
    assert all("LIMIT" not in call["query"] for call in resume_db.read_calls)
    for path in artifact_paths:
        assert path.read_bytes() == original_bytes[path]
        assert path.stat().st_mtime_ns == original_mtimes[path]

# Public Function: Verify one-sided and empty pairs fail closed without modifying existing content.
@pytest.mark.parametrize("empty_rollback", [False, True])
def test_generation_resume_rejects_partial_or_empty_pair(tmp_path, empty_rollback) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [1, 1, 1]
    run_root = tmp_path / "existing-run"
    patch_dir = run_root / "patch"
    rollback_dir = run_root / "rollback"
    patch_dir.mkdir(parents=True)
    rollback_dir.mkdir()
    forward_path = patch_dir / "Index_D_Person_INSERT.sql.gz"
    rollback_path = rollback_dir / "Index_D_Person_INSERT.sql.gz"
    _write_gzip(forward_path, "SET NAMES utf8mb4;\nSTART TRANSACTION;\nCOMMIT;\n")
    if empty_rollback:
        rollback_path.touch()
    original_bytes = forward_path.read_bytes()
    original_mtime = forward_path.stat().st_mtime_ns

    # Preflight may count the operation, but no corrupt pair is repaired by an implicit one-sided regeneration.
    with pytest.raises(RuntimeError, match="partial/corrupt existing pair"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
            output_folder    = run_root,
        )

    # The supplied root survives for operator recovery and its populated member stays byte-for-byte unchanged.
    assert run_root.is_dir()
    assert forward_path.read_bytes() == original_bytes
    assert forward_path.stat().st_mtime_ns == original_mtime
    assert all("LIMIT" not in call["query"] for call in db.read_calls)

# Public Function: Verify nonempty but logically truncated gzip files are not trusted as completed work.
def test_generation_resume_rejects_uncommitted_nonempty_pair(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [1, 1, 1]
    run_root = tmp_path / "interrupted-run"
    patch_dir = run_root / "patch"
    rollback_dir = run_root / "rollback"
    patch_dir.mkdir(parents=True)
    rollback_dir.mkdir()
    partial_sql = "SET NAMES utf8mb4;\nSTART TRANSACTION;\nUPDATE Index_D_Person SET title = 'partial';\n"
    artifact_paths = (
        patch_dir / "Index_D_Person_INSERT.sql.gz",
        rollback_dir / "Index_D_Person_INSERT.sql.gz",
    )
    for path in artifact_paths:
        _write_gzip(path, partial_sql)
    original_bytes = {path: path.read_bytes() for path in artifact_paths}

    # Both files are nonempty valid gzip containers, yet their missing COMMIT marks an interrupted SQL pair.
    with pytest.raises(RuntimeError, match="partial/corrupt existing pair"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
            output_folder    = run_root,
        )

    # Integrity failure preserves the evidence for manual review and skips all row retrieval.
    for path, content in original_bytes.items():
        assert path.read_bytes() == content
    assert all("LIMIT" not in call["query"] for call in db.read_calls)

# Public Function: Verify populated artifacts cannot survive an exact current zero-count operation.
def test_generation_resume_rejects_stale_pair_when_expected_count_is_zero(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.count_results = [0, 1, 1]
    run_root = tmp_path / "stale-run"
    patch_dir = run_root / "patch"
    rollback_dir = run_root / "rollback"
    patch_dir.mkdir(parents=True)
    rollback_dir.mkdir()
    forward_path = patch_dir / "Index_D_Person_INSERT.sql.gz"
    rollback_path = rollback_dir / "Index_D_Person_INSERT.sql.gz"
    _write_gzip(forward_path, "old forward SQL\n")
    _write_gzip(rollback_path, "old rollback SQL\n")
    original_bytes = {path: path.read_bytes() for path in (forward_path, rollback_path)}

    # Pair validation precedes the normal zero-row shortcut so obsolete executable SQL fails explicitly.
    with pytest.raises(RuntimeError, match="stale existing pair"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
            output_folder    = run_root,
        )

    # Neither side is removed or rewritten and stale rows are never fetched for regeneration.
    for path, content in original_bytes.items():
        assert path.read_bytes() == content
    assert all("LIMIT" not in call["query"] for call in db.read_calls)

# Public Function: Verify resume receives the run ROOT rather than a forward or rollback child directory.
def test_generation_rejects_patch_child_as_output_folder(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)

    # Child-path rejection happens before table discovery queries or accidental directory creation.
    with pytest.raises(ValueError, match="run ROOT"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
            output_folder    = tmp_path / "patch",
        )
    assert not (tmp_path / "patch").exists()
    assert db.read_calls == []

# Public Function: Verify chunk retrieval advances one task by actual rows with no batching duplicates.
def test_chunk_progress_advances_once_by_actual_retrieved_rows(tmp_path) -> None:
    repo, db = _make_repo(tmp_path)
    db.chunk_results = [
        [("Person", "p1"), ("Person", "p2")],
        [("Person", "p3")],
    ]
    progress = RecordingProgress()

    # Two deterministic pages contain three rows and exercise known seam behavior without a live terminal.
    chunks = repo._fetch_rows_chunked(
        engine_name = "coresrv",
        query       = "SELECT doc_type, doc_id FROM Index_D_Person ORDER BY doc_id",
        chunk_size  = 2,
        progress    = progress,
        task_id     = 7,
    )
    rows = [row for chunk in chunks for row in chunk]

    # Only the retrieval seam contributes 2 + 1 updates for the exact three collected rows.
    assert rows == [("Person", "p1"), ("Person", "p2"), ("Person", "p3")]
    assert progress.updates == [(7, 2), (7, 1)]
    assert sum(advance for _task_id, advance in progress.updates) == len(rows)
    assert len(db.read_calls) == 2

# Public Function: Verify plain progress logs exact start and final row totals without a Rich live display.
@pytest.mark.parametrize(("total", "completion"), [(2, "completed 2/2 rows (100.0%)"), (None, "completed 2 rows (total unknown)")])
def test_plain_progress_logs_known_and_unknown_completion(total, completion) -> None:
    messages = []
    progress = implementation_module._PlainProgress(
        log   = lambda color, message: messages.append(message),
        clock = lambda: 0.0,
    )

    # Two actual row advances are accumulated immediately, while the fixed clock suppresses periodic entries.
    task_id = progress.add_task("Index_D_Person: INSERT forward", total=total)
    progress.update(task_id, advance=1)
    progress.update(task_id, advance=1)
    progress.complete_task(task_id)
    progress.complete_task(task_id)

    # Start and idempotent completion each occur once, with no bar rendering or interval sleeping required.
    assert messages[0].endswith("Index_D_Person: INSERT forward: started; total=" + (
        "2 rows" if total is not None else "unknown"
    ))
    assert sum("completed" in message for message in messages) == 1
    assert messages[-1].endswith(f"Index_D_Person: INSERT forward: {completion}")
    assert all("processed" not in message for message in messages)

# Public Function: Verify auto observes stdout's TTY status and interactive/log override it explicitly.
def test_output_mode_resolution_and_validation(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(implementation_module.sys.stdout, "isatty", lambda: False)

    # Redirected auto output is plain, whereas an explicit interactive request remains live and forced.
    redirected_repo, _db = _make_repo(tmp_path / "redirected")
    forced_repo, _db = _make_repo(tmp_path / "forced", output_mode="interactive")
    assert redirected_repo.effective_output_mode == "log"
    assert isinstance(redirected_repo._create_progress(), implementation_module._PlainProgress)
    assert forced_repo.effective_output_mode == "interactive"
    assert isinstance(forced_repo._create_progress(), implementation_module.Progress)

    # A real terminal enables the legacy live bars automatically, and invalid modes fail at construction.
    monkeypatch.setattr(implementation_module.sys.stdout, "isatty", lambda: True)
    terminal_repo, _db = _make_repo(tmp_path / "terminal")
    assert terminal_repo.effective_output_mode == "interactive"
    with pytest.raises(ValueError, match="output_mode must be one of"):
        _make_repo(tmp_path / "invalid", output_mode="silent")

# Public Function: Verify timestamps are opt-in and use the shared local ISO-like message prefix.
def test_adapter_timestamp_prefix_is_opt_in(tmp_path, monkeypatch) -> None:
    printed = []
    monkeypatch.setattr(implementation_module.rich, "print", lambda value: printed.append(str(value)))
    plain_repo, _db = _make_repo(tmp_path / "plain")
    timed_repo, _db = _make_repo(tmp_path / "timed", include_timestamps=True)

    # The unchanged default carries no date, while enabled messages prefix one local timestamp and text.
    plain_repo._log("cyan", "Status message")
    timed_repo._log("cyan", "Status message")
    assert printed[0] == "[cyan]Status message[/cyan]"
    assert re.fullmatch(
        r"\[cyan]\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} Status message\[/cyan]",
        printed[1],
    )

# Public Function: Verify output presentation options cannot alter any generated SQL statement byte.
def test_generation_sql_is_identical_across_output_options(tmp_path) -> None:
    default_repo, default_db = _make_repo(tmp_path / "default")
    option_repo, option_db = _make_repo(
        tmp_path / "options",
        output_mode        = "log",
        include_timestamps = True,
    )
    for db in (default_db, option_db):
        db.count_results = [1, 0, 0]
        db.chunk_results = [
            [("Person", "p2", "new title", 0)],
            [("Person", "p2")],
        ]

    # Both fakes return identical rows while one run exercises redirected plain logs with timestamps.
    default_root = default_repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
    )
    option_root = option_repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
    )

    # Both directions retain identical decompressed SQL bytes despite different roots and presentation.
    for child in ("patch", "rollback"):
        default_paths = sorted((default_root / child).glob("*.sql.gz"))
        option_paths = sorted((option_root / child).glob("*.sql.gz"))
        assert [path.name for path in default_paths] == [path.name for path in option_paths]
        assert len(default_paths) == 1
        for default_path, option_path in zip(default_paths, option_paths):
            assert default_path.read_bytes() != b""
            assert _read_gzip(default_path).encode("utf-8") == _read_gzip(option_path).encode("utf-8")

# Public Function: Verify exact physical exclusions trim, deduplicate, and include the shared page profile.
@pytest.mark.parametrize("script_module", [create_patch_script, apply_patch_script])
def test_table_exclusions_are_exact_and_include_page_profile(script_module) -> None:
    specs = _object_type_filter_specs()
    course_link = "Index_D_Course_L_Lecture_T_SEM"

    # Duplicate padded input removes only the named link and preserves its document and all other families.
    filtered = script_module._filter_excluded_tables(specs, f" {course_link}, {course_link} ")
    assert [MySQLIndexDeploy._table_name(spec) for spec in filtered] == [
        "Index_D_Course",
        "Index_D_Person",
        "Data_N_Object_T_PageProfile",
    ]

    # Unlike object-type exclusion, an exact page-profile request deliberately removes that shared table.
    without_profile = script_module._filter_excluded_tables(
        specs,
        " Data_N_Object_T_PageProfile,Data_N_Object_T_PageProfile ",
    )
    assert all(spec.table_type != "page_profile" for spec in without_profile)
    assert script_module._filter_excluded_tables(specs, None) == specs

# Public Function: Verify unknown tables fail even when names overlap earlier object-type exclusion.
@pytest.mark.parametrize("script_module", [create_patch_script, apply_patch_script])
def test_table_exclusions_validate_original_specs_and_compose_safely(script_module) -> None:
    original_specs = _object_type_filter_specs()
    with pytest.raises(ValueError, match="Unknown or undiscovered table.*MissingTable"):
        script_module._filter_excluded_tables(
            original_specs,
            "Index_D_Course,MissingTable",
            original_specs = original_specs,
        )

    # Removing Course first does not make its known link unknown to the subsequent exact-table filter.
    filtered = script_module._filter_excluded_object_types(original_specs, "Course")
    filtered = script_module._filter_excluded_tables(
        filtered,
        "Index_D_Course_L_Lecture_T_SEM, Index_D_Person",
        original_specs = original_specs,
    )

    # Object/table exclusions form a union, and a later single-table selection cannot re-include a removed spec.
    assert [spec.table_type for spec in filtered] == ["page_profile"]
    single_table = [
        spec for spec in filtered
        if MySQLIndexDeploy._table_name(spec) == "Index_D_Person"
    ]
    assert single_table == []

# Public Function: Verify the generated apply handoff retains normalized object and table exclusions.
def test_apply_handoff_preserves_exclusions(tmp_path) -> None:
    command = create_patch_script._build_apply_handoff(
        tmp_path / "run",
        raw_object_exclusions = " Person, Course,Person ",
        raw_table_exclusions  = (
            " Data_N_Object_T_PageProfile,Index_D_Course_L_Lecture_T_SEM,"
            "Data_N_Object_T_PageProfile "
        ),
    )

    # Both options are copyable, sorted, trimmed, and deduplicated so apply cannot widen generated scope.
    assert "--exclude-object-types Course,Person" in command
    assert (
        "--exclude-tables Data_N_Object_T_PageProfile,Index_D_Course_L_Lecture_T_SEM"
        in command
    )
    assert command.count("--exclude-object-types") == 1
    assert command.count("--exclude-tables") == 1

# Public Function: Verify the public report remains fresh and inspectable after an all-ignored generation run.
def test_all_ignored_generation_keeps_empty_root_and_public_report(tmp_path) -> None:
    repo, db = _make_repo(tmp_path, patch_max_rows=1)
    db.count_results = [2]

    # A single overflowing selection reaches normal completion without files or processed-table credit.
    patch_root = repo.generate_patch_files(
        source_engine    = "coresrv",
        target_engine    = "coresrv",
        table_specs      = [_doc_spec()],
        schema_overrides = SCHEMA_OVERRIDES,
    )

    # Empty patch/rollback children remain useful evidence and the ignored reason prevents a false success claim.
    assert (patch_root / "patch").is_dir()
    assert (patch_root / "rollback").is_dir()
    assert list(patch_root.glob("*/*.sql.gz")) == []
    assert repo.last_generation_report.selected_tables == 1
    assert repo.last_generation_report.completed_tables == 0
    assert repo.last_generation_report.ignored_tables["Index_D_Person"].startswith("INSERT=2 >")

# Public Function: Verify UTF-8 output logs capture shared script/adapter output and flush after exceptions.
def test_output_log_captures_progress_warning_summary_and_exception(tmp_path) -> None:
    log_path = tmp_path / "new" / "nested" / "operator.log"
    create_patch_script._configure_output_log(log_path, output_mode="log")
    repo, _db = _make_repo(
        tmp_path / "repo",
        output_mode = "log",
        console     = create_patch_script.console,
    )
    report = implementation_module.GenerationReport(selected_tables=1)
    report.ignore("Index_D_Person", "INSERT=2,067,274 > patch_max_rows=1,000,000")
    repo.last_generation_report = report

    # Internal Function: Emit shared Rich content and final summary before raising an expected test failure.
    @create_patch_script._capture_output_log
    def _write_log_then_fail():
        create_patch_script._print("📋 Script marker")
        repo._log("bold yellow", f"⚠️ IGNORED Index_D_Person: {report.ignored_tables['Index_D_Person']}")
        progress = repo._create_progress()
        task_id = progress.add_task("Index_D_Person: INSERT forward", total=None)
        progress.update(task_id, advance=2)
        progress.complete_task(task_id)
        create_patch_script._print_generation_summary(report, dry_run=False)
        raise RuntimeError("expected test failure")

    # The decorator preserves the exception while its finally block writes parent directories and UTF-8 text.
    with pytest.raises(RuntimeError, match="expected test failure"):
        _write_log_then_fail()
    logged = log_path.read_text(encoding="utf-8")
    assert log_path.parent.is_dir()
    assert "📋 Script marker" in logged
    assert "⚠️ IGNORED Index_D_Person" in logged
    assert "INSERT=2,067,274 > patch_max_rows=1,000,000" in logged
    assert "INSERT forward: completed 2 rows" in logged
    assert "Run summary" in logged
    assert "\x1b" not in logged
    assert create_patch_script._output_log_path is None

# Public Function: Verify both real Rich consoles accept timestamp mode and finalize their logs.
@pytest.mark.parametrize("script_module", [create_patch_script, apply_patch_script])
def test_script_timestamp_console_is_runtime_compatible(script_module, tmp_path, monkeypatch) -> None:
    log_path = tmp_path / script_module.__name__.rsplit(".", maxsplit=1)[-1] / "timestamps.log"
    monkeypatch.setattr(script_module, "_include_timestamps", True)
    script_module._configure_output_log(log_path, output_mode="log")

    # Exercise the installed Rich API directly rather than asserting constructor options introspectively.
    script_module._print("Timestamp console smoke marker")
    script_module._save_output_log()

    # Constructor-level log configuration adds the timestamp without log_time/log_path call kwargs.
    logged = log_path.read_text(encoding="utf-8")
    assert "Timestamp console smoke marker" in logged
    assert re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", logged)
    assert "\x1b" not in logged
    assert script_module._output_log_path is None
