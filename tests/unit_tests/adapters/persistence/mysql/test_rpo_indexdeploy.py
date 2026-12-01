# graphregistry/tests/unit_tests/adapters/persistence/mysql/test_rpo_indexdeploy.py
# Verify same-server GraphSearch deployment entirely with in-memory database fakes.
# Canned COUNT(*) responses and ordered chunk rows exercise direct SQL, forward and
# rollback artifacts, generation/apply dry-runs, exact progress accounting, safe
# resume behavior, safety failures, run isolation, exclusions, and the canonical
# import alias without connecting to MySQL or executing generated writes.
from __future__ import annotations
import gzip
from pathlib import Path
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
    return MySQLIndexDeploy(db=db, glbcfg=config), db

# Internal Function: Select the standard doc specification shared by focused tests.
def _doc_spec() -> IndexTableSpec:
    return IndexTableSpec(table_type="doc", doc_type="Person")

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

# Public Function: Verify cap overflow and absent required tables fail without leaving partial run roots.
def test_generation_fails_for_cap_overflow_and_missing_tables(tmp_path) -> None:
    repo, db = _make_repo(tmp_path, patch_max_rows=1)
    db.count_results = [2]

    # The first counted operation exceeds the cap, so generation fails before writing any artifact.
    with pytest.raises(ValueError, match="exceeding patch_max_rows"):
        repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
        )
    assert list((tmp_path / "runs").iterdir()) == []

    # Skipping count preflights still fails a streamed overflow and cleans the newly created run root.
    stream_repo, stream_db = _make_repo(tmp_path / "stream", patch_max_rows=1)
    stream_db.chunk_results = [
        [("Person", "p1", "first", 0), ("Person", "p2", "second", 0)],
        [("Person", "p1"), ("Person", "p2")],
    ]
    with pytest.raises(ValueError, match="streamed 2 rows"):
        stream_repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
            skip_count       = True,
        )
    assert list((tmp_path / "stream" / "runs").iterdir()) == []

    # A separate run with an absent required source table cannot silently emit an incomplete patch.
    missing_repo, missing_db = _make_repo(tmp_path / "missing")
    missing_db.missing_tables.add("graphsearch_test.Index_D_Person")
    with pytest.raises(FileNotFoundError, match="Required patch table"):
        missing_repo.generate_patch_files(
            source_engine    = "coresrv",
            target_engine    = "coresrv",
            table_specs      = [_doc_spec()],
            schema_overrides = SCHEMA_OVERRIDES,
        )
    assert list((tmp_path / "missing" / "runs").iterdir()) == []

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
