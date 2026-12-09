# graphregistry/tests/unit_tests/adapters/persistence/mysql/test_rpo_rustscoresmatrix.py
"""Verify _RUST extraction, canonicalization, and transactional lifecycle SQL."""
from __future__ import annotations
from pathlib import Path
import pytest
from graphregistry.adapters.persistence.mysql.repositories.rpo_rustscoresmatrix import AS_RUST_TABLE, GBC_RUST_TABLE, MySQLRustScoresMatrixRepository
from graphregistry.domain.models.pipeline.mdl_scores import CoursePairScore

# Capture transactional statements and their literal parameter dictionaries while
# providing the SQLAlchemy context-manager surface used by the publication method.
#==================#
# Class Definition #
#==================#
class FakeConnection:

    # Public Method: Initialize an ordered statement log shared with the engine.
    def __init__(self) -> None:
        self.calls = []

    # Public Method: Return this recording connection as a transaction resource.
    def __enter__(self):
        return self

    # Public Method: Close the fake transaction without committing real state.
    def __exit__(self, exc_type, exc_value, traceback):
        del exc_type, exc_value, traceback
        return False

    # Public Method: Record textual SQL and positional/execmany parameter payloads.
    def execute(self, statement, parameters=None):
        self.calls.append((str(statement), parameters))

# Supply one fake transactional connection through the DatabaseClient engine port.
#==================#
# Class Definition #
#==================#
class FakeEngine:

    # Public Method: Initialize the transaction shared by the test assertions.
    def __init__(self) -> None:
        self.connection = FakeConnection()

    # Public Method: Enter the one fake transaction used for both matrix writes.
    def begin(self):
        return self.connection

# Return fixed active associations and expose extraction plus engine-call history.
#==================#
# Class Definition #
#==================#
class FakeGraphDB:

    # Public Method: Initialize source rows, the fake engine, and optional calls.
    def __init__(self) -> None:
        self.engine = FakeEngine()
        self.read_calls = []
        self.engine_calls = []
        self.query_results = [('CS-422', 'x', 0.8)]

    # Public Method: Return one Course association independent of query rendering.
    def execute_query(self, **kwargs):
        self.read_calls.append(kwargs)
        return self.query_results

    # Public Method: Record the requested engine name before returning its fake.
    def get_engine(self, engine_name):
        self.engine_calls.append(engine_name)
        return self.engine

# Resolve all cache work to fixed test names without reading global configuration.
#==================#
# Class Definition #
#==================#
class FakeSchemaResolver:

    # Public Method: Return the core MySQL engine and isolated graph-cache schema.
    def for_graph_cache(self):
        return ('coresrv', 'graph_cache')

    # Public Method: Resolve Course catalog checks to the registry node schema.
    def for_object_type(self, object_type):
        assert object_type == 'Course'
        return ('coresrv', 'graph_registry')

# Public Function: Build a repository whose batch size is small enough to expose
# accidental splitting and whose calls remain completely in memory.
def _repository():
    db = FakeGraphDB()
    return MySQLRustScoresMatrixRepository(
        db               = db,
        schema_resolver  = FakeSchemaResolver(),
        write_batch_size = 1000,
    ), db

# Public Function: Build one valid pair while allowing orientation-specific tests
# to swap endpoints and norms without duplicating unrelated fixture values.
def _pair(from_id='CS-422', to_id='CS-423'):
    return CoursePairScore(
        from_object_id    = from_id,
        to_object_id      = to_id,
        raw_score         = 2.0,
        n_shared_concepts = 4,
        from_norm         = 2.0,
        to_norm           = 5.0,
        score             = 0.2,
    )

# Public Function: Verify extraction filters active rows and the concept threshold
# without imposing legacy to_process filtering on nearest-neighbour candidates.
def test_load_course_scores_uses_complete_active_course_vectors() -> None:
    repository, db = _repository()

    # Mapping yields the source identifiers and score represented by the fake row.
    rows = repository.load_course_scores(0.15, actions=('print',))

    # The generated query preserves every Course candidate but excludes tombstones.
    query = db.read_calls[0]['query']
    assert "object_type = 'Course'" in query
    assert 'deleted = 0' in query
    assert 'score >= 0.15' in query
    assert 'to_process' not in query
    assert rows[0].object_id == 'CS-422'
    assert rows[0].score == pytest.approx(0.8)

# Public Function: Verify explicit source validation accepts active registry
# courses, independently of whether they have qualifying concept associations.
def test_validate_course_sources_uses_active_registry_catalog() -> None:
    repository, db = _repository()
    db.query_results = [('CS-422',), ('MICRO-110',)]

    # These catalog rows prove source validity even though no vector rows are
    # involved in this query; the parameters remain named SQL bind values.
    repository.validate_course_sources(('CS-422', 'MICRO-110'), actions=('print',))
    call = db.read_calls[-1]
    assert 'Nodes_N_Object' in call['query']
    assert 'record_deleted = 0' in call['query']
    assert call['params']['source_0'] == 'CS-422'
    assert call['params']['source_1'] == 'MICRO-110'

    # A missing catalog result is rejected before any scoring or publication.
    db.query_results = [('CS-422',)]
    with pytest.raises(ValueError, match='MICRO-110'):
        repository.validate_course_sources(('CS-422', 'MICRO-110'), actions=('eval',))

# Public Function: Verify both orientations collapse to one canonical pair and
# each matrix receives a tombstone update followed by its own batch upsert.
def test_publish_deduplicates_orientations_and_updates_both_rust_tables() -> None:
    repository, db = _repository()
    reverse = _pair('CS-423', 'CS-422')

    # Opposite top-N orientations carry equal score evidence and must not create
    # duplicate undirected cache rows.
    persisted = repository.publish_course_pairs(
        [_pair(), reverse], ('CS-422', 'CS-423'), actions=('commit',),
    )

    # Two UPDATEs and two INSERT batches are enclosed by one engine transaction.
    assert persisted == 1
    calls = db.engine.connection.calls
    assert len(calls) == 4
    assert GBC_RUST_TABLE in calls[0][0] and 'UPDATE' in calls[0][0]
    assert AS_RUST_TABLE in calls[1][0] and 'UPDATE' in calls[1][0]
    assert GBC_RUST_TABLE in calls[2][0] and 'INSERT' in calls[2][0]
    assert AS_RUST_TABLE in calls[3][0] and 'INSERT' in calls[3][0]

    # The first inserted canonical row retains raw score and shared support; the
    # second table additionally receives normalized cosine and raw_score fields.
    assert calls[2][1][0]['from_object_id'] == 'CS-422'
    assert calls[2][1][0]['raw_score'] == pytest.approx(2.0)
    assert calls[3][1][0]['score'] == pytest.approx(0.2)
    assert calls[3][1][0]['raw_score'] == pytest.approx(2.0)
    assert calls[3][1][0]['n_concepts_in_common'] == 4

# Public Function: Verify an empty fresh result still invalidates both affected
# table snapshots, preventing old scores from surviving below the new threshold.
def test_empty_refresh_tombstones_affected_pairs_without_inserts() -> None:
    repository, db = _repository()

    # No valid pairs does not mean no lifecycle work: old pairs for the requested
    # source must be marked deleted in both matrices.
    persisted = repository.publish_course_pairs([], ('CS-422',), actions=('commit',))

    # Exactly one invalidation statement per table is sufficient and no engine
    # operation beyond the shared transaction is required.
    calls = db.engine.connection.calls
    assert persisted == 0
    assert len(calls) == 2
    assert all('SET deleted = 1' in call[0] for call in calls)
    assert all('from_object_id IN' in call[0] for call in calls)
    assert calls[0][1]['from_source_ids'] == ('CS-422',)

# Public Function: Verify full refreshes avoid expanding source binds and eval
# publication does not even request a write engine.
def test_full_scope_and_eval_write_guards() -> None:
    repository, db = _repository()

    # A full transaction invalidates every persisted Course pair in each matrix.
    repository.publish_course_pairs([_pair()], None, actions=('commit',))
    full_update = db.engine.connection.calls[0][0]
    assert 'from_source_ids' not in full_update

    # Recreate clean state to prove an eval-only request has no write side effects.
    repository, db = _repository()
    persisted = repository.publish_course_pairs([_pair()], None, actions=('eval',))
    assert persisted == 0
    assert db.engine_calls == []
    assert db.engine.connection.calls == []

# Public Function: Verify static initialization contains exactly the isolated raw
# and adjusted Rust matrices, with comparison evidence and no legacy-name mutation.
def test_rust_schema_contains_raw_and_normalized_comparison_tables() -> None:
    schema = Path(__file__).resolve().parents[5].joinpath(
        'database/init/schemas/schema_graph_cache_test.sql'
    ).read_text()

    # Both names end in _RUST, keep the four-column unique pair key, and expose
    # shared-concept support alongside their corresponding score representations.
    for table_name in (GBC_RUST_TABLE, AS_RUST_TABLE):
        assert table_name.endswith('_RUST')
        table_start = schema.index(f'CREATE TABLE IF NOT EXISTS {table_name}')
        table_end = schema.index(';', table_start)
        definition = schema[table_start:table_end]
        assert 'UNIQUE KEY unique_key (from_object_type,from_object_id,to_object_type,to_object_id)' in definition
        assert 'n_concepts_in_common int(10) unsigned NOT NULL' in definition
        assert 'score double NOT NULL' in definition
    assert 'ScoresMatrix_AVG_RUST' not in schema
