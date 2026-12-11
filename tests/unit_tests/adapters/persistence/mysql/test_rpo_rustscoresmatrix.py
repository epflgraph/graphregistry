# graphregistry/tests/unit_tests/adapters/persistence/mysql/test_rpo_rustscoresmatrix.py
# Verify typed _RUST extraction, catalog validation, domain routing, canonicalization,
# and transactional lifecycle SQL using in-memory database and configuration fakes.
# The schema assertions keep every native table isolated from legacy matrix writes.
from __future__ import annotations
from hashlib import sha256
from pathlib import Path
import json
import pytest
import sqlite3
from graphregistry.adapters.persistence.mysql.repositories.rpo_rustscoresmatrix import (
    AS_RUST_TABLE,
    EDUCATION_AS_RUST_TABLE,
    EDUCATION_GBC_RUST_TABLE,
    GBC_RUST_TABLE,
    ONTOLOGY_AS_RUST_TABLE,
    ONTOLOGY_GBC_RUST_TABLE,
    RESEARCH_AS_RUST_TABLE,
    RESEARCH_GBC_RUST_TABLE,
    MySQLRustScoresMatrixRepository,
)
from graphregistry.domain.models.pipeline.mdl_scores import CoursePairScore, DiskScoreCorpus
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair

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

    # Public Method: Record textual SQL and positional or execmany parameter payloads.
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

# Return configurable extraction rows and expose read plus engine-call history.
#==================#
# Class Definition #
#==================#
class FakeGraphDB:

    # Public Method: Initialize typed source rows, the fake engine, and call logs.
    def __init__(self) -> None:
        self.engine = FakeEngine()
        self.read_calls = []
        self.engine_calls = []
        self.query_results = [('Course', 'CS-422', 'x', 0.8)]
        self.stream_calls = []
        self.stream_error = None

    # Public Method: Record each parameterized query and return its configured rows.
    def execute_query(self, **kwargs):
        self.read_calls.append(kwargs)
        return self.query_results

    # Public Method: Record the bounded streaming call and emit one JSON object per
    # line into the caller-owned fixture path, including a numeric source identifier.
    def execute_query_stream_to_file(self, **kwargs):
        self.stream_calls.append(kwargs)
        if self.stream_error is not None:
            raise self.stream_error
        Path(kwargs['output_file']).write_text(
            '{"object_type":"Course","object_id":422,"concept_id":"x","score":0.8}\n'
            '{"object_type":"Course","object_id":"CS-423","concept_id":"y","score":0.6}\n',
            encoding='utf-8',
        )

    # Public Method: Record the requested engine name before returning its fake.
    def get_engine(self, engine_name):
        self.engine_calls.append(engine_name)
        return self.engine

# Resolve cache and every requested catalog type without reading global configuration.
#==================#
# Class Definition #
#==================#
class FakeSchemaResolver:

    # Public Method: Initialize a log that proves generic validation resolved its type.
    def __init__(self) -> None:
        self.object_types = []

    # Public Method: Return the core MySQL engine and isolated graph-cache schema.
    def for_graph_cache(self):
        return ('coresrv', 'graph_cache')

    # Public Method: Resolve any supplied object type to the registry node schema.
    def for_object_type(self, object_type):
        self.object_types.append(object_type)
        return ('coresrv', 'graph_registry')

# Carry only explicit scored-edge mappings so tests can distinguish configured routing
# from the implicit Education fallback used for ordinary unmapped type pairs.
#==================#
# Class Definition #
#==================#
class FakeScoresConfig:

    # Public Method: Initialize known Course and Research matrix-domain mappings.
    def __init__(self) -> None:
        self.settings = {
            'scored_edge_tuple_to_class_mapping': {
                ('Course', 'Course')     : 'education',
                ('Person', 'Publication'): 'research',
            },
        }

# Public Function: Build a repository whose optional scores configuration preserves
# backward-compatible construction and whose calls remain completely in memory.
def _repository(scores_config=None):
    db = FakeGraphDB()
    resolver = FakeSchemaResolver()
    repository = MySQLRustScoresMatrixRepository(
        db               = db,
        schema_resolver  = resolver,
        scores_config    = scores_config,
        write_batch_size = 1000,
    )
    return repository, db, resolver

# Public Function: Build one valid typed pair while allowing orientation-specific tests
# to change endpoint IDs, types, norms, and weight sums without duplicating score data.
def _pair(
    from_id='CS-422',
    to_id='CS-423',
    from_type='Course',
    to_type='Course',
    from_weight_sum=8.0,
    to_weight_sum=10.0,
):
    return CoursePairScore(
        from_object_type  = from_type,
        from_object_id    = from_id,
        to_object_type    = to_type,
        to_object_id      = to_id,
        raw_score         = 2.0,
        n_shared_concepts = 4,
        from_norm         = 2.0,
        to_norm           = 5.0,
        from_weight_sum   = from_weight_sum,
        to_weight_sum     = to_weight_sum,
        score             = 0.2,
    )

# Public Function: Build a typed family directly; canonicalization remains repository
# behavior so tests may deliberately supply a reverse-order pair.
def _types(from_type, to_type):
    return EdgeTypePair(from_object_type=from_type, to_object_type=to_type)

# Public Function: Build one small complete run with canonical manifest and SQLite
# metadata. All writes stay inside pytest's temporary directory and require no native
# extension or external service; object and association counts match the ready metadata.
def _ready_corpus(tmp_path, name='run-owned'):
    run = tmp_path / name
    run.mkdir()
    payload = b'{"object_type":"Course","object_id":"A","concept_id":"x","score":1}\n'
    (run / 'associations.jsonl').write_bytes(payload)
    digest = sha256(payload).hexdigest()
    manifest = {
        'schema_version'    : 1,
        'state'             : 'complete',
        'snapshot_id'       : name,
        'association_count' : 1,
        'object_types'      : ['Course'],
        'requested_objects' : [],
        'min_concept_score' : 0.1,
        'file'              : 'associations.jsonl',
        'content_sha256'    : digest,
    }
    (run / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
    connection = sqlite3.connect(run / 'scores.sqlite3')
    try:
        connection.executescript('''
            CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE objects(object_idx INTEGER PRIMARY KEY);
            CREATE TABLE concept_weights(object_idx INTEGER PRIMARY KEY);
            INSERT INTO objects VALUES (1);
            INSERT INTO concept_weights VALUES (1);
        ''')
        connection.executemany(
            'INSERT INTO metadata VALUES (?, ?)',
            [
                ('schema_version', '1'),
                ('state', 'ready'),
                ('snapshot_id', name),
                ('object_types', '["Course"]'),
                ('requested_objects', '[]'),
                ('content_sha256', digest),
                ('association_count', '1'),
                ('object_count', '1'),
            ],
        )
        connection.commit()
    finally:
        connection.close()
    return DiskScoreCorpus(
        file_path         = str(run / 'associations.jsonl'),
        index_path        = str(run / 'scores.sqlite3'),
        manifest_path     = str(run / 'manifest.json'),
        snapshot_id       = name,
        content_sha256    = digest,
        association_count = 1,
        object_types      = ('Course',),
        min_concept_score = 0.1,
    )

# Public Function: Verify Course extraction filters active rows through named binds and
# retains complete typed candidates without legacy to_process restrictions.
def test_load_course_scores_uses_complete_active_course_vectors() -> None:
    repository, db, _resolver = _repository()

    # Mapping yields the type, identifiers, and score represented by the fake row.
    rows = repository.load_course_scores(0.15, actions=('print',))

    # The generated query preserves Course candidates via parameters and excludes only
    # tombstoned or sub-threshold associations, not unprocessed nearest neighbours.
    call = db.read_calls[0]
    assert 'SELECT object_type, object_id, concept_id, score' in call['query']
    assert 'object_type IN (:object_type_0)' in call['query']
    assert 'deleted = 0' in call['query']
    assert 'score >= :min_concept_score' in call['query']
    assert 'to_process' not in call['query']
    assert 'ORDER BY' not in call['query']
    assert call['params']['object_type_0'] == 'Course'
    assert call['params']['min_concept_score'] == pytest.approx(0.15)
    assert rows[0].object_type == 'Course'
    assert rows[0].object_id == 'CS-422'
    assert rows[0].score == pytest.approx(0.8)

# Public Function: Verify one generic extraction query canonicalizes and de-duplicates
# endpoint types while mapping actual database types into every domain association.
def test_load_object_scores_binds_canonical_unique_types() -> None:
    repository, db, _resolver = _repository()
    db.query_results = [
        ('Person', 'P-1', 'x', 0.8),
        ('Publication', 'D-1', 'y', 0.6),
    ]

    # Reverse input still reads canonical Person,Publication populations together.
    rows = repository.load_object_scores(_types('Publication', 'Person'), 0.25, actions=('eval',))

    # Both types share one read and one threshold bind, while output order follows SQL.
    call = db.read_calls[0]
    assert len(db.read_calls) == 1
    assert ':object_type_0, :object_type_1' in call['query']
    assert call['params']['object_type_0'] == 'Person'
    assert call['params']['object_type_1'] == 'Publication'
    assert call['params']['min_concept_score'] == pytest.approx(0.25)
    assert [(row.object_type, row.object_id) for row in rows] == [('Person', 'P-1'), ('Publication', 'D-1')]

# Public Function: Verify disk extraction uses GraphDB's JSONL streaming port with
# the same active predicates and never materializes full rows through execute_query.
def test_export_object_scores_streams_complete_snapshot_and_manifest(tmp_path) -> None:
    repository, db, _resolver = _repository()
    unrelated = tmp_path / 'keep'
    unrelated.mkdir()
    marker = unrelated / 'marker.txt'
    marker.write_text('untouched', encoding='utf-8')

    # Export two fresh fixture snapshots to prove unique, non-destructive run folders.
    first = repository.export_object_scores(
        _types('Course', 'Course'), 0.25,
        actions                   = ('eval',),
        cache_root                = tmp_path,
        fetch_size                = 4096,
        requested_sources_by_type = {'Course': ('empty-source',)},
    )
    second = repository.export_object_scores(
        _types('Course', 'Course'), 0.25, tmp_path, actions=('eval',), fetch_size=4096,
    )

    # Every stream call carries explicit routing, binds, fetch bound, and output file.
    assert db.read_calls == []
    assert len(db.stream_calls) == 2
    call = db.stream_calls[0]
    assert call['engine_name'] == 'coresrv'
    assert call['schema_name'] == 'graph_cache'
    assert call['params'] == {'object_type_0': 'Course', 'min_concept_score': 0.25}
    assert call['fetch_size'] == 4096
    assert 'deleted = 0' in call['query']
    assert 'score >= :min_concept_score' in call['query']
    assert 'ORDER BY' not in call['query']
    assert first.association_count == 2
    assert first.file_path != second.file_path
    assert first.snapshot_id != second.snapshot_id
    assert not Path(first.index_path).exists()
    assert marker.read_text(encoding='utf-8') == 'untouched'

    # The complete manifest binds the exported byte digest and extraction expression.
    manifest = json.loads(Path(first.manifest_path).read_text(encoding='utf-8'))
    assert manifest['state'] == 'complete'
    assert manifest['association_count'] == 2
    assert manifest['object_types'] == ['Course']
    assert manifest['requested_objects'] == [['Course', 'empty-source']]
    assert manifest['min_concept_score'] == 0.25
    assert manifest['content_sha256'] == first.content_sha256

# Public Function: Verify a failed stream never produces a descriptor or mutates an
# unrelated cache directory, leaving no ready index that orchestration could score.
def test_export_failure_does_not_create_ready_corpus(tmp_path) -> None:
    repository, db, _resolver = _repository()
    db.stream_error = RuntimeError('fixture stream interrupted')
    unrelated = tmp_path / 'unrelated.sqlite3'
    unrelated.write_text('preserve', encoding='utf-8')

    # The fake fails before emitting any rows, while the own incomplete run may remain.
    with pytest.raises(RuntimeError, match='stream interrupted'):
        repository.export_object_scores(_types('Course', 'Course'), 0.25, tmp_path)

    # Only streaming is attempted; every unrelated file survives and no ready corpus exists.
    assert db.read_calls == []
    assert unrelated.read_text(encoding='utf-8') == 'preserve'
    assert list(tmp_path.glob('run-*/associations.jsonl')) == []
    assert list(tmp_path.glob('run-*/scores.sqlite3')) == []
    assert list(tmp_path.glob('run-*/manifest.json')) == []

# Public Function: Verify explicit opt-in disposal removes only the verified run child
# and preserves unrelated streams, runs, and directories under the same cache root.
def test_dispose_object_scores_corpus_deletes_only_verified_run(tmp_path) -> None:
    repository, _db, _resolver = _repository()
    corpus = _ready_corpus(tmp_path)
    retained_run = tmp_path / 'run-retained'
    retained_run.mkdir()
    retained_marker = retained_run / 'marker.txt'
    retained_marker.write_text('preserve', encoding='utf-8')
    underscore_stream = tmp_path / '_ordinary_stream'
    underscore_stream.write_text('preserve stream', encoding='utf-8')
    unrelated_snapshot = tmp_path / 'snapshot-retained'
    unrelated_snapshot.mkdir()

    # Policy-specific ready indexes use the same digest/alpha/IDF naming contract as
    # production and are validated before their enclosing run becomes disposable.
    policy_index = tmp_path / 'run-owned' / (
        f'scores-{corpus.content_sha256[:16]}-3ff0000000000000-0.sqlite3'
    )
    Path(corpus.index_path).rename(policy_index)
    assert policy_index.is_file()
    repository.dispose_object_scores_corpus(corpus)

    # Only the descriptor's exact run can disappear; no general cache cleanup occurs.
    assert not (tmp_path / 'run-owned').exists()
    assert retained_marker.read_text(encoding='utf-8') == 'preserve'
    assert underscore_stream.read_text(encoding='utf-8') == 'preserve stream'
    assert unrelated_snapshot.is_dir()

# Public Function: Verify disposal refuses malformed ownership or incomplete artifacts
# without widening deletion to a cache parent, foreign run, or symlink target.
@pytest.mark.parametrize('fault', ['missing-manifest', 'missing-index', 'wrong-snapshot', 'mismatched-parent', 'symlink'])
def test_dispose_object_scores_corpus_refuses_unsafe_artifacts(fault, tmp_path) -> None:
    repository, _db, _resolver = _repository()
    corpus = _ready_corpus(tmp_path)
    run = tmp_path / 'run-owned'
    if fault == 'missing-manifest':
        (run / 'manifest.json').unlink()
    elif fault == 'missing-index':
        (run / 'scores.sqlite3').unlink()
    elif fault == 'wrong-snapshot':
        connection = sqlite3.connect(run / 'scores.sqlite3')
        try:
            connection.execute("UPDATE metadata SET value = 'foreign' WHERE key = 'snapshot_id'")
            connection.commit()
        finally:
            connection.close()
    elif fault == 'mismatched-parent':
        foreign_file = tmp_path / 'foreign-associations.jsonl'
        foreign_file.write_bytes(b'{}\n')
        corpus = corpus.model_copy(update={'file_path': str(foreign_file)})
    else:
        actual = tmp_path / 'actual-run-target'
        run.rename(actual)
        run.symlink_to(actual, target_is_directory=True)

    # Every failure leaves the named artifact or its real symlink target inspectable.
    with pytest.raises(ValueError):
        repository.dispose_object_scores_corpus(corpus)
    if fault == 'symlink':
        assert (tmp_path / 'actual-run-target' / 'manifest.json').is_file()
    else:
        assert run.is_dir()
    assert (tmp_path / 'run-owned').exists()

# Public Function: Verify explicit Course source validation accepts active registry
# nodes through generic delegation even when they have no qualifying associations.
def test_validate_course_sources_uses_active_registry_catalog() -> None:
    repository, db, resolver = _repository()
    db.query_results = [('CS-422',), ('MICRO-110',)]

    # These catalog rows prove source validity; type and IDs remain named SQL binds.
    repository.validate_course_sources(('CS-422', 'MICRO-110'), actions=('print',))
    call = db.read_calls[-1]
    assert 'Nodes_N_Object' in call['query']
    assert 'record_deleted = 0' in call['query']
    assert call['params']['source_object_type'] == 'Course'
    assert call['params']['source_0'] == 'CS-422'
    assert call['params']['source_1'] == 'MICRO-110'
    assert resolver.object_types == ['Course']

    # A missing catalog result is rejected before any scoring or publication.
    db.query_results = [('CS-422',)]
    with pytest.raises(ValueError, match='MICRO-110'):
        repository.validate_course_sources(('CS-422', 'MICRO-110'), actions=('eval',))

# Public Function: Verify validation resolves the supplied non-Course source type and
# returns without a query for an empty explicit source selection.
def test_validate_object_sources_uses_requested_type_and_empty_guard() -> None:
    repository, db, resolver = _repository()
    db.query_results = [('P-1',)]

    # A real Person lookup uses the same active catalog behavior as Course validation.
    repository.validate_object_sources('Person', ('P-1',), actions=('eval',))
    assert resolver.object_types == ['Person']
    assert db.read_calls[0]['params']['source_object_type'] == 'Person'

    # Empty explicit input is valid and does not add another resolver or database call.
    repository.validate_object_sources('Publication', (), actions=('eval',))
    assert resolver.object_types == ['Person']
    assert len(db.read_calls) == 1

# Public Function: Verify native Category pending sources validate against the actual
# ontology node catalog and still reject IDs absent among non-deleted category rows.
def test_validate_category_sources_uses_ontology_catalog() -> None:
    repository, db, resolver = _repository()
    db.query_results = [('CAT-1',)]

    # The active Category catalog result passes validation through the ontology branch.
    repository.validate_object_sources('Category', ('CAT-1',), actions=('eval',))

    # The resolved ontology schema is combined with its Category-specific table.
    call = db.read_calls[0]
    assert resolver.object_types == ['Category']
    assert 'graph_registry.Nodes_N_Category' in call['query']
    assert 'Nodes_N_Object' not in call['query']
    assert 'record_deleted = 0' in call['query']

    # A subsequently absent active row is reported before native scoring can begin.
    with pytest.raises(ValueError, match='CAT-deleted'):
        repository.validate_object_sources('Category', ('CAT-1', 'CAT-deleted'), actions=('eval',))

# Public Function: Verify both Course orientations collapse to one canonical pair and
# each matrix receives a typed tombstone update followed by its own batch upsert.
def test_publish_deduplicates_orientations_and_updates_both_rust_tables() -> None:
    repository, db, _resolver = _repository()
    reverse = _pair('CS-423', 'CS-422')

    # Opposite top-N orientations carry equal score evidence and must not create
    # duplicate undirected cache rows under their typed four-column key.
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

    # Actual endpoint types are bound with every projection; GBC retains raw support
    # and AS additionally receives normalized cosine plus its raw_score numerator.
    first_row = calls[2][1][0]
    assert first_row['from_object_type'] == 'Course'
    assert first_row['to_object_type'] == 'Course'
    assert first_row['from_object_id'] == 'CS-422'
    assert first_row['raw_score'] == pytest.approx(2.0)
    assert ':from_object_type, :from_object_id, :to_object_type, :to_object_id' in calls[2][0]
    assert "VALUES ('Course'" not in calls[2][0]
    assert calls[3][1][0]['score'] == pytest.approx(0.2)
    assert calls[3][1][0]['raw_score'] == pytest.approx(2.0)
    assert calls[3][1][0]['n_concepts_in_common'] == 4

# Public Function: Verify same-type canonicalization swaps all endpoint-dependent
# normalization evidence, while cross-type IDs retain their canonical orientation.
def test_canonical_pairs_swap_same_type_evidence_without_reordering_cross_types() -> None:
    same_type = _pair('CS-423', 'CS-422')
    canonical_same = MySQLRustScoresMatrixRepository._canonical_pairs([same_type])[0]

    # Reversing lexical IDs moves both norms and both optional weight sums with them.
    assert canonical_same.from_object_id == 'CS-422'
    assert canonical_same.to_object_id == 'CS-423'
    assert canonical_same.from_norm == pytest.approx(5.0)
    assert canonical_same.to_norm == pytest.approx(2.0)
    assert canonical_same.from_weight_sum == pytest.approx(10.0)
    assert canonical_same.to_weight_sum == pytest.approx(8.0)

    # Canonical cross-type direction is semantic even when raw ID order points away.
    cross_type = _pair('Z-course', 'A-person', from_type='Course', to_type='Person')
    canonical_cross = MySQLRustScoresMatrixRepository._canonical_pairs([cross_type])[0]
    assert canonical_cross.from_object_id == 'Z-course'
    assert canonical_cross.to_object_id == 'A-person'
    assert canonical_cross.from_norm == pytest.approx(2.0)
    assert canonical_cross.to_weight_sum == pytest.approx(10.0)

    # A reverse Person-to-Course native row collapses to the same typed combination,
    # moving types, IDs, norms, and weight sums together without a second duplicate.
    reverse_cross = _pair('A-person', 'Z-course', from_type='Person', to_type='Course')
    canonicalized = MySQLRustScoresMatrixRepository._canonical_pairs([reverse_cross, canonical_cross])
    assert len(canonicalized) == 1
    reversed_result = canonicalized[0]
    assert reversed_result.from_object_type == 'Course'
    assert reversed_result.to_object_type == 'Person'
    assert (reversed_result.from_object_id, reversed_result.to_object_id) == ('Z-course', 'A-person')
    assert (reversed_result.from_norm, reversed_result.to_norm) == (5.0, 2.0)
    assert (reversed_result.from_weight_sum, reversed_result.to_weight_sum) == (10.0, 8.0)

# Public Function: Verify configured Person,Publication persistence selects Research
# tables and focused cross-type tombstones affect only the canonical from endpoint.
def test_research_pair_routing_and_focused_tombstone_scope() -> None:
    repository, db, _resolver = _repository(FakeScoresConfig())
    pair = _pair('P-1', 'D-1', from_type='Person', to_type='Publication')

    # An empty focused refresh first proves destination resolution does not depend on
    # fresh rows and emits only one scoped invalidation per Research table.
    persisted = repository.publish_object_pairs(
        [], _types('Publication', 'Person'), ('P-1',), actions=('commit',),
    )
    calls = db.engine.connection.calls
    assert persisted == 0
    assert len(calls) == 2
    assert RESEARCH_GBC_RUST_TABLE in calls[0][0]
    assert RESEARCH_AS_RUST_TABLE in calls[1][0]
    for statement, parameters in calls:
        assert 'from_object_id IN' in statement
        assert 'to_object_id IN' not in statement
        assert parameters['from_object_type'] == 'Person'
        assert parameters['to_object_type'] == 'Publication'
        assert parameters['from_source_ids'] == ('P-1',)

    # A clean repository then demonstrates actual Person and Publication INSERT binds.
    repository, db, _resolver = _repository(FakeScoresConfig())
    persisted = repository.publish_object_pairs(
        [pair], _types('Person', 'Publication'), ('P-1',), actions=('commit',),
    )
    calls = db.engine.connection.calls
    assert persisted == 1
    assert RESEARCH_GBC_RUST_TABLE in calls[2][0]
    assert RESEARCH_AS_RUST_TABLE in calls[3][0]
    for insert_call in calls[2:]:
        assert insert_call[1][0]['from_object_type'] == 'Person'
        assert insert_call[1][0]['to_object_type'] == 'Publication'

# Public Function: Verify ordinary pairs absent from scored-edge mappings, including
# mixed-config Course,Person, implicitly select the isolated Education destinations.
def test_unmapped_ordinary_pair_defaults_to_education() -> None:
    repository, db, _resolver = _repository(FakeScoresConfig())
    pair = _pair('CS-422', 'P-1', from_type='Course', to_type='Person')

    # Course,Person has no scored-edge mapping in the fake and therefore uses fallback.
    persisted = repository.publish_object_pairs(
        [pair], _types('Person', 'Course'), None, actions=('commit',),
    )

    # Both writes use Education and preserve canonical Course-from-Person-to types.
    calls = db.engine.connection.calls
    assert persisted == 1
    assert EDUCATION_GBC_RUST_TABLE in calls[0][0]
    assert EDUCATION_AS_RUST_TABLE in calls[1][0]
    assert calls[0][1]['from_object_type'] == 'Course'
    assert calls[0][1]['to_object_type'] == 'Person'
    assert calls[2][1][0]['from_object_type'] == 'Course'
    assert calls[2][1][0]['to_object_type'] == 'Person'

# Public Function: Verify native ontology persistence is limited to Category,Category;
# other ontology relations are rejected before acquiring a transactional engine.
def test_ontology_routing_policy_allows_only_category_category() -> None:
    repository, db, _resolver = _repository()
    category_pair = _pair('C-1', 'C-2', from_type='Category', to_type='Category')

    # The one supported native ontology family routes both matrix kinds to Ontology.
    repository.publish_object_pairs(
        [category_pair], _types('Category', 'Category'), None, actions=('commit',),
    )
    calls = db.engine.connection.calls
    assert ONTOLOGY_GBC_RUST_TABLE in calls[0][0]
    assert ONTOLOGY_AS_RUST_TABLE in calls[1][0]

    # Concept relations require legacy copy flows and cannot open a native transaction.
    repository, db, _resolver = _repository()
    with pytest.raises(ValueError, match='Unsupported native ontology scores pair'):
        repository.publish_object_pairs(
            [], _types('Course', 'Concept'), None, actions=('commit',),
        )
    assert db.engine_calls == []

# Public Function: Verify an empty Course fresh result still invalidates both affected
# table snapshots, preventing old scores from surviving below the new threshold.
def test_empty_refresh_tombstones_affected_pairs_without_inserts() -> None:
    repository, db, _resolver = _repository()

    # No valid pairs does not mean no lifecycle work: old pairs for the requested
    # source must be marked deleted in both matrices.
    persisted = repository.publish_course_pairs([], ('CS-422',), actions=('commit',))

    # Exactly one invalidation statement per table matches either same-type endpoint.
    calls = db.engine.connection.calls
    assert persisted == 0
    assert len(calls) == 2
    assert all('SET deleted = 1' in call[0] for call in calls)
    assert all('from_object_id IN' in call[0] for call in calls)
    assert all('to_object_id IN' in call[0] for call in calls)
    assert calls[0][1]['from_source_ids'] == ('CS-422',)

# Public Function: Verify full refreshes avoid expanding source binds and generic eval
# publication does not even request a write engine or emit a tombstone statement.
def test_full_scope_and_eval_write_guards() -> None:
    repository, db, _resolver = _repository()

    # A full transaction invalidates every persisted Course pair in each matrix.
    repository.publish_course_pairs([_pair()], None, actions=('commit',))
    full_update = db.engine.connection.calls[0][0]
    assert 'from_source_ids' not in full_update

    # Recreate clean configured state to prove generic eval has no write side effects.
    repository, db, _resolver = _repository(FakeScoresConfig())
    pair = _pair('P-1', 'D-1', from_type='Person', to_type='Publication')
    persisted = repository.publish_object_pairs(
        [pair], _types('Person', 'Publication'), None, actions=('eval',),
    )
    assert persisted == 0
    assert db.engine_calls == []
    assert db.engine.connection.calls == []

# Public Function: Verify later streamed batches retain default-invalidating wrappers
# but skip both tombstone statements when invalidate is explicitly false.
def test_noninvalidating_publication_only_upserts_its_fresh_batch() -> None:
    repository, db, _resolver = _repository()

    # A standalone Course wrapper still performs its default two invalidations first.
    repository.publish_course_pairs([_pair()], None, actions=('commit',))
    assert sum(call[0].lstrip().startswith('UPDATE') for call in db.engine.connection.calls) == 2
    db.engine.connection.calls.clear()

    # The next independent transaction writes one GBC and one AS batch, with no UPDATE.
    persisted = repository.publish_object_pairs(
        [_pair('CS-422', 'CS-424')], _types('Course', 'Course'), None,
        actions=('commit',), invalidate=False,
    )
    calls = db.engine.connection.calls
    assert persisted == 1
    assert len(calls) == 2
    assert all('INSERT' in call[0] for call in calls)
    assert all(not call[0].lstrip().startswith('UPDATE') for call in calls)

    # Later empty chunks avoid pointless transactions now that invalidation is complete.
    repository.publish_object_pairs(
        [], _types('Course', 'Course'), None, actions=('commit',), invalidate=False,
    )
    assert db.engine.connection.calls == calls

# Public Function: Verify cross-type pending invalidation addresses both typed endpoint
# populations in the same transaction, then opposite-direction upserts do not repeat it.
def test_pending_cross_type_publication_invalidates_union_once() -> None:
    repository, db, _resolver = _repository(FakeScoresConfig())
    pending = {'Person': ('P-1',), 'Publication': ('D-1', 'D-2')}
    repository.publish_object_pairs(
        [], _types('Publication', 'Person'), (),
        actions=('commit',), pending_sources_by_type=pending,
    )

    # One UPDATE per matrix contains both sides of the OR and only nonempty typed binds.
    calls = db.engine.connection.calls
    assert len(calls) == 2
    for statement, parameters in calls:
        assert 'from_object_id IN' in statement
        assert 'OR to_object_id IN' in statement
        assert 'from_source_ids' in statement and 'to_source_ids' in statement
        assert parameters['from_object_type'] == 'Person'
        assert parameters['to_object_type'] == 'Publication'
        assert parameters['from_source_ids'] == ('P-1',)
        assert parameters['to_source_ids'] == ('D-1', 'D-2')
    db.engine.connection.calls.clear()

    # Fresh reverse/native canonical rows upsert without tombstoning the opposite scope.
    pair = _pair('P-1', 'D-1', from_type='Person', to_type='Publication')
    persisted = repository.publish_object_pairs(
        [pair], _types('Person', 'Publication'), ('D-1',),
        actions=('commit',), invalidate=False, pending_sources_by_type=pending,
    )
    calls = db.engine.connection.calls
    assert persisted == 1
    assert len(calls) == 2
    assert all(call[0].lstrip().startswith('INSERT') for call in calls)

# Public Function: Verify same-type pending IDs deduplicate the union and affect either
# undirected endpoint, matching the existing focused lifecycle with typed input.
def test_pending_same_type_scope_matches_either_endpoint() -> None:
    repository, db, _resolver = _repository()
    pending = {'Course': ('CS-423', 'CS-422', 'CS-423')}
    repository.publish_object_pairs(
        [], _types('Course', 'Course'), (),
        actions=('commit',), pending_sources_by_type=pending,
    )

    # Both matrix invalidations receive the same sorted unique endpoint union.
    calls = db.engine.connection.calls
    assert len(calls) == 2
    for statement, parameters in calls:
        assert 'from_object_id IN' in statement
        assert 'to_object_id IN' in statement
        assert 'from_source_ids' in statement and 'to_source_ids' in statement
        assert parameters['from_source_ids'] == ('CS-422', 'CS-423')
        assert parameters['to_source_ids'] == ('CS-422', 'CS-423')

# Public Function: Verify an explicitly empty pending map neither falls back to full
# invalidation nor publishes accidental rows or even requests a transactional engine.
def test_empty_pending_map_skips_publication_and_invalidation() -> None:
    repository, db, _resolver = _repository()
    persisted = repository.publish_object_pairs(
        [_pair()], _types('Course', 'Course'), None,
        actions=('commit',), pending_sources_by_type={'Course': (), 'Person': ('P-1',)},
    )
    assert persisted == 0
    assert db.engine_calls == []
    assert db.engine.connection.calls == []

# Public Function: Verify static initialization contains all isolated raw and adjusted
# domain matrices, with typed unique keys, comparison evidence, and no legacy mutation.
def test_rust_schema_contains_raw_and_normalized_comparison_tables() -> None:
    schema = Path(__file__).resolve().parents[5].joinpath(
        'database/init/schemas/schema_graph_cache_test.sql'
    ).read_text()

    # All six names end in _RUST, retain typed endpoint indexes and comparison evidence,
    # and expose the raw numerator wherever the normalized AS score is persisted.
    table_names = (
        EDUCATION_GBC_RUST_TABLE,
        EDUCATION_AS_RUST_TABLE,
        RESEARCH_GBC_RUST_TABLE,
        RESEARCH_AS_RUST_TABLE,
        ONTOLOGY_GBC_RUST_TABLE,
        ONTOLOGY_AS_RUST_TABLE,
    )
    for table_name in table_names:
        assert table_name.endswith('_RUST')
        table_start = schema.index(f'CREATE TABLE IF NOT EXISTS {table_name}')
        table_end = schema.index(';', table_start)
        definition = schema[table_start:table_end]
        assert 'UNIQUE KEY unique_key (from_object_type,from_object_id,to_object_type,to_object_id)' in definition
        assert 'n_concepts_in_common int(10) unsigned NOT NULL' in definition
        assert 'score double NOT NULL' in definition
        assert 'KEY type_key (from_object_type,to_object_type)' in definition
        assert 'KEY from_object_id (from_object_id)' in definition
        assert 'KEY to_object_id (to_object_id)' in definition
        if table_name.endswith('_AS_RUST'):
            assert 'raw_score double NOT NULL' in definition
    assert 'ScoresMatrix_AVG_RUST' not in schema
