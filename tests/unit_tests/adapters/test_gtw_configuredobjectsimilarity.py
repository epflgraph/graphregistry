# graphregistry/tests/unit_tests/adapters/test_gtw_configuredobjectsimilarity.py
# Exercise immutable backend routing and real native SQLite/in-memory parity with
# generated JSONL and SQLite fixtures only. No database service or persistent corpus
# is used; native tests skip only when the optional extension has not been built.
from __future__ import annotations
from hashlib import sha256
from math import log
from pathlib import Path
from unittest.mock import MagicMock
import json
import re
import sqlite3
import pytest
from graphregistry.adapters.gateways.gtw_configuredobjectsimilarity import (
    ConfiguredObjectSimilarityGateway,
    RustDiskObjectSimilarityGateway,
)
from graphregistry.adapters.gateways.gtw_rustobjectsimilarity import RustCourseSimilarityGateway
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, DiskScoreCorpus, PoweredCosineParams

# Public Function: Write one independently identified JSONL/manifest fixture and its
# immutable typed descriptor. Hashing the exact bytes mirrors the production exporter.
def _corpus(tmp_path, records, *, name='snapshot', object_types=('Course',), claim_count=None, requested_objects=()):
    run = tmp_path / name
    run.mkdir()
    payload = ''.join(json.dumps(record, separators=(',', ':')) + '\n' for record in records).encode()
    jsonl_path = run / 'associations.jsonl'
    manifest_path = run / 'manifest.json'
    jsonl_path.write_bytes(payload)
    association_count = len(records) if claim_count is None else claim_count
    digest = sha256(payload).hexdigest()
    manifest = {
        'schema_version'    : 1,
        'state'             : 'complete',
        'snapshot_id'       : name,
        'association_count' : association_count,
        'object_types'      : list(object_types),
        'requested_objects' : [list(item) for item in requested_objects],
        'min_concept_score' : 0.1,
        'file'              : jsonl_path.name,
        'content_sha256'    : digest,
    }
    manifest_path.write_text(json.dumps(manifest), encoding='utf-8')
    return DiskScoreCorpus(
        file_path         = str(jsonl_path),
        index_path        = str(run / 'scores.sqlite3'),
        manifest_path     = str(manifest_path),
        snapshot_id       = name,
        content_sha256    = digest,
        association_count = association_count,
        object_types      = tuple(object_types),
        requested_objects = tuple(requested_objects),
        min_concept_score = 0.1,
    )

# Public Function: Convert JSON fixture rows to typed in-memory associations. Numeric
# JSON identifiers intentionally become the same strings used by the native reader.
def _associations(records):
    return [CourseConceptScore(**record) for record in records]

# Public Function: Compare typed identities and all numerical score evidence with a
# tight tolerance suitable for SQLite's potentially different floating summation order.
def _assert_pairs_close(actual, expected) -> None:
    assert len(actual) == len(expected)
    for left, right in zip(actual, expected):
        assert (
            left.from_object_type, left.from_object_id,
            left.to_object_type, left.to_object_id, left.n_shared_concepts,
        ) == (
            right.from_object_type, right.from_object_id,
            right.to_object_type, right.to_object_id, right.n_shared_concepts,
        )
        left_numbers = (
            left.raw_score, left.from_norm, left.to_norm,
            left.from_weight_sum, left.to_weight_sum, left.score,
        )
        right_numbers = (
            right.raw_score, right.from_norm, right.to_norm,
            right.from_weight_sum, right.to_weight_sum, right.score,
        )
        assert left_numbers == pytest.approx(right_numbers, rel=1e-11, abs=1e-12)

# Public Function: Verify configured routing enforces corpus type and propagates disk
# failures without silently invoking its in-memory alternative.
def test_configured_router_selects_by_immutable_backend_and_never_falls_back(tmp_path) -> None:
    memory = MagicMock()
    disk = MagicMock()
    memory.score_object_batches.return_value = iter([[MagicMock()]])
    disk.score_object_batches.side_effect = RuntimeError('broken disk index')
    descriptor = _corpus(tmp_path, [])
    params = PoweredCosineParams()

    # The memory route accepts only lists, even if a descriptor is otherwise valid.
    memory_router = ConfiguredObjectSimilarityGateway('in_memory', memory, disk)
    assert len(list(memory_router.score_object_batches([], params, None, 1))) == 1
    memory.score_object_batches.assert_called_once()
    with pytest.raises(TypeError, match='in_memory'):
        memory_router.score_object_batches(descriptor, params, None, 1)

    # The selected disk route consumes the descriptor and exposes its actual failure.
    disk_router = ConfiguredObjectSimilarityGateway('disk_backed', memory, disk)
    with pytest.raises(RuntimeError, match='broken disk index'):
        disk_router.score_object_batches(descriptor, params, None, 1)
    memory.score_courses.assert_not_called()
    with pytest.raises(TypeError, match='disk_backed'):
        disk_router.score_object_batches([], params, None, 1)

# Public Function: Run both native engines across all formulas, global IDF modes,
# directed top-N, support thresholds, batching, and explicit empty source vectors.
def test_native_disk_and_memory_pair_scores_are_equivalent(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'x', 'score': 2.0},
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'y', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'private', 'score': 0.5},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'x', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'y', 'score': 3.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'private-b', 'score': 0.25},
        {'object_type': 'Course', 'object_id': 'C', 'concept_id': 'x', 'score': 4.0},
        {'object_type': 'Course', 'object_id': 'zero', 'concept_id': 'x', 'score': 0.0},
    ]
    memory = RustCourseSimilarityGateway(module_loader=lambda: native)
    for metric in ('cosine', 'weighted_jaccard', 'tanimoto'):
        for use_idf in (False, True):
            corpus = _corpus(
                tmp_path, records, name=f'{metric}-{use_idf}', object_types=('Course',),
            )
            disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
            params = PoweredCosineParams(
                metric              = metric,
                use_idf             = use_idf,
                alpha               = 1.3,
                min_shared_concepts = 1,
                min_similarity      = 0.0,
                top_n               = 2,
            )
            expected = memory.score_courses(records and _associations(records), params, ('A',))
            actual_batches = list(disk.score_object_batches(corpus, params, ('A',), 1))
            _assert_pairs_close([pair for batch in actual_batches for pair in batch], expected)

            # The same frozen index supports canonical full scoring and full directed
            # top-N without another export or native preparation.
            full_params = params.model_copy(update={'top_n': None, 'min_shared_concepts': 2})
            expected_full = memory.score_courses(_associations(records), full_params, None)
            actual_full = [
                pair
                for batch in disk.score_object_batches(corpus, full_params, None, 2)
                for pair in batch
            ]
            _assert_pairs_close(actual_full, expected_full)

            # Valid zero-norm sources still produce one empty completed batch, while
            # domain policy rejects impossible nonpositive support before native work.
            assert list(disk.score_object_batches(corpus, params, ('missing-valid-empty',), 1)) == [[]]
            with pytest.raises(ValueError, match='min_shared_concepts'):
                PoweredCosineParams(min_shared_concepts=0)

# Public Function: Verify validated sources without associations contribute exactly one
# empty typed object to global IDF N while producing no similarity pairs themselves.
def test_native_disk_requested_empty_sources_preserve_idf_n(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'rare', 'score': 2.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'rare', 'score': 1.0},
    ]
    requested = (('Course', 'A'), ('Course', 'empty'))
    corpus = _corpus(tmp_path, records, name='empty-idf', requested_objects=requested)
    memory = RustCourseSimilarityGateway(module_loader=lambda: native)
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(
        alpha               = 1.0,
        use_idf             = True,
        min_shared_concepts = 1,
        min_similarity      = 0.0,
        top_n               = None,
    )
    expected = memory.score_courses(_associations(records), params, ('A', 'empty'))
    actual = disk.score_courses(corpus, params, ('A',))
    _assert_pairs_close(actual, expected)
    assert disk.score_courses(corpus, params, ('empty',)) == []
    index_path = next(iter(disk._prepared_indexes.values()))
    connection = sqlite3.connect(f'file:{index_path}?mode=ro', uri=True)
    try:
        assert connection.execute('SELECT COUNT(*) FROM objects').fetchone()[0] == 3
        assert connection.execute('SELECT COUNT(*) FROM concept_weights').fetchone()[0] == 2
    finally:
        connection.close()

    # The valid empty requested object remains part of the persisted N for a completely
    # fresh gateway, whose native builder validates and reuses the existing ready index.
    fresh = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    _assert_pairs_close(fresh.score_courses(corpus, params, ('A',)), actual)
    assert fresh.score_courses(corpus, params, ('empty',)) == []

# Public Function: Verify both backends derive IDF from the complete pending union,
# including an empty opposite-direction source, without changing manual source-list N.
def test_native_pending_union_idf_matches_disk_and_memory(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'rare', 'score': 2.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'other', 'score': 1.0},
        {'object_type': 'Person', 'object_id': 'P', 'concept_id': 'rare', 'score': 1.0},
    ]
    pending = {'Course': ('A', 'empty'), 'Person': ('P',)}
    requested = (('Course', 'A'), ('Course', 'empty'), ('Person', 'P'))
    corpus = _corpus(
        tmp_path, records, name='pending-union', object_types=('Course', 'Person'), requested_objects=requested,
    )
    memory = RustCourseSimilarityGateway(module_loader=lambda: native)
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(
        alpha=1.0, use_idf=True, min_shared_concepts=1, min_similarity=0.0, top_n=None,
    )

    # Only A is scored in this direction even though the union includes empty Course
    # and Person P. Native target filtering adds no opposite-direction score pairs.
    batches = list(memory.score_object_batches(
        _associations(records), params, ('A',), 1,
        source_object_type='Course', target_object_type='Person', pending_sources_by_type=pending,
    ))
    disk_batches = list(disk.score_object_batches(
        corpus, params, ('A',), 1,
        source_object_type='Course', target_object_type='Person', pending_sources_by_type=pending,
    ))
    _assert_pairs_close([pair for batch in batches for pair in batch], [
        pair for batch in disk_batches for pair in batch
    ])
    pair = batches[0][0]
    assert len(batches) == 1
    assert (pair.to_object_type, pair.to_object_id) == ('Person', 'P')
    assert pair.from_norm == pytest.approx(2.0 * log(5.0 / 3.0))

    # Omitting the pending map preserves the established manual N=3 behavior rather
    # than injecting the valid empty Course into IDF preparation implicitly.
    manual = memory.score_courses(
        _associations(records), params, ('A',), source_object_type='Course', target_object_type='Person',
    )
    assert manual[0].from_norm == pytest.approx(2.0 * log(4.0 / 3.0))

    # Disk persistence uses the same N=4 and df=2 that drove the in-memory evidence.
    index_path = next(iter(disk._prepared_indexes.values()))
    connection = sqlite3.connect(f'file:{index_path}?mode=ro', uri=True)
    try:
        assert connection.execute('SELECT COUNT(*) FROM objects').fetchone()[0] == 4
        concept = connection.execute(
            "SELECT document_frequency, idf FROM concepts WHERE concept_id = 'rare'"
        ).fetchone()
    finally:
        connection.close()
    assert concept[0] == 2
    assert concept[1] == pytest.approx(log(5.0 / 3.0))

# Public Function: Verify mixed types and identical raw IDs stay distinct through full
# SQL source selection, focused pending directions, canonical output, and target top-N.
def test_native_disk_cross_type_full_and_focused_match_memory(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Person', 'object_id': 'shared', 'concept_id': 'x', 'score': 2.0},
        {'object_type': 'Person', 'object_id': 'shared', 'concept_id': 'y', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'shared', 'concept_id': 'x', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'shared', 'concept_id': 'y', 'score': 3.0},
        {'object_type': 'Person', 'object_id': 'P', 'concept_id': 'common', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'C', 'concept_id': 'common', 'score': 0.5},
    ]
    corpus = _corpus(tmp_path, records, object_types=('Course', 'Person'))
    memory = RustCourseSimilarityGateway(module_loader=lambda: native)
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(
        use_idf=True, alpha=1.2, min_shared_concepts=1, min_similarity=0.0, top_n=2,
    )
    for source_ids in (None, ('shared',)):
        expected = memory.score_courses(
            _associations(records), params, source_ids,
            source_object_type='Person', target_object_type='Course',
        )
        actual = [
            pair
            for batch in disk.score_object_batches(
                corpus, params, source_ids, 1,
                source_object_type='Person', target_object_type='Course',
            )
            for pair in batch
        ]
        _assert_pairs_close(actual, expected)

# Public Function: Inspect generated SQLite state for exact tiny-corpus IDF and complete
# vector summaries, and verify incompatible weighting policies cannot be substituted.
def test_native_sqlite_manifest_idf_norms_and_policy_mismatch(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'x', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'y', 'score': 2.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'x', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'z', 'score': 3.0},
    ]
    corpus = _corpus(tmp_path, records)
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(
        use_idf             = True,
        alpha               = 1.0,
        min_shared_concepts = 1,
        min_similarity      = 0.0,
        top_n               = None,
    )
    assert list(disk.score_object_batches(corpus, params, None, 1))

    # Common x receives zero IDF while rare y uses ln((N+1)/(df+1)).
    index_path = next(iter(disk._prepared_indexes.values()))
    connection = sqlite3.connect(f'file:{index_path}?mode=ro', uri=True)
    try:
        concepts = {
            concept_id: (document_frequency, idf)
            for concept_id, document_frequency, idf in connection.execute(
                'SELECT concept_id, document_frequency, idf FROM concepts'
            )
        }
        objects = {
            object_key: (norm, weight_sum)
            for object_key, norm, weight_sum in connection.execute(
                'SELECT object_key, norm, weight_sum FROM objects'
            )
        }
        metadata = dict(connection.execute('SELECT key, value FROM metadata'))
    finally:
        connection.close()
    rare_idf = log(3.0 / 2.0)
    assert concepts['x'] == (2, 0.0)
    assert concepts['y'][0] == 1
    assert concepts['y'][1] == pytest.approx(rare_idf)
    assert objects['6:Course:A'] == pytest.approx((2.0 * rare_idf, 2.0 * rare_idf))
    assert objects['6:Course:B'] == pytest.approx((3.0 * rare_idf, 3.0 * rare_idf))
    assert metadata['state'] == 'ready'
    assert metadata['use_idf'] == '1'
    assert metadata['association_count'] == '4'

    # A ready index is not an unversioned cache: a different IDF choice is rejected.
    with pytest.raises(RuntimeError, match='metadata mismatch'):
        native.SqliteScoreBatchIterator(
            index_path, None,
            snapshot_id       = corpus.snapshot_id,
            object_types      = ['Course'],
            min_concept_score = 0.1,
            alpha             = 1.0,
            use_idf           = False,
        )

# Public Function: Reject negative, non-finite, and structured identifiers before
# any malformed JSONL fixture can become a ready SQLite index.
@pytest.mark.parametrize('record_fragment', [{'score': -0.1}, {'score': float('nan')}, {'object_id': ['not', 'scalar']}])
def test_native_preparation_rejects_invalid_fixture_values(tmp_path, record_fragment) -> None:
    native = pytest.importorskip('object_similarity_rust')
    record = {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'x', 'score': 1.0}
    record.update(record_fragment)
    corpus = _corpus(tmp_path, [record], name=f'invalid-{len(str(record_fragment))}')
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    with pytest.raises((ValueError, RuntimeError)):
        list(disk.score_object_batches(corpus, PoweredCosineParams(), None, 1))
    assert list(Path(corpus.index_path).parent.glob('scores-*.sqlite3')) == []

# Public Function: Verify duplicate keys and body tampering fail atomically before the
# advertised SQLite path exists, so neither partial nor stale input can become ready.
def test_native_preparation_rejects_duplicates_tampering_and_wrong_count(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    duplicate = {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'x', 'score': 1.0}
    variants = (
        ('duplicate', [duplicate, duplicate], None, False),
        ('wrong-count', [duplicate], 2, False),
        ('tampered', [duplicate], None, True),
    )
    for name, records, claimed, tamper in variants:
        corpus = _corpus(tmp_path, records, name=name, claim_count=claimed)
        if tamper:
            Path(corpus.file_path).write_text('{"object_type":"Course"}\n', encoding='utf-8')
        disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
        with pytest.raises((ValueError, RuntimeError)):
            list(disk.score_object_batches(corpus, PoweredCosineParams(), None, 1))
        assert list(Path(corpus.index_path).parent.glob('scores-*.sqlite3')) == []

# Public Function: Verify unreadable and incomplete files are capability errors, and
# explicit empty vectors retain clean batch semantics even when the database has no rows.
def test_native_unreadable_partial_and_empty_corpus_behaviors(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    broken = tmp_path / 'broken.sqlite3'
    broken.write_text('not a sqlite database', encoding='utf-8')
    with pytest.raises(RuntimeError):
        native.SqliteScoreBatchIterator(
            str(broken), None,
            snapshot_id       = 'broken',
            object_types      = ['Course'],
            min_concept_score = 0.1,
            alpha             = 1.0,
        )

    # A zero-row snapshot has no implicit sources, but one explicitly validated empty ID
    # still creates its zero-norm source batch after successful native preparation.
    corpus = _corpus(tmp_path, [], name='empty')
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    assert list(disk.score_object_batches(corpus, PoweredCosineParams(), None, 2)) == []
    assert list(disk.score_object_batches(corpus, PoweredCosineParams(), ('empty',), 2)) == [[]]

# Public Function: Verify numeric IDs and SQL-looking text stay data through every
# stage, including native ID decoding and the pending source path.
def test_native_numeric_ids_and_decent_sql_text_are_safe(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    dangerous = "42'); DROP TABLE objects;--"
    records = [
        {'object_type': 'Café', 'object_id': 42, 'concept_id': 7, 'score': 1.0},
        {'object_type': 'Café', 'object_id': dangerous, 'concept_id': 7, 'score': 1.0},
    ]
    corpus = _corpus(tmp_path, records, name='identifiers', object_types=('Café',))
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    memory_records = [dict(record, object_id=str(record['object_id']), concept_id=str(record['concept_id']))
                      for record in records]
    memory = RustCourseSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None)
    actual = disk.score_courses(
        corpus, params, None, source_object_type='Café', target_object_type='Café',
    )
    expected = memory.score_courses(
        _associations(memory_records), params, None, source_object_type='Café', target_object_type='Café',
    )
    _assert_pairs_close(actual, expected)
    assert actual[0].from_object_id == '42'
    assert actual[0].to_object_id == dangerous

# Public Function: Verify disk workers share one global nohup reporter across source
# batches, including zero-norm completion, without terminal redraw control sequences.
def test_native_disk_lines_report_global_progress(capfd, tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Course', 'object_id': f'object-{index}', 'concept_id': 'x', 'score': 0.0}
        for index in range(10)
    ]
    corpus = _corpus(tmp_path, records, name='disk-lines')
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None)

    # Empty batches are normal completed work; eleven lines represent 0% plus ten deciles.
    batches = list(disk.score_object_batches(corpus, params, None, 3, progress_mode='lines'))
    assert batches == [[], [], [], []]
    lines = [line for line in capfd.readouterr().err.splitlines() if 'Rust Course-to-Course:' in line]
    assert len(lines) == 11
    assert [int(line.split(': ')[1].split('%')[0]) for line in lines] == list(range(0, 101, 10))
    assert all(re.match(r'^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\] ', line) for line in lines)
    assert '(10/10 objects' in lines[-1]
    assert '\x1b' not in '\n'.join(lines)

# Public Function: Verify dense mixed populations return at most native top-N eligible
# targets per one-source batch on both backends, excluding misleading type prefixes.
def test_native_dense_cross_type_batches_are_bounded_before_python(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Person', 'object_id': f'P{index:02}', 'concept_id': 'x', 'score': 100.0}
        for index in range(13)
    ]
    records.extend([
        {'object_type': 'C', 'object_id': 'X', 'concept_id': 'x', 'score': 100.0},
        {'object_type': 'Course', 'object_id': 'C', 'concept_id': 'x', 'score': 0.0001},
        {'object_type': 'Course', 'object_id': 'D', 'concept_id': 'x', 'score': 0.0001},
        {'object_type': 'CourseExtra', 'object_id': 'X', 'concept_id': 'x', 'score': 100.0},
    ])
    corpus = _corpus(
        tmp_path,
        records,
        name         = 'dense-cross',
        object_types = ('C', 'Course', 'CourseExtra', 'Person'),
    )
    memory = RustCourseSimilarityGateway(module_loader=lambda: native)
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=2)

    # Full directed scoring produces thirteen one-source batches. Higher-scoring wrong
    # types cannot consume either requested Course slot or create excess Python rows.
    memory_batches = list(memory.score_object_batches(
        _associations(records), params, None, 1, source_object_type='Person', target_object_type='Course',
    ))
    disk_batches = list(disk.score_object_batches(
        corpus, params, None, 1, source_object_type='Person', target_object_type='Course',
    ))
    assert len(memory_batches) == len(disk_batches) == 13
    for memory_batch, disk_batch in zip(memory_batches, disk_batches):
        assert 0 < len(memory_batch) <= 2
        assert 0 < len(disk_batch) <= 2
        assert {pair.to_object_type for pair in memory_batch} == {'Course'}
        assert {pair.to_object_type for pair in disk_batch} == {'Course'}
        _assert_pairs_close(memory_batch, disk_batch)

# Public Function: Verify immutable corpus, alpha-bit, and IDF policy names isolate
# artifacts, support complete-file reuse, and never overwrite incompatible paths.
def test_policy_specific_disk_indexes_are_reused_safely(tmp_path) -> None:
    native = pytest.importorskip('object_similarity_rust')
    records = [
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'x', 'score': 2.0},
        {'object_type': 'Course', 'object_id': 'A', 'concept_id': 'y', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'x', 'score': 1.0},
        {'object_type': 'Course', 'object_id': 'B', 'concept_id': 'z', 'score': 3.0},
        {'object_type': 'Course', 'object_id': 'C', 'concept_id': 'y', 'score': 2.0},
    ]
    corpus = _corpus(tmp_path, records, name='policy-reuse')
    disk = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    base = PoweredCosineParams(
        alpha=1.0, use_idf=False, min_shared_concepts=1, min_similarity=0.0, top_n=None,
    )
    alpha = base.model_copy(update={'alpha': 1.2})
    idf = base.model_copy(update={'use_idf': True})

    # Each weighting policy owns its namespaced filename, while exact repeats return
    # the already prepared complete path with no additional map entry or rebuilding.
    paths = [disk._prepare(corpus, params) for params in (base, alpha, idf)]
    assert len(set(paths)) == 3
    assert all(Path(path).is_file() for path in paths)
    assert disk._prepare(corpus, base) == paths[0]
    assert len(disk._prepared_indexes) == 3
    assert len({Path(path).name for path in paths}) == 3

    # Alpha and IDF materially change the prepared vector evidence instead of silently
    # reusing scores.sqlite3 under an incompatible policy.
    outputs = [
        [pair for batch in disk.score_object_batches(corpus, params, ('A',), 1) for pair in batch]
        for params in (base, alpha, idf)
    ]
    assert outputs[0][0].from_norm != outputs[1][0].from_norm
    assert outputs[0][0].from_norm != outputs[2][0].from_norm

    # A fresh gateway reuses the same complete file and receives the same validated
    # scores, proving persistence is not merely an in-process prepared-set shortcut.
    fresh = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    _assert_pairs_close(fresh.score_courses(corpus, base, ('A',)), outputs[0])
    assert next(iter(fresh._prepared_indexes.values())) == paths[0]

    # Corrupting an existing policy path cannot trigger replacement: builder validation
    # fails on the same bytes and the caller still receives the original failure.
    incompatible = base.model_copy(update={'alpha': 9.0})
    broken_gateway = RustDiskObjectSimilarityGateway(module_loader=lambda: native)
    broken_path = broken_gateway._prepare(corpus, incompatible)
    Path(broken_path).write_bytes(b'incompatible existing index')
    with pytest.raises(RuntimeError):
        list(broken_gateway.score_object_batches(corpus, incompatible, ('A',), 1))
    assert Path(broken_path).read_bytes() == b'incompatible existing index'

# Public Function: Assert the disk implementation structurally avoids corpus-sized
# dense accumulators and in-memory preparation rather than relying on timing evidence.
def test_disk_engine_uses_bounded_row_accumulators_and_index_cursors() -> None:
    source = (Path(__file__).parents[3] / 'rust/object_similarity/src/sqlite.rs').read_text(encoding='utf-8')
    assert 'HashMap::<i64, Accumulator>' in source
    assert 'WHERE object_idx = ?1 ORDER BY concept_idx' in source
    assert 'object_id > ?2 OR (object_id = ?2 AND object_key > ?3)' in source
    assert 'ORDER BY object_id, object_key LIMIT ?4' in source
    assert 'OFFSET' not in source
    assert 'PreparedInput' not in source
    assert 'vec![0.0_f64; object_count]' not in source
