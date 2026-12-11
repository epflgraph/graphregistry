# graphregistry/tests/unit_tests/adapters/test_gtw_rustobjectsimilarity.py
"""Verify native-boundary mapping through the test-only reference module.

The tests require no compiled extension, while one optional parity test applies
identical payloads to both implementations whenever the real module is present.
"""
from __future__ import annotations
from math import sqrt
from unittest.mock import MagicMock, call, patch
import pytest
from graphregistry.adapters.gateways.gtw_rustobjectsimilarity import PythonReferenceNativeModule, RustCourseSimilarityGateway
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, PoweredCosineParams

# Public Function: Build unsorted associations to exercise deterministic grouping
# and provide two overlapping courses plus one isolated target.
def _associations() -> list[CourseConceptScore]:
    return [
        CourseConceptScore(object_id='CS-422', concept_id='y', score=2.0),
        CourseConceptScore(object_id='MICRO-110', concept_id='z', score=1.0),
        CourseConceptScore(object_id='CS-423', concept_id='x', score=3.0),
        CourseConceptScore(object_id='CS-422', concept_id='x', score=1.0),
        CourseConceptScore(object_id='CS-423', concept_id='y', score=4.0),
    ]

# Public Function: Verify grouping, powered-cosine normalization, and domain
# field mapping against an independently calculated two-course result.
def test_reference_gateway_calculates_and_maps_powered_cosine() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=2, min_similarity=0.0, top_n=None)

    # Full unbounded scoring emits one canonical pair and excludes MICRO-110,
    # whose concept vector has no overlap with either Computer Science course.
    rows = gateway.score_courses(_associations(), params, source_object_ids=None)

    # The raw numerator is 1*3 + 2*4 = 11; both norms include every concept.
    assert len(rows) == 1
    pair = rows[0]
    assert (pair.from_object_id, pair.to_object_id) == ('CS-422', 'CS-423')
    assert (pair.from_object_type, pair.to_object_type) == ('Course', 'Course')
    assert pair.raw_score == pytest.approx(11.0)
    assert pair.n_shared_concepts == 2
    assert pair.from_norm == pytest.approx(sqrt(5.0))
    assert pair.to_norm == pytest.approx(5.0)
    assert pair.score == pytest.approx(11.0 / (5.0 * sqrt(5.0)))

# Public Function: Verify focused nearest-neighbour selection keeps all candidate
# targets while excluding self-pairs and limiting only the selected source list.
def test_reference_gateway_focuses_sources_without_narrowing_targets() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=2, min_similarity=0.0, top_n=1)

    # Selecting only CS-422 suppresses the reverse CS-423 orientation but still
    # permits every loaded course to participate as a target.
    rows = gateway.score_courses(_associations(), params, source_object_ids=('CS-422',))

    # A one-row nearest-neighbour result names CS-423 and never CS-422 itself.
    assert len(rows) == 1
    assert rows[0].from_object_id == 'CS-422'
    assert rows[0].to_object_id == 'CS-423'

# Public Function: Verify identical raw IDs remain separate in different object
# populations and that results restore both actual endpoint types and raw IDs.
def test_cross_type_identical_raw_ids_do_not_collide() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    associations = [
        CourseConceptScore(object_type='Lecture', object_id='shared', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Course', object_id='shared', concept_id='x', score=1.0),
    ]
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None)

    # Full cross-type scoring must compare the Lecture and Course rather than
    # treating their shared raw ID as one native self-pair.
    rows = gateway.score_courses(
        associations,
        params,
        source_object_ids  = None,
        source_object_type = 'Lecture',
        target_object_type = 'Course',
    )

    # The sole pair retains the type distinction even though both raw IDs match.
    assert len(rows) == 1
    pair = rows[0]
    assert (pair.from_object_type, pair.from_object_id) == ('Lecture', 'shared')
    assert (pair.to_object_type, pair.to_object_id) == ('Course', 'shared')
    assert pair.score == pytest.approx(1.0)

# Public Function: Verify unrestricted cross-type scoring selects every loaded
# source-type object, only target-type candidates, and no canonical lexical skips.
def test_cross_type_full_mode_filters_types_without_excluding_candidates() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    associations = [
        CourseConceptScore(object_type='Person', object_id='P', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Person', object_id='Q', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Course', object_id='C', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Course', object_id='D', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Lecture', object_id='L', concept_id='x', score=1.0),
    ]
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None)

    # Person native IDs sort after Course IDs, so native full-mode canonical
    # filtering would incorrectly suppress every requested cross-type orientation.
    rows = gateway.score_courses(
        associations,
        params,
        source_object_ids  = None,
        source_object_type = 'Person',
        target_object_type = 'Course',
    )

    # Both Persons reach both Courses in their directed orientation, while the
    # overlapping Lecture is absent because it belongs to neither requested type.
    assert len(rows) == 4
    endpoints = {
        (row.from_object_type, row.from_object_id, row.to_object_type, row.to_object_id)
        for row in rows
    }
    assert endpoints == {
        ('Person', 'P', 'Course', 'C'),
        ('Person', 'P', 'Course', 'D'),
        ('Person', 'Q', 'Course', 'C'),
        ('Person', 'Q', 'Course', 'D'),
    }

# Public Function: Verify an explicit source ID is created only in the requested
# source type instead of borrowing a same-ID vector from the target population.
def test_explicit_cross_type_source_resolves_only_within_source_type() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    associations = [
        CourseConceptScore(object_type='Course', object_id='target-only', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Person', object_id='P', concept_id='x', score=1.0),
    ]
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None)

    # The requested Person has no vector even though a Course with the same raw ID
    # does, so focused scoring returns the established valid-empty-source result.
    rows = gateway.score_courses(
        associations,
        params,
        source_object_ids  = ('target-only',),
        source_object_type = 'Person',
        target_object_type = 'Course',
    )
    assert rows == []

# Public Function: Verify cross-type top-N limiting ranks only requested targets,
# preventing equally scored source-type neighbours from consuming target slots.
def test_cross_type_top_n_excludes_source_type_candidates_before_limiting() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    associations = [
        CourseConceptScore(object_type='Person', object_id='P', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Person', object_id='Q', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Lecture', object_id='L', concept_id='x', score=1.0),
    ]
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=1)

    # Person Q sorts before Lecture L in the native payload, but Q is not an
    # eligible candidate and therefore cannot consume P's sole target slot.
    rows = gateway.score_courses(
        associations,
        params,
        source_object_ids  = ('P',),
        source_object_type = 'Person',
        target_object_type = 'Lecture',
    )

    # The nearest requested target survives with both actual endpoint types intact.
    assert len(rows) == 1
    assert (rows[0].from_object_type, rows[0].from_object_id) == ('Person', 'P')
    assert (rows[0].to_object_type, rows[0].to_object_id) == ('Lecture', 'L')

# Public Function: Verify the alternative formulas produce their mathematically
# distinct scores on proportional vectors, including Jaccard's absolute-scale
# sensitivity and Tanimoto's squared-norm union denominator.
def test_reference_gateway_supports_alternative_complete_formulas() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    associations = [
        CourseConceptScore(object_id='A', concept_id='x', score=0.8),
        CourseConceptScore(object_id='A', concept_id='y', score=0.4),
        CourseConceptScore(object_id='B', concept_id='x', score=0.2),
        CourseConceptScore(object_id='B', concept_id='y', score=0.1),
    ]

    # Identical vector direction gives cosine 1, while Jaccard detects the
    # fourfold difference in absolute weights and Tanimoto measures dot-over-union.
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=2, min_similarity=0.0, top_n=None)
    cosine = gateway.score_courses(associations, params, source_object_ids=('A',))[0]
    jaccard = gateway.score_courses(
        associations, params.model_copy(update={'metric': 'weighted_jaccard'}), source_object_ids=('A',),
    )[0]
    tanimoto = gateway.score_courses(
        associations, params.model_copy(update={'metric': 'tanimoto'}), source_object_ids=('A',),
    )[0]
    assert cosine.score == pytest.approx(1.0)
    assert jaccard.score == pytest.approx(0.25)
    assert tanimoto.score == pytest.approx(0.2 / 0.65)
    assert jaccard.from_weight_sum == pytest.approx(1.2)
    assert jaccard.to_weight_sum == pytest.approx(0.3)

# Public Function: Verify production refuses to mislabel reference output as
# native output and supplies the extension-specific build command instead.
def test_missing_native_module_has_an_explicit_capability_error() -> None:
    # Patch the actual lazy import rather than injecting a differently behaving
    # loader, so this exercises the production capability-error wrapper.
    with patch('graphregistry.adapters.gateways.gtw_rustobjectsimilarity.import_module', side_effect=ImportError):
        gateway = RustCourseSimilarityGateway()

        # Loading is lazy and fails only when actual scoring is requested.
        with pytest.raises(RuntimeError, match='maturin develop') as error:
            gateway.score_courses([], PoweredCosineParams(), source_object_ids=())
    assert 'rust/object_similarity/Cargo.toml' in str(error.value)

# Public Function: Verify preferred-module lookup and legacy binary fallback are lazy.
def test_native_loader_prefers_new_name_and_falls_back_to_legacy_alias() -> None:
    native = MagicMock()
    native.score_objects.return_value = []

    # The legacy import is attempted only if the preferred extension is unavailable.
    with patch(
        'graphregistry.adapters.gateways.gtw_rustobjectsimilarity.import_module',
        side_effect=[ImportError('preferred unavailable'), native],
    ) as loader:
        gateway = RustCourseSimilarityGateway()
        assert gateway.score_courses([], PoweredCosineParams(), source_object_ids=()) == []
    assert loader.call_args_list == [call('object_similarity_rust'), call('course_similarity_rust')]

    # A working preferred module needs no compatibility import and keeps public output.
    with patch(
        'graphregistry.adapters.gateways.gtw_rustobjectsimilarity.import_module', return_value=native,
    ) as loader:
        gateway = RustCourseSimilarityGateway()
        assert gateway.score_courses([], PoweredCosineParams(), source_object_ids=()) == []
    loader.assert_called_once_with('object_similarity_rust')

# Public Function: Verify validated sources remain in the payload as empty vectors
# so zero-norm scoring returns a successful empty result rather than an unknown ID.
def test_valid_empty_source_produces_no_pairs_without_an_error() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)

    # Catalog validation belongs to persistence; this boundary keeps the valid
    # source present long enough for native zero-norm handling to run.
    rows = gateway.score_courses([], PoweredCosineParams(), source_object_ids=('CS-422',))
    assert rows == []

# Public Function: Verify invalid non-finite metric values fail domain validation
# before extraction could render invalid SQL or native code could receive NaN/inf.
def test_non_finite_metric_parameters_are_rejected_by_the_domain_model() -> None:
    # Every constructor must fail immediately, before any repository or native
    # operation could consume these non-finite numeric values.
    for field_name in ('alpha', 'min_concept_score', 'min_similarity'):
        for invalid_value in (float('nan'), float('inf'), float('-inf')):
            with pytest.raises(ValueError):
                PoweredCosineParams(**{field_name: invalid_value})
    with pytest.raises(ValueError):
        CourseConceptScore(object_id='CS-422', concept_id='x', score=float('inf'))

# Public Function: Verify every batch size reproduces legacy source ordering,
# canonical deduplication, and focused top-N while retaining empty source batches.
def test_source_batches_match_legacy_canonical_and_focused_results() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    unbounded = PoweredCosineParams(alpha=1.0, min_shared_concepts=2, min_similarity=0.0, top_n=None)
    expected_canonical = gateway.score_courses(_associations(), unbounded, source_object_ids=None)

    # Source count, rather than result-row count, controls every batch boundary.
    for batch_size in (1, 2, 100):
        batches = list(gateway.score_object_batches(
            _associations(), unbounded, source_object_ids=None, batch_size=batch_size,
        ))
        flattened = [pair for batch in batches for pair in batch]
        assert flattened == expected_canonical

    # Focused selection is directed and retains the same nearest target as legacy.
    focused = PoweredCosineParams(alpha=1.0, min_shared_concepts=2, min_similarity=0.0, top_n=1)
    expected_focused = gateway.score_courses(_associations(), focused, source_object_ids=('CS-422',))
    batches = list(gateway.score_object_batches(
        _associations(), focused, source_object_ids=('CS-422',), batch_size=1,
    ))
    assert [pair for batch in batches for pair in batch] == expected_focused

# Public Function: Verify target-only post-top-N filtering and namespaced collision
# handling are identical when two cross-type sources arrive in separate batches.
def test_cross_type_source_batches_match_legacy_post_top_n() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    associations = [
        CourseConceptScore(object_type='Person', object_id='shared', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Person', object_id='Q', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Course', object_id='shared', concept_id='x', score=1.0),
        CourseConceptScore(object_type='Course', object_id='D', concept_id='x', score=0.5),
    ]
    params = PoweredCosineParams(alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=1)
    expected = gateway.score_courses(
        associations,
        params,
        source_object_ids  = None,
        source_object_type = 'Person',
        target_object_type = 'Course',
    )

    # Each one-source batch keeps its own post-filter ranking and typed IDs.
    batches = list(gateway.score_object_batches(
        associations,
        params,
        source_object_ids  = None,
        batch_size         = 1,
        source_object_type = 'Person',
        target_object_type = 'Course',
    ))
    assert len(batches) == 2
    assert [pair for batch in batches for pair in batch] == expected
    assert {pair.from_object_id for pair in expected} == {'shared', 'Q'}

# Public Function: Verify empty corpora and zero-norm source batches remain
# distinguishable, and nonpositive batch sizes fail before any reference calculation.
def test_batch_empty_input_and_positive_size_contract() -> None:
    gateway = RustCourseSimilarityGateway(module_loader=PythonReferenceNativeModule)
    params = PoweredCosineParams()

    # No selected sources means no lists; one valid empty source means one empty list.
    assert list(gateway.score_object_batches([], params, None, batch_size=2)) == []
    assert list(gateway.score_object_batches([], params, ('CS-422',), batch_size=2)) == [[]]
    with pytest.raises(ValueError, match='greater than zero'):
        list(gateway.score_object_batches([], params, None, batch_size=0))

# Public Function: Verify materializing and bounded native calls receive the selected
# display policy, while an invalid value fails before the native loader can run.
def test_progress_mode_is_forwarded_and_validated_before_native_loading() -> None:
    module = MagicMock()
    module.score_objects.return_value = []
    module.ObjectScoreBatchIterator.return_value.__next__.side_effect = [None]
    gateway = RustCourseSimilarityGateway(module_loader=lambda: module)

    # Existing callers retain bar mode, and an explicit lines selection reaches the
    # prepared iterator rather than being replaced with Python-side logging.
    gateway.score_courses([], PoweredCosineParams(), source_object_ids=())
    assert module.score_objects.call_args.kwargs['progress_mode'] == 'bar'
    assert list(gateway.score_object_batches(
        [],
        PoweredCosineParams(),
        source_object_ids = (),
        batch_size        = 1,
        progress_mode     = 'lines',
    )) == []
    constructor = module.ObjectScoreBatchIterator.call_args.kwargs
    assert constructor['progress_mode'] == 'lines'

    # Validation precedes even lazy loading in both public gateway entry points.
    loader = MagicMock()
    invalid_gateway = RustCourseSimilarityGateway(module_loader=loader)
    with pytest.raises(ValueError, match='progress_mode'):
        invalid_gateway.score_courses(
            [], PoweredCosineParams(), source_object_ids=(), progress_mode='verbose',
        )
    with pytest.raises(ValueError, match='progress_mode'):
        list(invalid_gateway.score_object_batches(
            [], PoweredCosineParams(), source_object_ids=(), batch_size=1, progress_mode='verbose',
        ))
    loader.assert_not_called()

# Public Function: Run optional native/reference parity using the same raw course
# payload; only this compiled smoke test skips when the extension is unavailable.
def test_optional_native_extension_matches_reference() -> None:
    native = pytest.importorskip('object_similarity_rust')
    assert callable(native.score_objects)
    assert callable(native.score_courses)
    assert hasattr(native, 'ObjectScoreBatchIterator')
    assert hasattr(native, 'SqliteScoreBatchIterator')
    assert callable(native.prepare_sqlite_score_corpus)
    reference = PythonReferenceNativeModule()
    payload = [
        ('CS-422', [('x', 1.0), ('y', 2.0)]),
        ('CS-423', [('x', 3.0), ('y', 4.0)]),
        ('MICRO-110', [('y', 0.5), ('z', 1.0)]),
    ]

    # Directed top-N output exercises candidate ordering as well as every numeric
    # result component returned by both implementations.
    # Every formula is compared with and without corpus-frequency weighting; the
    # tuple layout includes both complete-vector norms and complete weight sums.
    for metric in ('cosine', 'weighted_jaccard', 'tanimoto'):
        for use_idf in (False, True):
            rust_rows = native.score_objects(
                payload, ['CS-422'], 1.5, 1, 0.0, 10, metric=metric, use_idf=use_idf,
            )
            python_rows = reference.score_courses(
                payload, ['CS-422'], 1.5, 1, 0.0, 10, metric=metric, use_idf=use_idf,
            )
            assert [row[:2] for row in rust_rows] == [row[:2] for row in python_rows]
            for rust_row, python_row in zip(rust_rows, python_rows):
                assert rust_row[2:] == pytest.approx(python_row[2:])

    # The real prepared-index iterator returns bounded source chunks whose flattened
    # rows match both direct native full scoring and the Python reference contract.
    native_batches = native.ObjectScoreBatchIterator(
        payload, ['CS-422'], 1.5, 1, 0.0, 10, batch_size=100,
    )
    batched_rows = []
    while (batch := native_batches.__next__()) is not None:
        batched_rows.extend(batch)
    expected_rust = native.score_objects(payload, ['CS-422'], 1.5, 1, 0.0, 10)
    assert batched_rows == expected_rust

# Public Function: Verify the compiled lines path writes eleven plain deciles with
# one global completed/total counter even when bounded batches finish immediately.
def test_optional_native_lines_are_ordered_plain_nohup_output(capfd) -> None:
    native = pytest.importorskip('object_similarity_rust')
    payload = [(f'object-{index}', []) for index in range(10)]

    # Zero-norm sources fast-forward through every decile without producing pairs;
    # batches of four prove that output never restarts at a source-slice boundary.
    batches = native.ObjectScoreBatchIterator(
        payload,
        batch_size    = 4,
        progress_mode = 'lines',
    )
    while batches.__next__() is not None:
        pass
    captured = capfd.readouterr()
    output_lines = captured.err.splitlines()

    # There is one initial zero observation followed by ten cumulative milestones,
    # with no Indicatif redraw/carriage-return or logging prefixes mixed into them.
    assert captured.out == ''
    assert len(output_lines) == 11
    for percent, line in zip(range(0, 101, 10), output_lines):
        assert f'Rust objects: {percent}% complete (' in line
        assert '\r' not in line
        assert '\x1b' not in line
    assert '(0/10 objects, elapsed=' in output_lines[0]
    assert '(10/10 objects, elapsed=' in output_lines[10]
    assert 'mean remaining=' not in output_lines[0]
    assert 'mean remaining=' not in output_lines[10]
    assert batches.__next__() is None
    assert capfd.readouterr().err == ''
