# graphregistry/tests/unit_tests/adapters/test_gtw_rustcoursesimilarity.py
"""Verify native-boundary mapping through the test-only reference module.

The tests require no compiled extension, while one optional parity test applies
identical payloads to both implementations whenever the real module is present.
"""
from __future__ import annotations
from math import sqrt
from unittest.mock import patch
import pytest
from graphregistry.adapters.gateways.gtw_rustcoursesimilarity import PythonReferenceNativeModule, RustCourseSimilarityGateway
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
    with patch('graphregistry.adapters.gateways.gtw_rustcoursesimilarity.import_module', side_effect=ImportError):
        gateway = RustCourseSimilarityGateway()

        # Loading is lazy and fails only when actual scoring is requested.
        with pytest.raises(RuntimeError, match='maturin develop'):
            gateway.score_courses([], PoweredCosineParams(), source_object_ids=())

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

# Public Function: Run optional native/reference parity using the same raw course
# payload; only this compiled smoke test skips when the extension is unavailable.
def test_optional_native_extension_matches_reference() -> None:
    native = pytest.importorskip('course_similarity_rust')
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
            rust_rows = native.score_courses(
                payload, ['CS-422'], 1.5, 1, 0.0, 10, metric=metric, use_idf=use_idf,
            )
            python_rows = reference.score_courses(
                payload, ['CS-422'], 1.5, 1, 0.0, 10, metric=metric, use_idf=use_idf,
            )
            assert [row[:2] for row in rust_rows] == [row[:2] for row in python_rows]
            for rust_row, python_row in zip(rust_rows, python_rows):
                assert rust_row[2:] == pytest.approx(python_row[2:])
