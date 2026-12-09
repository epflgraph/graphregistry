# graphregistry/tests/unit_tests/application/test_ops_rustscoresmatrix.py
"""Test Rust matrix orchestration with in-memory persistence and scoring fakes."""
from __future__ import annotations
from graphregistry.application.operations.ops_rustscoresmatrix import RustScoresMatrixOperations
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, PoweredCosineParams

# Record extraction and publication calls separately so eval, no-action, and
# commit behavior can be verified without database state or native imports.
#==================#
# Class Definition #
#==================#
class FakeRepository:

    # Public Method: Initialize one representative association and call history.
    def __init__(self) -> None:
        self.associations = [CourseConceptScore(object_id='CS-422', concept_id='x', score=0.8)]
        self.load_calls = []
        self.validate_calls = []
        self.publish_calls = []

    # Public Method: Return the fixed complete-vector snapshot and record actions.
    def load_course_scores(self, min_concept_score, actions=('commit',)):
        self.load_calls.append((min_concept_score, actions))
        return self.associations

    # Public Method: Accept every fixed source as catalog-valid and record its check.
    def validate_course_sources(self, source_object_ids, actions=('commit',)):
        self.validate_calls.append((source_object_ids, actions))

    # Public Method: Record canonical-publication scope and claim one committed pair.
    def publish_course_pairs(self, pairs, source_object_ids, actions=('commit',)):
        self.publish_calls.append((pairs, source_object_ids, actions))
        return len(pairs)

# Supply one deterministic pair while recording exactly what the operation passed.
#==================#
# Class Definition #
#==================#
class FakeScorer:

    # Public Method: Initialize call history and the result copied by each run.
    def __init__(self) -> None:
        self.calls = []
        self.pairs = None
        self.pair = CoursePairScore(
            from_object_id    = 'CS-422',
            to_object_id      = 'CS-423',
            raw_score         = 2.0,
            n_shared_concepts = 4,
            from_norm         = 2.0,
            to_norm           = 4.0,
            score             = 0.25,
        )

    # Public Method: Capture associations, metric parameters, and source scope.
    def score_courses(self, associations, params, source_object_ids):
        self.calls.append((associations, params, source_object_ids))
        return [self.pair] if self.pairs is None else self.pairs

# Public Function: Build the operation and both fakes for individual action tests.
def _operation():
    repository = FakeRepository()
    scorer = FakeScorer()
    return RustScoresMatrixOperations(repository=repository, scorer=scorer), repository, scorer

# Public Function: Verify commit loads complete vectors, scores the requested
# source scope, publishes both matrix projections, and reports committed counts.
def test_commit_runs_extraction_scoring_and_publication_in_order() -> None:
    operation, repository, scorer = _operation()
    params = PoweredCosineParams(alpha=1.5, min_concept_score=0.2)

    # Duplicate IDs are preserved at this boundary because native source
    # resolution owns coalescing; targets remain unrestricted in the extraction.
    stats = operation.update_course_course(params, ('CS-422',), actions=('commit',))

    # All three collaborators see the same association snapshot and parameters.
    assert repository.load_calls == [(0.2, ('commit',))]
    assert repository.validate_calls == [(('CS-422',), ('commit',))]
    assert scorer.calls == [(repository.associations, params, ('CS-422',))]
    assert repository.publish_calls == [([scorer.pair], ('CS-422',), ('commit',))]
    assert stats.input_associations == 1
    assert stats.ranked_pairs == 1
    assert stats.persisted_pairs == 1

# Public Function: Verify evaluation calculates and reports candidates while
# suppressing the only operation that can mutate either Rust matrix.
def test_eval_never_publishes_pairs() -> None:
    operation, repository, _scorer = _operation()

    # Eval still invokes the real numerical path so its count is meaningful.
    stats = operation.update_course_course(PoweredCosineParams(), actions=('eval',))

    # No publication call occurs, and the result explicitly reports zero writes.
    assert repository.publish_calls == []
    assert stats.ranked_pairs == 1
    assert stats.persisted_pairs == 0

# Public Function: Verify the empty action set avoids even potentially expensive
# full-course extraction and optional native extension loading.
def test_no_actions_do_not_load_or_score_anything() -> None:
    operation, repository, scorer = _operation()

    # The no-op reports empty counters and leaves both fake histories untouched.
    stats = operation.update_course_course(PoweredCosineParams(), actions=())
    assert stats.input_associations == 0
    assert repository.load_calls == []
    assert scorer.calls == []

# Public Function: Verify a catalog-valid source with no qualifying associations
# reaches empty focused publication instead of failing before stale-row cleanup.
def test_empty_valid_source_still_publishes_focused_tombstones() -> None:
    operation, repository, scorer = _operation()
    repository.associations = []
    scorer.pairs = []

    # The scorer represents Rust skipping a zero-norm source after catalog
    # validation; commit must nevertheless run with the original focused scope.
    stats = operation.update_course_course(
        PoweredCosineParams(), source_object_ids=('CS-422',), actions=('commit',),
    )

    # Validation and empty publication both occur, while no pair is claimed as
    # ranked or persisted in the refreshed matrices.
    assert repository.validate_calls == [(('CS-422',), ('commit',))]
    assert repository.publish_calls == [([], ('CS-422',), ('commit',))]
    assert stats.ranked_pairs == 0
    assert stats.persisted_pairs == 0
