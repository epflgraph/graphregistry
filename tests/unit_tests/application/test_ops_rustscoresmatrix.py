# graphregistry/tests/unit_tests/application/test_ops_rustscoresmatrix.py
"""Test typed Rust matrix orchestration with in-memory collaborators."""
from __future__ import annotations
import weakref
from graphregistry.application.operations.ops_rustscoresmatrix import RustScoresMatrixOperations
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, PoweredCosineParams
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair

# Record every typed extraction, validation, and publication call separately so
# action semantics and canonical type-pair propagation can be verified without DB.
#==================#
# Class Definition #
#==================#
class FakeRepository:

    # Public Method: Initialize one association and complete interaction histories.
    def __init__(self) -> None:
        self.associations = [CourseConceptScore(object_id='CS-422', concept_id='x', score=0.8)]
        self.load_calls = []
        self.validate_calls = []
        self.publish_calls = []

    # Public Method: Return the fixed shared snapshot and record the canonical pair.
    def load_object_scores(self, type_pair, min_concept_score, actions=('commit',)):
        self.load_calls.append((type_pair.as_tuple, min_concept_score, actions))
        return self.associations

    # Public Method: Accept requested sources and record their actual type scope.
    def validate_object_sources(self, source_object_type, source_object_ids, actions=('commit',)):
        self.validate_calls.append((source_object_type, source_object_ids, actions))

    # Public Method: Return the canonical Course convenience extraction unchanged.
    def load_course_scores(self, min_concept_score, actions=('commit',)):
        return self.load_object_scores(
            EdgeTypePair(from_object_type='Course', to_object_type='Course'), min_concept_score, actions,
        )

    # Public Method: Return the canonical Course convenience source validation.
    def validate_course_sources(self, source_object_ids, actions=('commit',)):
        self.validate_object_sources('Course', source_object_ids, actions)

    # Public Method: Record batch publication counts and whether it invalidates scope.
    def publish_object_pairs(self, pairs, type_pair, source_object_ids, actions=('commit',), invalidate=True):
        self.publish_calls.append((pairs, type_pair.as_tuple, source_object_ids, actions, invalidate))
        return len(pairs)

    # Public Method: Preserve the original Course-to-Course publication fake.
    def publish_course_pairs(self, pairs, source_object_ids, actions=('commit',), invalidate=True):
        return self.publish_object_pairs(
            pairs, EdgeTypePair(from_object_type='Course', to_object_type='Course'), source_object_ids, actions, invalidate,
        )

# Record the requested endpoint types while returning one deterministic score pair.
#==================#
# Class Definition #
#==================#
class FakeScorer:

    # Public Method: Initialize interaction history, batches, and representative pairs.
    def __init__(self) -> None:
        self.calls = []
        self.batch_size_calls = []
        self.batches = None
        self.pair = CoursePairScore(
            from_object_id    = 'CS-422',
            to_object_id      = 'CS-423',
            raw_score         = 2.0,
            n_shared_concepts = 4,
            from_norm         = 2.0,
            to_norm           = 4.0,
            score             = 0.25,
        )

    # Public Method: Capture typed inputs and yield configured source batches.
    def score_object_batches(
        self, associations, params, source_object_ids, batch_size,
        *, source_object_type='Course', target_object_type='Course',
    ):
        self.calls.append((associations, params, source_object_ids, source_object_type, target_object_type))
        self.batch_size_calls.append(batch_size)
        batches = [[self.pair]] if self.batches is None else self.batches
        yield from batches

    # Public Method: Preserve the materializing scorer fake for protocol compatibility.
    def score_courses(
        self, associations, params, source_object_ids,
        *, source_object_type='Course', target_object_type='Course',
    ):
        batches = self.score_object_batches(
            associations, params, source_object_ids, 128,
            source_object_type=source_object_type, target_object_type=target_object_type,
        )
        return [pair for batch in batches for pair in batch]

# Give evaluation batches weak-reference support so tests can prove consumed rows
# are released rather than retained in a hidden operation-level result collection.
#==================#
# Class Definition #
#==================#
class TrackedBatch(list):
    pass

# Public Function: Assemble an operation and expose both fakes for direct assertions.
def _operation():
    repository = FakeRepository()
    scorer = FakeScorer()
    return RustScoresMatrixOperations(repository=repository, scorer=scorer), repository, scorer

# Public Function: Verify the legacy wrapper delegates canonical Course,Course through
# extraction, validation, native scoring, and publication using the generic contract.
def test_commit_runs_typed_extraction_scoring_and_publication() -> None:
    operation, repository, scorer = _operation()
    params = PoweredCosineParams(alpha=1.5, min_concept_score=0.2)

    # The focused Course source constrains only scorer sources, not target vectors.
    stats = operation.update_course_course(params, ('CS-422',), actions=('commit',))

    # Every stage sees the expected course family and identical metric parameters.
    assert repository.load_calls == [(('Course', 'Course'), 0.2, ('commit',))]
    assert repository.validate_calls == [('Course', ('CS-422',), ('commit',))]
    assert scorer.calls == [
        (repository.associations, params, ('CS-422',), 'Course', 'Course')
    ]
    assert scorer.batch_size_calls == [128]
    assert repository.publish_calls == [
        ([scorer.pair], ('Course', 'Course'), ('CS-422',), ('commit',), True)
    ]
    assert stats.input_associations == 1
    assert stats.ranked_pairs == 1
    assert stats.persisted_pairs == 1

# Public Function: Verify evaluation calculates meaningful counts with no writes.
def test_eval_never_publishes_pairs() -> None:
    operation, repository, _scorer = _operation()

    # Eval follows the real numerical route and suppresses only publication.
    stats = operation.update_course_course(PoweredCosineParams(), actions=('eval',))

    # Candidate count remains meaningful even with publication suppressed.
    assert repository.publish_calls == []
    assert stats.ranked_pairs == 1
    assert stats.persisted_pairs == 0

# Public Function: Verify empty actions skip both source reads and native loading.
def test_no_actions_do_not_load_or_score_anything() -> None:
    operation, repository, scorer = _operation()

    # A no-op reports zero counts and leaves all fake histories untouched.
    stats = operation.update_course_course(PoweredCosineParams(), actions=())
    assert stats.input_associations == 0
    assert repository.load_calls == []
    assert scorer.calls == []

# Public Function: Verify a valid source with a newly empty vector still clears all
# focused old rows instead of aborting before publication.
def test_empty_valid_source_still_publishes_focused_tombstones() -> None:
    operation, repository, scorer = _operation()
    repository.associations = []
    scorer.batches = [[]]

    # Empty native output represents a zero-norm source after catalog validation.
    stats = operation.update_course_course(
        PoweredCosineParams(), source_object_ids=('CS-422',), actions=('commit',),
    )

    # Validation and empty publication both retain exactly the same focused scope.
    assert repository.validate_calls == [('Course', ('CS-422',), ('commit',))]
    assert repository.publish_calls == [
        ([], ('Course', 'Course'), ('CS-422',), ('commit',), True)
    ]
    assert stats.ranked_pairs == 0
    assert stats.persisted_pairs == 0

# Public Function: Verify an actual mixed pair retains endpoint typing at every port
# while native IDF is applied over the combined selected object population.
def test_course_person_pair_routes_types_and_sources_consistently() -> None:
    operation, repository, scorer = _operation()
    type_pair = EdgeTypePair(from_object_type='Person', to_object_type='Course')
    params = PoweredCosineParams(use_idf=True)

    # Canonicalization yields Course,Person before extraction and scoring; explicit
    # sources therefore belong to the canonical source population (Course here).
    stats = operation.update_object_pair(type_pair, params, ('CS-422',), actions=('commit',))

    # Typed calls make the canonical family inspectable and prevent accidental
    # Person-to-Course routing through the legacy Course-to-Course wrappers.
    assert repository.load_calls == [(('Course', 'Person'), params.min_concept_score, ('commit',))]
    assert repository.validate_calls == [('Course', ('CS-422',), ('commit',))]
    assert scorer.calls == [
        (repository.associations, params, ('CS-422',), 'Course', 'Person')
    ]
    assert repository.publish_calls == [
        ([scorer.pair], ('Course', 'Person'), ('CS-422',), ('commit',), True)
    ]
    assert stats.ranked_pairs == 1

# Public Function: Verify exactly the first completed source batch invalidates old
# rows even when it has no pairs, while all later publications preserve fresh batches.
def test_commit_invalidates_only_first_batch_including_an_empty_first_chunk() -> None:
    operation, repository, scorer = _operation()
    scorer.batches = [[], [scorer.pair], []]

    # The three source chunks issue three independent publication calls in order.
    stats = operation.update_course_course(PoweredCosineParams(), actions=('commit',))

    # Only the first call invalidates; ranked and persisted totals remain counters.
    assert [call[-1] for call in repository.publish_calls] == [True, False, False]
    assert [len(call[0]) for call in repository.publish_calls] == [0, 1, 0]
    assert stats.ranked_pairs == 1
    assert stats.persisted_pairs == 1

# Public Function: Verify a stream with no selected native sources retains the old
# single empty invalidation behavior instead of silently skipping lifecycle work.
def test_commit_without_source_batches_performs_one_empty_invalidation() -> None:
    operation, repository, scorer = _operation()
    scorer.batches = []

    # Exhausting an empty stream triggers the one compatibility invalidation.
    stats = operation.update_course_course(PoweredCosineParams(), actions=('commit',))

    # The fallback publishes no fresh pairs and leaves both result counters at zero.
    assert len(repository.publish_calls) == 1
    assert repository.publish_calls[0][0] == []
    assert repository.publish_calls[0][-1] is True
    assert stats.ranked_pairs == 0
    assert stats.persisted_pairs == 0

# Public Function: Verify eval consumes transient batches to counts, performs no
# writes, and releases every domain batch after the complete stream is exhausted.
def test_eval_streams_counts_without_retaining_result_batches() -> None:
    operation, repository, scorer = _operation()
    batch_references = []

    # Internal Function: Produce fresh weak-referenceable batches without storing them.
    def streaming_batches(**_kwargs):
        for _index in range(2):
            batch = TrackedBatch([scorer.pair])
            batch_references.append(weakref.ref(batch))
            yield batch

    # Install the transient stream directly on the fake and consume it in eval mode.
    scorer.score_object_batches = streaming_batches
    stats = operation.update_course_course(PoweredCosineParams(), actions=('eval',))

    # Both chunks contribute counts but no strong references survive the operation.
    assert repository.publish_calls == []
    assert stats.ranked_pairs == 2
    assert stats.persisted_pairs == 0
    assert len(batch_references) == 2
    assert all(reference() is None for reference in batch_references)
