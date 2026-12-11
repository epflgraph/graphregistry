# graphregistry/tests/unit_tests/application/test_ops_rustscoresmatrix.py
"""Test typed Rust matrix orchestration with in-memory collaborators."""
from __future__ import annotations
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import weakref
import pytest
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
        self.pending_publish_calls = []
        self.invalid_sources = set()
        self.export_calls = []
        self.export_error = None
        self.disk_corpus = None
        self.dispose_calls = []
        self.dispose_error = None

    # Public Method: Return the fixed shared snapshot and record the canonical pair.
    def load_object_scores(self, type_pair, min_concept_score, actions=('commit',)):
        self.load_calls.append((type_pair.as_tuple, min_concept_score, actions))
        return self.associations

    # Public Method: Record one bounded disk export and return its immutable fixture
    # descriptor, or reproduce a producer failure before any scorer can be called.
    def export_object_scores(self, type_pair, min_concept_score, cache_root, actions=('commit',), fetch_size=5000, requested_sources_by_type=None):
        self.export_calls.append((type_pair.as_tuple, min_concept_score, cache_root, actions, fetch_size))
        if self.export_error is not None:
            raise self.export_error
        return self.disk_corpus

    # Public Method: Record narrow descriptor disposal or reproduce a cleanup failure
    # whose warning must not replace a scoring result or earlier processing exception.
    def dispose_object_scores_corpus(self, corpus):
        self.dispose_calls.append(corpus)
        if self.dispose_error is not None:
            raise self.dispose_error

    # Public Method: Accept requested sources and record their actual type scope.
    def validate_object_sources(self, source_object_type, source_object_ids, actions=('commit',)):
        self.validate_calls.append((source_object_type, source_object_ids, actions))
        missing = set(source_object_ids).intersection(self.invalid_sources)
        if missing:
            raise ValueError(f'Unknown or deleted {source_object_type} IDs: {sorted(missing)}')

    # Public Method: Return the canonical Course convenience extraction unchanged.
    def load_course_scores(self, min_concept_score, actions=('commit',)):
        return self.load_object_scores(
            EdgeTypePair(from_object_type='Course', to_object_type='Course'), min_concept_score, actions,
        )

    # Public Method: Return the canonical Course convenience source validation.
    def validate_course_sources(self, source_object_ids, actions=('commit',)):
        self.validate_object_sources('Course', source_object_ids, actions)

    # Public Method: Record batch publication counts and whether it invalidates scope.
    def publish_object_pairs(
        self, pairs, type_pair, source_object_ids,
        actions=('commit',), invalidate=True, pending_sources_by_type=None,
    ):
        self.publish_calls.append((pairs, type_pair.as_tuple, source_object_ids, actions, invalidate))
        self.pending_publish_calls.append(pending_sources_by_type)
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
        self.progress_mode_calls = []
        self.pending_calls = []
        self.batches = None
        self.batches_by_orientation = {}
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
        *, source_object_type='Course', target_object_type='Course', progress_mode='bar',
        pending_sources_by_type=None,
    ):
        self.calls.append((associations, params, source_object_ids, source_object_type, target_object_type))
        self.batch_size_calls.append(batch_size)
        self.progress_mode_calls.append(progress_mode)
        self.pending_calls.append(pending_sources_by_type)
        orientation = (source_object_type, target_object_type)
        if orientation in self.batches_by_orientation:
            batches = self.batches_by_orientation[orientation]
        else:
            batches = [[self.pair]] if self.batches is None else self.batches
        yield from batches

    # Public Method: Preserve the materializing scorer fake for protocol compatibility.
    def score_courses(
        self, associations, params, source_object_ids,
        *, source_object_type='Course', target_object_type='Course', progress_mode='bar',
    ):
        batches = self.score_object_batches(
            associations, params, source_object_ids, 128,
            source_object_type = source_object_type,
            target_object_type = target_object_type,
            progress_mode      = progress_mode,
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
    assert scorer.progress_mode_calls == ['bar']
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

# Public Function: Verify line mode reaches every scoring direction while invalid
# display options fail at construction before any repository or native activity.
def test_progress_mode_is_validated_and_forwarded_to_every_direction() -> None:
    repository = FakeRepository()
    scorer = FakeScorer()
    operation = RustScoresMatrixOperations(
        repository    = repository,
        scorer        = scorer,
        progress_mode = 'lines',
    )

    # Both nonempty typed directions inherit the one operation-level progress policy.
    operation.update_object_pair(
        EdgeTypePair(from_object_type='Course', to_object_type='Person'),
        PoweredCosineParams(),
        pending_sources_by_type = {'Course': ('CS-422',), 'Person': ('P-1',)},
        actions                 = ('eval',),
    )
    assert scorer.progress_mode_calls == ['lines', 'lines']

    # Invalid values never create a usable operation with latent native side effects.
    with pytest.raises(ValueError, match='progress_mode'):
        RustScoresMatrixOperations(
            repository    = repository,
            scorer        = scorer,
            progress_mode = 'verbose',
        )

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

# Public Function: Build a typed cross-type result whose asymmetric evidence makes
# accidental endpoint reversal visible in operations-level publication assertions.
def _typed_cross_pair(reverse: bool = True) -> CoursePairScore:
    return CoursePairScore(
        from_object_type  = 'Person' if reverse else 'Course',
        from_object_id    = 'P-1' if reverse else 'CS-422',
        to_object_type    = 'Course' if reverse else 'Person',
        to_object_id      = 'CS-422' if reverse else 'P-1',
        raw_score         = 2.0,
        n_shared_concepts = 8,
        from_norm         = 2.0 if reverse else 5.0,
        to_norm           = 5.0 if reverse else 2.0,
        from_weight_sum   = 8.0 if reverse else 10.0,
        to_weight_sum     = 10.0 if reverse else 8.0,
        score             = 0.4,
    )

# Public Function: Verify an empty typed pending snapshot skips catalog reads,
# corpus extraction, native loading, scoring, persistence, and full-run fallback.
def test_empty_pending_sources_skip_all_native_work() -> None:
    operation, repository, scorer = _operation()

    # Only relevant empty endpoint tuples exist; None must not replace them as full.
    stats = operation.update_object_pair(
        EdgeTypePair(from_object_type='Course', to_object_type='Person'),
        PoweredCosineParams(),
        pending_sources_by_type={'Course': (), 'Person': (), 'Publication': ('D-1',)},
    )

    # Unrelated pending IDs cannot create work for this pair or trigger any port call.
    assert stats.input_associations == 0
    assert repository.load_calls == []
    assert repository.validate_calls == []
    assert repository.publish_calls == []
    assert scorer.calls == []

# Public Function: Verify focused same-type pending IDs retain native source flags
# and pass the typed snapshot through to lifecycle-aware publication unchanged.
def test_same_type_pending_sources_select_only_requested_ids() -> None:
    operation, repository, scorer = _operation()
    pending = {'Course': ('CS-422', 'CS-423')}

    # Pending mode replaces only the source selector; publication and scoring still run.
    stats = operation.update_object_pair(
        EdgeTypePair(from_object_type='Course', to_object_type='Course'),
        PoweredCosineParams(use_idf=True),
        pending_sources_by_type=pending,
    )

    # One orientation validates and scores exactly the two sources, never all courses.
    assert repository.load_calls == [(('Course', 'Course'), 0.1, ('commit',))]
    assert repository.validate_calls == [('Course', ('CS-422', 'CS-423'), ('commit',))]
    assert scorer.calls[0][2:] == (('CS-422', 'CS-423'), 'Course', 'Course')
    assert repository.publish_calls[0][2] == ('CS-422', 'CS-423')
    assert repository.pending_publish_calls == [pending]
    assert stats.ranked_pairs == 1

# Public Function: Verify target-only pending IDs score in reverse but publish one
# canonical row with swapped endpoint types, IDs, norms, and Jaccard weight evidence.
def test_cross_target_pending_uses_reverse_sources_and_canonical_evidence() -> None:
    operation, repository, scorer = _operation()
    reverse_pair = _typed_cross_pair(reverse=True)
    scorer.batches_by_orientation[('Person', 'Course')] = [[reverse_pair]]
    pending = {'Course': (), 'Person': ('P-1',)}

    # Canonical Course sources are empty, so only the reverse Person direction runs.
    stats = operation.update_object_pair(
        EdgeTypePair(from_object_type='Course', to_object_type='Person'),
        PoweredCosineParams(use_idf=True),
        pending_sources_by_type=pending,
    )

    # The corpus is loaded once; only Person sources run, with all Courses as targets.
    assert len(repository.load_calls) == 1
    assert repository.validate_calls == [('Person', ('P-1',), ('commit',))]
    assert scorer.calls == [
        (repository.associations, scorer.calls[0][1], ('P-1',), 'Person', 'Course')
    ]
    published = repository.publish_calls[0][0][0]
    assert (published.from_object_type, published.from_object_id) == ('Course', 'CS-422')
    assert (published.to_object_type, published.to_object_id) == ('Person', 'P-1')
    assert (published.from_norm, published.to_norm) == (5.0, 2.0)
    assert (published.from_weight_sum, published.to_weight_sum) == (10.0, 8.0)
    assert repository.pending_publish_calls == [pending]
    assert stats.ranked_pairs == 1

# Public Function: Verify canonicalization does not reverse a fake/native result that
# already arrived in canonical orientation during a reverse-source scoring direction.
def test_reverse_direction_keeps_already_canonical_pairs_unchanged() -> None:
    operation, repository, scorer = _operation()
    canonical_pair = _typed_cross_pair(reverse=False)
    scorer.batches_by_orientation[('Person', 'Course')] = [[canonical_pair]]
    operation.update_object_pair(
        EdgeTypePair(from_object_type='Course', to_object_type='Person'),
        PoweredCosineParams(),
        pending_sources_by_type={'Person': ('P-1',)},
    )

    # Idempotent canonicalization avoids fabricating a duplicate opposite combination.
    assert repository.publish_calls[0][0] == [canonical_pair]

# Public Function: Verify both typed directions share one corpus and initial union
# invalidation, including an empty first direction followed by valid reverse output.
def test_both_pending_directions_invalidate_union_once_before_fresh_output() -> None:
    operation, repository, scorer = _operation()
    pending = {'Course': ('CS-422',), 'Person': ('P-1',)}
    scorer.batches_by_orientation[('Course', 'Person')] = [[]]
    scorer.batches_by_orientation[('Person', 'Course')] = [[_typed_cross_pair()]]

    # The empty canonical batch forces lifecycle closure before the reverse fresh batch.
    stats = operation.update_object_pair(
        EdgeTypePair(from_object_type='Person', to_object_type='Course'),
        PoweredCosineParams(use_idf=True),
        pending_sources_by_type=pending,
    )

    # Serial calls intentionally prepare native state per orientation, not prepared-once.
    assert len(repository.load_calls) == 1
    assert [(call[3], call[4]) for call in scorer.calls] == [
        ('Course', 'Person'), ('Person', 'Course'),
    ]
    assert [call[-1] for call in repository.publish_calls] == [True, False]
    assert repository.pending_publish_calls == [pending, pending]
    assert scorer.pending_calls == [pending, pending]
    assert len(repository.publish_calls[0][0]) == 0
    assert len(repository.publish_calls[1][0]) == 1
    assert stats.ranked_pairs == 1

# Public Function: Verify bad or deleted typed source IDs fail before corpus loading,
# preventing validation misses from converting pending work into a full scoring run.
def test_invalid_pending_source_fails_before_loading_or_scoring() -> None:
    operation, repository, scorer = _operation()
    repository.invalid_sources = {'P-deleted'}
    pending = {'Course': ('CS-422',), 'Person': ('P-deleted',)}

    # Validation checks both typed populations before extraction can begin.
    with pytest.raises(ValueError, match='P-deleted'):
        operation.update_object_pair(
            EdgeTypePair(from_object_type='Course', to_object_type='Person'),
            PoweredCosineParams(),
            pending_sources_by_type=pending,
        )

    # Both validations precede extraction; the bad target type aborts all native work.
    assert repository.validate_calls == [
        ('Course', ('CS-422',), ('commit',)),
        ('Person', ('P-deleted',), ('commit',)),
    ]
    assert repository.load_calls == []
    assert scorer.calls == []
    assert repository.publish_calls == []

# Public Function: Verify both disk directions reuse one exported descriptor and
# report its streamed association count instead of attempting to measure a list.
def test_disk_pair_exports_one_complete_corpus_for_both_directions(tmp_path) -> None:
    operation, repository, scorer = _operation()
    operation.execution_backend = 'disk_backed'
    operation.disk_cache_root = str(tmp_path)
    repository.disk_corpus = SimpleNamespace(association_count=19)
    pending = {'Course': ('CS-422',), 'Person': ('P-1',)}

    # Evaluation avoids actual persistence while running both actual scorer fake paths.
    stats = operation.update_object_pair(
        EdgeTypePair(from_object_type='Person', to_object_type='Course'),
        PoweredCosineParams(),
        actions                 = ('eval',),
        pending_sources_by_type = pending,
    )

    # Both directions observe the same descriptor; no list read or persistence occurs.
    assert repository.load_calls == []
    assert len(repository.export_calls) == 1
    assert repository.export_calls[0][2] == str(tmp_path)
    assert [call[0] for call in scorer.calls] == [repository.disk_corpus, repository.disk_corpus]
    assert len(scorer.calls) == 2
    assert stats.input_associations == 19
    assert stats.persisted_pairs == 0

# Public Function: Verify producer failure reaches the caller before scoring or the
# initial publication, including its invalidating side effects, can start.
def test_disk_export_failure_never_scores_or_publishes(tmp_path) -> None:
    repository = FakeRepository()
    scorer = FakeScorer()
    operation = RustScoresMatrixOperations(
        repository        = repository,
        scorer            = scorer,
        execution_backend = 'disk_backed',
        disk_cache_root   = str(tmp_path),
    )
    repository.export_error = RuntimeError('incomplete fixture export')

    # The constructor validates policy up front; this later I/O failure is not hidden.
    with pytest.raises(RuntimeError, match='incomplete fixture export'):
        operation.update_course_course(PoweredCosineParams())
    assert scorer.calls == []
    assert repository.publish_calls == []
    assert repository.dispose_calls == []

# Public Function: Verify completed-corpus disposal runs after success or either
# processing failure while an unfinished export never supplies a disposable descriptor.
@pytest.mark.parametrize('failure_stage', [None, 'scoring', 'publication'])
def test_opt_in_cleanup_covers_success_scoring_and_publication(failure_stage, tmp_path) -> None:
    repository = FakeRepository()
    scorer = FakeScorer()
    repository.disk_corpus = SimpleNamespace(association_count=1, manifest_path='run-owned/manifest.json')
    operation = RustScoresMatrixOperations(
        repository             = repository,
        scorer                 = scorer,
        execution_backend      = 'disk_backed',
        disk_cache_root        = str(tmp_path),
        disk_cleanup_completed = True,
    )
    actions = ('eval',)
    if failure_stage == 'scoring':
        scorer.score_object_batches = MagicMock(side_effect=RuntimeError('scoring failed'))
    elif failure_stage == 'publication':
        actions = ('commit',)
        repository.publish_object_pairs = MagicMock(side_effect=RuntimeError('publication failed'))

    # Success returns normally; processing exceptions propagate only after the same
    # immutable descriptor has been offered to the repository's narrow disposer once.
    if failure_stage is None:
        stats = operation.update_course_course(PoweredCosineParams(), actions=actions)
        assert stats.ranked_pairs == 1
    else:
        with pytest.raises(RuntimeError, match=f'{failure_stage} failed'):
            operation.update_course_course(PoweredCosineParams(), actions=actions)
    assert repository.dispose_calls == [repository.disk_corpus]

# Public Function: Verify cleanup never runs by default and a cleanup diagnostic cannot
# replace a successful result or an earlier scorer exception.
def test_cleanup_is_default_off_and_disposal_errors_preserve_precedence(tmp_path) -> None:
    repository = FakeRepository()
    scorer = FakeScorer()
    repository.disk_corpus = SimpleNamespace(association_count=1, manifest_path='run-owned/manifest.json')
    operation = RustScoresMatrixOperations(
        repository        = repository,
        scorer            = scorer,
        execution_backend = 'disk_backed',
        disk_cache_root   = str(tmp_path),
    )

    # Default policy executes normal scoring and leaves the complete corpus retained.
    stats = operation.update_course_course(PoweredCosineParams(), actions=('eval',))
    assert stats.ranked_pairs == 1
    assert repository.dispose_calls == []

    # An opted-in disposal failure is logged, but the original successful score result
    # and all otherwise observable operation statistics remain unchanged.
    operation.disk_cleanup_completed = True
    repository.dispose_error = RuntimeError('disposal denied')
    with patch('graphregistry.application.operations.ops_rustscoresmatrix.sysmsg.warning') as warning:
        stats = operation.update_course_course(PoweredCosineParams(), actions=('eval',))
    assert stats.ranked_pairs == 1
    warning.assert_called_once()

    # Even when disposal also fails, the scorer's original error reaches the caller.
    scorer.score_object_batches = MagicMock(side_effect=RuntimeError('original scoring failure'))
    with patch('graphregistry.application.operations.ops_rustscoresmatrix.sysmsg.warning'):
        with pytest.raises(RuntimeError, match='original scoring failure'):
            operation.update_course_course(PoweredCosineParams(), actions=('eval',))

# Public Function: Verify direct disk construction cannot omit its artifact root or
# accept a misspelled engine even when no YAML resolver is involved.
def test_disk_operation_validates_backend_policy_at_construction(tmp_path) -> None:
    with pytest.raises(ValueError, match='disk_cache_root'):
        RustScoresMatrixOperations(
            repository=FakeRepository(), scorer=FakeScorer(), execution_backend='disk_backed',
        )
    with pytest.raises(ValueError, match='execution_backend'):
        RustScoresMatrixOperations(
            repository        = FakeRepository(),
            scorer            = FakeScorer(),
            execution_backend = 'sqlite',
            disk_cache_root   = str(tmp_path),
        )
    with pytest.raises(ValueError, match='disk_cleanup_completed'):
        RustScoresMatrixOperations(
            repository             = FakeRepository(),
            scorer                 = FakeScorer(),
            execution_backend      = 'disk_backed',
            disk_cache_root        = str(tmp_path),
            disk_cleanup_completed = 'false',
        )
