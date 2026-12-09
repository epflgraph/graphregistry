# graphregistry/application/operations/ops_rustscoresmatrix.py
# Orchestrate opt-in native scoring for canonical object-type pairs without
# retaining a complete result matrix. A run loads one active association snapshot,
# streams deterministic source batches, optionally transacts each _RUST publication,
# and reports counts accumulated independently of the pairs themselves.
from __future__ import annotations
from loguru import logger as sysmsg
from graphregistry.application.ports.gateways.prt_objectsimilarity import CourseSimilarityScorer
from graphregistry.application.ports.repositories.prt_rustscoresmatrix import RustScoresMatrixRepository
from graphregistry.domain.models.pipeline.mdl_scores import PoweredCosineParams, RustScoresMatrixStats
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair
from graphregistry.domain.types import ActionSet

# A typed repository and scorer collaborate through narrow ports so application
# orchestration remains independent of native extension loading, matrix-domain
# routing, and transactions. The original Course,Course method is a compatibility
# wrapper over precisely the same generic operation used by other type pairs.
#==================#
# Class Definition #
#==================#
class RustScoresMatrixOperations:

    # Public Method: Capture persistence and scoring capabilities plus the maximum
    # number of sources scored per batch. The prepared target corpus remains complete;
    # this limit bounds native/Python result rows and each publication's memory peak.
    def __init__(
        self,
        repository: RustScoresMatrixRepository,
        scorer: CourseSimilarityScorer,
        source_batch_size: int = 128,
    ) -> None:
        # A positive limit is required even for empty snapshots so every operation
        # has a well-defined forward-progress contract before native iteration begins.
        if source_batch_size <= 0:
            raise ValueError('source_batch_size must be greater than zero')
        self.repository = repository
        self.scorer = scorer
        self.source_batch_size = source_batch_size

    # Public Method: Preserve established Course-to-Course callers by constructing
    # its canonical family and delegating to the generic typed operation.
    def update_course_course(
        self,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None = None,
        actions: ActionSet = ('commit',),
    ) -> RustScoresMatrixStats:
        return self.update_object_pair(
            EdgeTypePair(from_object_type='Course', to_object_type='Course'),
            params            = params,
            source_object_ids = source_object_ids,
            actions           = actions,
        )

    # Public Method: Extract all vectors for both canonical endpoint types, restrict
    # calculations to the requested source population, and optionally publish pairs.
    # Evaluation performs no writes; empty actions avoid reads and native loading.
    def update_object_pair(
        self,
        type_pair: EdgeTypePair,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None = None,
        actions: ActionSet = ('commit',),
    ) -> RustScoresMatrixStats:
        # Preserve the established no-action contract before canonicalization or data
        # access, so an accidental empty request cannot initiate a full type snapshot.
        if len(actions) == 0:
            sysmsg.warning("No actions specified. Supported actions are: 'print', 'eval', 'commit'.")
            return RustScoresMatrixStats()
        canonical = type_pair.canonical_order

        # Extraction narrows only to required populations, while native source and target
        # selection retains every candidate needed for this pair's complete metrics.
        associations = self.repository.load_object_scores(
            type_pair         = canonical,
            min_concept_score = params.min_concept_score,
            actions           = actions,
        )
        # Validate only explicit source IDs against their actual source-type catalog.
        # Full runs infer the complete source population within the typed gateway.
        if source_object_ids is not None:
            self.repository.validate_object_sources(
                source_object_type = canonical.from_object_type,
                source_object_ids  = source_object_ids,
                actions            = actions,
            )
        stats = RustScoresMatrixStats(input_associations=len(associations))
        batches = self.scorer.score_object_batches(
            associations       = associations,
            params             = params,
            source_object_ids  = source_object_ids,
            batch_size         = self.source_batch_size,
            source_object_type = canonical.from_object_type,
            target_object_type = canonical.to_object_type,
        )

        # Only the first publication invalidates old scope, including when that batch
        # contains no pairs. Thereafter fresh upserts must not tombstone earlier batches;
        # an interrupted run therefore leaves unrefreshed rows deleted, not falsely fresh.
        invalidate = True
        for pairs in batches:
            stats.ranked_pairs += len(pairs)
            if 'commit' in actions:
                stats.persisted_pairs += self.repository.publish_object_pairs(
                    pairs             = pairs,
                    type_pair         = canonical,
                    source_object_ids = source_object_ids,
                    actions           = actions,
                    invalidate        = invalidate,
                )
                invalidate = False

        # A selection with no native source batches still preserves legacy lifecycle
        # behavior by issuing exactly one empty invalidating publication on commit.
        if 'commit' in actions and invalidate:
            self.repository.publish_object_pairs(
                pairs             = [],
                type_pair         = canonical,
                source_object_ids = source_object_ids,
                actions           = actions,
                invalidate        = True,
            )

        # Print/eval modes calculate real candidates while accurately reporting that
        # no cache mutation has happened; mixed commit actions report actual totals.
        if 'print' in actions or 'eval' in actions:
            sysmsg.info(
                f"Rust {canonical.from_object_type}-to-{canonical.to_object_type}: "
                f"{stats.input_associations} associations, {stats.ranked_pairs} ranked pairs, "
                f"{stats.persisted_pairs} persisted pairs."
            )
        return stats
