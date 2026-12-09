# graphregistry/application/operations/ops_rustscoresmatrix.py
# Orchestrate the opt-in Rust Course-to-Course experiment without duplicating
# numerical or persistence logic. A run loads one active snapshot, computes its
# deterministic rankings, optionally publishes both _RUST matrices, and reports
# separate candidate and committed counts for print/eval/commit action handling.
from __future__ import annotations
from loguru import logger as sysmsg
from graphregistry.application.ports.gateways.prt_coursesimilarity import CourseSimilarityScorer
from graphregistry.application.ports.repositories.prt_rustscoresmatrix import RustScoresMatrixRepository
from graphregistry.domain.models.pipeline.mdl_scores import PoweredCosineParams, RustScoresMatrixStats
from graphregistry.domain.types import ActionSet

# A repository and scorer collaborate through narrow ports so the application
# operation remains independent of MySQL transactions and native extension
# loading. The operation itself changes no legacy matrix or airflow state.
#==================#
# Class Definition #
#==================#
class RustScoresMatrixOperations:

    # Public Method: Capture the persistence and exact-scoring capabilities used
    # consistently by all subsequent Course-to-Course runs.
    def __init__(self, repository: RustScoresMatrixRepository, scorer: CourseSimilarityScorer) -> None:
        self.repository = repository
        self.scorer = scorer

    # Public Method: Load complete candidate vectors before restricting sources,
    # then calculate and conditionally commit the requested pairwise rankings.
    # Evaluation reports native output without writing; an empty action set is a
    # no-op that avoids both source reads and native-extension loading.
    def update_course_course(
        self,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None = None,
        actions: ActionSet = ('commit',),
    ) -> RustScoresMatrixStats:
        # Preserve the established no-action contract and avoid accidental full
        # dataset extraction when a caller did not request any operation.
        if len(actions) == 0:
            sysmsg.warning("No actions specified. Supported actions are: 'print', 'eval', 'commit'.")
            return RustScoresMatrixStats()

        # Source restrictions never narrow the extraction because every current
        # Course must remain available as a nearest-neighbour candidate.
        associations = self.repository.load_course_scores(
            min_concept_score = params.min_concept_score,
            actions           = actions,
        )
        # Catalog validation precedes native source resolution and distinguishes
        # valid empty vectors from IDs that should genuinely fail the request.
        if source_object_ids is not None:
            self.repository.validate_course_sources(source_object_ids, actions=actions)
        pairs = self.scorer.score_courses(
            associations      = associations,
            params            = params,
            source_object_ids = source_object_ids,
        )
        stats = RustScoresMatrixStats(
            input_associations = len(associations),
            ranked_pairs       = len(pairs),
        )

        # Print/eval modes intentionally calculate the same result as commit mode
        # while reporting that no cache mutation has occurred yet.
        if 'print' in actions or 'eval' in actions:
            sysmsg.info(
                f"Rust Course-to-Course: {stats.input_associations} associations, "
                f"{stats.ranked_pairs} ranked pairs, {stats.persisted_pairs} persisted pairs."
            )

        # Publication is the only mutating step and returns the distinct number
        # of canonical pairs actually present in both matrices after deduplication.
        if 'commit' in actions:
            stats.persisted_pairs = self.repository.publish_course_pairs(
                pairs             = pairs,
                source_object_ids = source_object_ids,
                actions           = actions,
            )
        return stats
