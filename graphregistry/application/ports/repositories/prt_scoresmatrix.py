# graphregistry/application/ports/repositories/prt_scoresmatrix.py
# Define persistence operations for shared-concept, adjusted, and native score matrices.
# Legacy consolidation remains the default contract; Rust ontology copies and their
# manual snapshot backfill require explicit operations or destination options.
from __future__ import annotations
from typing import Protocol, runtime_checkable
from graphregistry.domain.models.pipeline.mdl_policies import ProcessingScope
from graphregistry.domain.models.pipeline.mdl_scores import ScoreConsolidationParams
from graphregistry.domain.models.pipeline.mdl_stats import PropagationStats
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair
from graphregistry.domain.types import ActionSet

# Coordinate matrix calculation and consolidation without exposing SQL to applications.
# Implementations preserve legacy defaults and report snapshot evaluation statistics.
#==================#
# Class Definition #
#==================#
@runtime_checkable

#==================#
# Class Definition #
#==================#
class ScoresMatrixRepository(Protocol):
    """Persistence port for the object-to-object scores matrices, in their
    group-by-concepts and adjusted-scores flavours per research, education, and
    ontology domain. Replaces the legacy GraphRegistry.CacheManagement
    calculate_scores_matrix and consolidate_scores_matrix methods.
    """

    # Public Method: Rebuild the group-by-concepts matrix of one edge family from
    # the object-to-concept final scores, applying the consolidation thresholds.
    # Returns None when the pair is excluded from matrix calculation, as the
    # ontology tuples are.
    def calculate_matrix(self, type_pair: EdgeTypePair, params: ScoreConsolidationParams, actions: ActionSet = ('commit',)) -> PropagationStats | None:
        ...

    # Public Method: Consolidate the adjusted-scores matrix of one edge family with
    # legacy behavior by default. destination_suffix affects only established ontology
    # copy branches, whose extended projections retain score and set inapplicable support.
    def consolidate_matrix(self, type_pair: EdgeTypePair, params: ScoreConsolidationParams, update_averages: bool = False, actions: ActionSet = ('commit',), destination_suffix: str = '') -> None:
        ...

    # Public Method: Manually copy all legacy ontology adjusted-score rows to the Rust
    # table, preserving typed keys, scores, processing flags, and tombstones. Evaluation
    # reports the source count; commit performs an idempotent upsert without recalculation.
    def migrate_legacy_ontology_as_rust(self, actions: ActionSet = ('commit',)) -> PropagationStats:
        ...

    # Public Method: Select the canonical edge families shared by legacy and
    # native workflows. Configured education/research pairs and active ontology
    # pairs are intersected with the scores-active scope without reading data.
    def select_matrix_pairs(self, scope: ProcessingScope) -> list[EdgeTypePair]:
        ...

    # Public Method: Compose calculation and consolidation over the edge
    # families selected by the processing scope and the scores configuration,
    # mirroring the legacy update_scores_matrix command.
    def update_matrix(self, scope: ProcessingScope, params: ScoreConsolidationParams, actions: ActionSet = ('commit',)) -> None:
        ...
