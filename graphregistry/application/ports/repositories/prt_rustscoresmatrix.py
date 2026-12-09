# graphregistry/application/ports/repositories/prt_rustscoresmatrix.py
# Isolate persistence for the parallel Rust scoring experiment from the legacy
# scores-matrix port. Implementations load complete active Course vectors and
# publish raw and normalized results without invoking legacy consolidation.
from __future__ import annotations
from typing import Protocol
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore
from graphregistry.domain.types import ActionSet

# The repository owns SQL extraction and transactional cache publication. The
# _RUST destination names remain adapter details rather than domain policy.
#==================#
# Class Definition #
#==================#
class RustScoresMatrixRepository(Protocol):

    # Public Method: Read every active qualifying Course-concept association;
    # restricting sources is a scoring concern because targets must stay complete.
    def load_course_scores(self, min_concept_score: float, actions: ActionSet = ('commit',)) -> list[CourseConceptScore]:
        ...

    # Public Method: Reject nonexistent or deleted requested IDs against the
    # authoritative registry catalog. Valid IDs may still have empty score vectors.
    def validate_course_sources(self, source_object_ids: tuple[str, ...], actions: ActionSet = ('commit',)) -> None:
        ...

    # Public Method: Canonically publish both GBC and AS representations of the
    # supplied pairs. Affected old pairs not returned become tombstones, and None
    # source IDs denotes a full Course-to-Course refresh.
    def publish_course_pairs(
        self,
        pairs: list[CoursePairScore],
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet = ('commit',),
    ) -> int:
        ...
