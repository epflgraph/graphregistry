# graphregistry/application/ports/repositories/prt_rustscoresmatrix.py
# Isolate persistence for the parallel Rust scoring experiment from the legacy
# scores-matrix port. Implementations load complete active object vectors for a
# canonical type pair and publish raw and normalized results without invoking
# legacy consolidation; Course-only helpers retain the established calling API.
from __future__ import annotations
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, DiskScoreCorpus
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair
from graphregistry.domain.types import ActionSet

# The repository owns typed SQL extraction, catalog validation, and transactional
# cache publication. Canonical type-pair routing and _RUST destination names stay
# behind this boundary rather than becoming application scoring policy.
#==================#
# Class Definition #
#==================#
class RustScoresMatrixRepository(Protocol):

    # Public Method: Read every active qualifying association for the canonical
    # pair's unique object types. Source restrictions remain a scoring concern so
    # nearest-neighbour targets retain their complete concept vectors.
    def load_object_scores(
        self,
        type_pair: EdgeTypePair,
        min_concept_score: float,
        actions: ActionSet = ('commit',),
    ) -> list[CourseConceptScore]:
        ...

    # Public Method: Stream the same active extraction to a fresh JSONL snapshot and
    # return its immutable descriptor only after the file and manifest are complete.
    def export_object_scores(
        self,
        type_pair: EdgeTypePair,
        min_concept_score: float,
        cache_root: str | Path,
        actions: ActionSet = ('commit',),
        fetch_size: int = 5000,
        requested_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> DiskScoreCorpus:
        ...

    # Public Method: Delete only the exact completed run directory named by this
    # descriptor after all ownership and ready-index checks pass. The application
    # invokes this capability only when the user explicitly enables cleanup.
    def dispose_object_scores_corpus(self, corpus: DiskScoreCorpus) -> None:
        ...

    # Public Method: Preserve the Course-only extraction API by delegating to the
    # generic object-type-pair read with the canonical Course,Course family.
    def load_course_scores(self, min_concept_score: float, actions: ActionSet = ('commit',)) -> list[CourseConceptScore]:
        ...

    # Public Method: Reject nonexistent or deleted requested IDs of the supplied
    # source type against its authoritative registry catalog. Valid IDs may still
    # have empty score vectors and therefore need not produce extraction rows.
    def validate_object_sources(
        self,
        source_object_type: str,
        source_object_ids: tuple[str, ...],
        actions: ActionSet = ('commit',),
    ) -> None:
        ...

    # Public Method: Preserve Course catalog validation through the generic port.
    def validate_course_sources(self, source_object_ids: tuple[str, ...], actions: ActionSet = ('commit',)) -> None:
        ...

    # Public Method: Canonically publish both GBC and AS representations for one
    # type pair. The initial invalidating call tombstones the affected old scope;
    # later noninvalidating batches only upsert fresh rows in their own transaction.
    # An optional typed pending map supersedes legacy source-only invalidation and
    # covers canonical and opposite endpoint IDs together without changing defaults.
    def publish_object_pairs(
        self,
        pairs: list[CoursePairScore],
        type_pair: EdgeTypePair,
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet = ('commit',),
        invalidate: bool = True,
        pending_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> int:
        ...

    # Public Method: Preserve Course-to-Course publication by wrapping the generic
    # transactional operation. Its default remains a standalone invalidating refresh.
    def publish_course_pairs(
        self,
        pairs: list[CoursePairScore],
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet = ('commit',),
        invalidate: bool = True,
    ) -> int:
        ...
