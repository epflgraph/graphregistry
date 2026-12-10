# graphregistry/application/ports/gateways/prt_objectsimilarity.py
# Define the numerical capabilities used by the Rust scores-matrix experiment.
# Application orchestration supplies complete typed object vectors and receives
# exact similarities directly or in source batches without native dependencies.
from __future__ import annotations
from collections.abc import Iterator
from typing import Protocol
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, PoweredCosineParams

# Keep the scoring engine replaceable for reference tests and future adapters.
# None selects every loaded object of the requested source type; an explicit tuple
# restricts only sources while every loaded target-type object remains a candidate.
# Persistence validates explicit IDs before this call, allowing empty source vectors.
#==================#
# Class Definition #
#==================#
class CourseSimilarityScorer(Protocol):

    # Public Method: Calculate deterministic powered-cosine pairs from active
    # object-concept associations, applying overlap, score, and top-N policies.
    # Optional source and target types generalize the boundary without changing
    # the positional contract or Course-to-Course defaults used by existing callers.
    def score_courses(
        self,
        associations: list[CourseConceptScore],
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        *,
        source_object_type: str = 'Course',
        target_object_type: str = 'Course',
        progress_mode: str = 'bar',
    ) -> list[CoursePairScore]:
        ...

    # Public Method: Reuse one prepared scoring corpus and yield no more than
    # batch_size sources per list. Empty lists mark completed source batches, while
    # iterator exhaustion marks completion; callers must not expect a final empty row.
    def score_object_batches(
        self,
        associations: list[CourseConceptScore],
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        batch_size: int,
        *,
        source_object_type: str = 'Course',
        target_object_type: str = 'Course',
        progress_mode: str = 'bar',
    ) -> Iterator[list[CoursePairScore]]:
        ...
