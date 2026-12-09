# graphregistry/application/ports/gateways/prt_coursesimilarity.py
# Define the numerical capability used by the Rust scores-matrix experiment.
# Application orchestration supplies complete course vectors and receives exact
# similarities without depending on extension imports or native data structures.
from __future__ import annotations
from typing import Protocol
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, PoweredCosineParams

# Keep the scoring engine replaceable for reference tests and future adapters.
# None selects every input course as a source; an explicit tuple restricts only
# sources while every loaded course remains available as a candidate target.
# Persistence validates explicit IDs before this call, allowing empty source vectors.
#==================#
# Class Definition #
#==================#
class CourseSimilarityScorer(Protocol):

    # Public Method: Calculate deterministic powered-cosine pairs from active
    # course-concept associations, applying overlap, score, and top-N policies.
    def score_courses(
        self,
        associations: list[CourseConceptScore],
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
    ) -> list[CoursePairScore]:
        ...
