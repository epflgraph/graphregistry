# graphregistry/domain/models/pipeline/mdl_scores.py
from __future__ import annotations
from typing import Literal
from pydantic import BaseModel, Field
from graphregistry.domain.models.entities.mdl_base import NodeKey
from graphregistry.domain.models.values.mdl_cachestate import CacheState
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair

#==================#
# Class Definition #
#==================#
class ScoredEdge(BaseModel):
    """Model representing one entry of a scores matrix: the undirected semantic
    similarity between two objects, aggregated over the concepts they share. Matrix
    entries carry their own cache state so the pipeline can flag individual edges for
    re-scoring.
    """

    #--------------------#
    # Internal variables #
    #--------------------#
    # Endpoints of the undirected scored relation; matrices do not carry edge context.
    from_key: NodeKey
    to_key: NodeKey
    score: float = Field(ge=0)
    state: CacheState = Field(default_factory=CacheState)
    # Soft-deletion marker for matrix rows whose relation left the graph.
    deleted: bool = False

    #----------------#
    # Derived state #
    #----------------#
    # Public Method: Return the edge family this scored edge belongs to.
    @property
    def type_pair(self) -> EdgeTypePair:
        return EdgeTypePair(
            from_object_type = self.from_key.object_type,
            to_object_type   = self.to_key.object_type,
        )

#==================#
# Class Definition #
#==================#
class ScoreConsolidationParams(BaseModel):
    """Model bundling the thresholds applied when scores matrices are calculated and
    consolidated. The defaults mirror the legacy calculate and consolidate commands.
    """

    #--------------------#
    # Internal variables #
    #--------------------#
    # Minimum semantic score for an edge to be kept in the matrix.
    score_threshold: float = 0.1
    # Minimum number of shared concepts for two objects to be considered related.
    min_shared_concepts: int = 4

# Carry one active course-concept association from MySQL into the isolated
# numerical scorer; object type is implicit because this experimental path
# intentionally handles Course-to-Course similarity only.
#==================#
# Class Definition #
#==================#
class CourseConceptScore(BaseModel):
    """Input association consumed by the Rust powered-cosine kernel."""

    # Course and ontology identifiers are kept as domain strings until the native
    # boundary; conversion to compact numeric indices belongs to the scorer.
    object_id: str
    concept_id: str
    # Detection confidence remains meaningful input and is exponentiated only
    # inside the numerical calculation.
    score: float = Field(ge=0, allow_inf_nan=False)

# Define the complete metric contract independently from the legacy thresholds.
# In particular, concept-score filtering and final cosine filtering are separate
# parameters, while an optional top-N limit bounds rankings without changing the
# similarity values themselves.
#==================#
# Class Definition #
#==================#
class PoweredCosineParams(BaseModel):
    """Parameters shared by SQL comparisons and the native scoring operation."""

    # Cosine remains the default comparison path; the alternative metrics use
    # complete-vector sums/norms separately, and optional IDF derives concept
    # weights from the exact active course population supplied to the scorer.
    metric: Literal['cosine', 'weighted_jaccard', 'tanimoto'] = 'cosine'
    use_idf: bool = False
    # Metric shape and input filtering control which associations contribute to
    # every vector and how strongly confident detections dominate accumulation.
    alpha: float = Field(default=1.5, gt=0, allow_inf_nan=False)
    min_concept_score: float = Field(default=0.1, ge=0, allow_inf_nan=False)
    min_shared_concepts: int = Field(default=4, ge=1)
    min_similarity: float = Field(default=0.1, ge=0, le=1, allow_inf_nan=False)
    top_n: int | None = Field(default=50, gt=0)

# Preserve both aggregation and normalization evidence for side-by-side SQL and
# Rust comparisons. Source and target identifiers describe scoring orientation;
# persistence canonicalizes their lexical order for undirected matrix rows.
#==================#
# Class Definition #
#==================#
class CoursePairScore(BaseModel):
    """One exact powered-cosine result and the values needed to audit it."""

    # Oriented endpoints and their aggregation evidence precede the complete-vector
    # norms and final score so every result explains its own normalization.
    from_object_id: str
    to_object_id: str
    raw_score: float = Field(ge=0, allow_inf_nan=False)
    n_shared_concepts: int = Field(ge=1)
    from_norm: float = Field(gt=0, allow_inf_nan=False)
    to_norm: float = Field(gt=0, allow_inf_nan=False)
    # Weight sums additionally document the union denominator of weighted
    # Jaccard; optional defaults keep focused unit fixtures lightweight.
    from_weight_sum: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    to_weight_sum: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    score: float = Field(ge=0, allow_inf_nan=False)

# Summarize work performed independently from persistence side effects so eval
# and print runs can report candidate output without pretending it was committed.
#==================#
# Class Definition #
#==================#
class RustScoresMatrixStats(BaseModel):
    """Input, candidate-output, and transactionally persisted row counts."""

    # Candidate and persisted counts may differ after orientation deduplication,
    # and remain separate for non-committing print/eval runs.
    input_associations: int = 0
    ranked_pairs: int = 0
    persisted_pairs: int = 0
