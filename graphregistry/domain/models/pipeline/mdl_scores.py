# graphregistry/domain/models/pipeline/mdl_scores.py
from __future__ import annotations
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field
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

# Carry one active object-concept association from MySQL into the isolated
# numerical scorer. The default retains the established Course-only inputs while
# allowing the same sparse calculation for explicitly typed object populations.
#==================#
# Class Definition #
#==================#
class CourseConceptScore(BaseModel):
    """Input association consumed by the Rust powered-cosine kernel."""

    # Object and ontology identifiers remain domain strings until the native
    # boundary. Existing course fixtures need no type argument, and conversion to
    # collision-safe native identifiers belongs to the scoring gateway.
    object_type: str = 'Course'
    object_id: str
    concept_id: str
    # Detection confidence remains meaningful input and is exponentiated only
    # inside the numerical calculation.
    score: float = Field(ge=0, allow_inf_nan=False)

# Identify one immutable, complete JSONL association snapshot and the SQLite index
# derived from it. Extraction metadata and a content digest cross every adapter so
# a stale snapshot can never silently feed a different pair or threshold policy.
#==================#
# Class Definition #
#==================#
class DiskScoreCorpus(BaseModel):
    """A bounded-scoring corpus stored in a unique on-disk run directory."""

    # Freeze the descriptor after publication so both scoring directions resolve
    # the same exported rows, extraction policy, and prepared native index.
    model_config = ConfigDict(frozen=True)
    schema_version: Literal[1] = 1
    file_path: str = Field(min_length=1)
    index_path: str = Field(min_length=1)
    manifest_path: str = Field(min_length=1)
    snapshot_id: str = Field(min_length=1)
    content_sha256: str = Field(pattern=r'^[0-9a-f]{64}$')
    association_count: int = Field(ge=0)
    object_types: tuple[str, ...] = Field(min_length=1)
    requested_objects: tuple[tuple[str, str], ...] = ()
    min_concept_score: float = Field(ge=0, allow_inf_nan=False)

# Accept either the established materialized associations or the explicit disk
# descriptor. No adapter needs to infer a desired backend from a string or path.
ScoreCorpus = list[CourseConceptScore] | DiskScoreCorpus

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
    # weights from the exact typed object populations supplied to the scorer.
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
# Rust comparisons. Typed source and target identifiers describe orientation;
# legacy Course defaults keep existing callers and persistence fixtures unchanged.
#==================#
# Class Definition #
#==================#
class CoursePairScore(BaseModel):
    """One exact powered-cosine result and the values needed to audit it."""

    # Oriented endpoints and their aggregation evidence precede the complete-vector
    # norms and final score so every result explains its own normalization. Endpoint
    # types default independently to Course and reflect the actual scored populations.
    from_object_type: str = 'Course'
    from_object_id: str
    to_object_type: str = 'Course'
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
