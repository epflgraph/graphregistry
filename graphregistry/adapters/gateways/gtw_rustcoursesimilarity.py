# graphregistry/adapters/gateways/gtw_rustcoursesimilarity.py
# Adapt the optional course_similarity_rust native module to the application
# scoring port. This boundary groups domain rows deterministically and validates
# native tuples; it never silently substitutes Python output for a _RUST table.
from __future__ import annotations
from collections import defaultdict
from collections.abc import Callable
from importlib import import_module
from math import log, sqrt
from typing import Any
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, PoweredCosineParams

# Grouping and tuple conversion stay in Python while indexing, sparse overlap
# accumulation, normalization, ranking, and parallelism belong to the extension.
#==================#
# Class Definition #
#==================#
class RustCourseSimilarityGateway:

    # Public Method: Accept an optional native-module loader for tests; production
    # imports lazily so ordinary GraphRegistry commands do not require Rust.
    def __init__(self, module_loader: Callable[[], Any] | None = None) -> None:
        self._module_loader = module_loader or self._load_native_module
        self._module = None

    # Internal Method: Import the explicitly built extension or fail with a build
    # instruction, ensuring the Python reference can never mislabel its output.
    @staticmethod
    def _load_native_module() -> Any:
        try:
            return import_module("course_similarity_rust")
        except ImportError as exc:
            raise RuntimeError(
                "The course_similarity_rust extension is not installed. Build it with "
                "`maturin develop --release --features extension-module "
                "--manifest-path rust/course_similarity/Cargo.toml` "
                "in a Rust-enabled Python environment."
            ) from exc

    # Internal Method: Sort grouped courses and concepts before crossing PyO3 so
    # fixed inputs have stable ordering. Catalog-validated focused sources remain
    # present as empty vectors so their old pairs can be cleared by publication.
    def _payload(
        self,
        associations: list[CourseConceptScore],
        source_object_ids: tuple[str, ...] | None,
    ) -> list[tuple[str, list[tuple[str, float]]]]:
        grouped: dict[str, dict[str, float]] = defaultdict(dict)
        for association in associations:
            if association.concept_id in grouped[association.object_id]:
                raise ValueError(
                    f"Duplicate Course-concept association: {association.object_id}/{association.concept_id}"
                )
            grouped[association.object_id][association.concept_id] = association.score
        if source_object_ids is not None:
            for source_object_id in source_object_ids:
                grouped.setdefault(source_object_id, {})
        return [
            (object_id, sorted(concepts.items()))
            for object_id, concepts in sorted(grouped.items())
        ]

    # Public Method: Invoke the exact native scorer, translate all nine returned
    # components into domain models, and leave source restriction semantics alone.
    def score_courses(
        self,
        associations: list[CourseConceptScore],
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
    ) -> list[CoursePairScore]:
        if self._module is None:
            self._module = self._module_loader()
        rows = self._module.score_courses(
            self._payload(associations, source_object_ids),
            None if source_object_ids is None else list(source_object_ids),
            alpha               = params.alpha,
            min_shared_concepts = params.min_shared_concepts,
            min_similarity      = params.min_similarity,
            top_n               = params.top_n,
            metric              = params.metric,
            use_idf             = params.use_idf,
        )
        return [
            CoursePairScore(
                from_object_id    = row[0],
                to_object_id      = row[1],
                raw_score         = row[2],
                n_shared_concepts = row[3],
                from_norm         = row[4],
                to_norm           = row[5],
                from_weight_sum   = row[6],
                to_weight_sum     = row[7],
                score             = row[8],
            )
            for row in rows
        ]

# Provide a straightforward reference implementation solely for unit tests of
# the adapter contract. Production construction never chooses this class.
#==================#
# Class Definition #
#==================#
class PythonReferenceNativeModule:

    # Public Method: Reproduce all native formulas with explicit pair enumeration
    # so tests can verify metric-specific numerators, union denominators, optional
    # corpus frequency weighting, ranking, and domain tuple mapping independently.
    @staticmethod
    def score_courses(
        courses: list[tuple[str, list[tuple[str, float]]]],
        source_ids: list[str] | None = None,
        alpha: float = 1.0,
        min_shared_concepts: int = 1,
        min_similarity: float = 0.0,
        top_n: int | None = None,
        metric: str = 'cosine',
        use_idf: bool = False,
    ) -> list[tuple[str, str, float, int, float, float, float, float, float]]:
        metric = metric.replace('-', '_')
        if metric not in ('cosine', 'weighted_jaccard', 'tanimoto'):
            raise ValueError(f"Unknown similarity metric: {metric}")
        document_frequencies: dict[str, int] = {}
        for _course_id, concepts in courses:
            for concept_id, _score in concepts:
                document_frequencies[concept_id] = document_frequencies.get(concept_id, 0) + 1
        idf = {
            concept_id: log((len(courses) + 1) / (frequency + 1)) if use_idf else 1.0
            for concept_id, frequency in document_frequencies.items()
        }
        vectors = {
            course_id: {
                concept_id: (score ** alpha) * idf[concept_id]
                for concept_id, score in concepts
            }
            for course_id, concepts in courses
        }
        norms = {
            course_id: sqrt(sum(weight * weight for weight in concepts.values()))
            for course_id, concepts in vectors.items()
        }
        weight_sums = {
            course_id: sum(concepts.values())
            for course_id, concepts in vectors.items()
        }
        selected = source_ids if source_ids is not None else [course_id for course_id, _ in courses]
        unknown = set(selected).difference(vectors)
        if unknown:
            raise ValueError(f"Unknown source course IDs: {sorted(unknown)}")
        full_unbounded = source_ids is None and top_n is None
        results = []
        for from_id in selected:
            candidates = []
            for to_id in vectors:
                if from_id == to_id or norms[from_id] == 0 or norms[to_id] == 0:
                    continue
                if full_unbounded and from_id >= to_id:
                    continue
                shared = vectors[from_id].keys() & vectors[to_id].keys()
                if len(shared) < min_shared_concepts:
                    continue
                if metric == 'weighted_jaccard':
                    raw_score = sum(min(vectors[from_id][c], vectors[to_id][c]) for c in shared)
                    denominator = weight_sums[from_id] + weight_sums[to_id] - raw_score
                else:
                    raw_score = sum(vectors[from_id][c] * vectors[to_id][c] for c in shared)
                    denominator = norms[from_id] * norms[to_id]
                    if metric == 'tanimoto':
                        denominator = norms[from_id] ** 2 + norms[to_id] ** 2 - raw_score
                if denominator <= 0:
                    continue
                score = raw_score / denominator
                if score >= min_similarity:
                    candidates.append((to_id, raw_score, len(shared), score))
            candidates.sort(key=lambda row: (-row[3], row[0]))
            if top_n is not None:
                candidates = candidates[:top_n]
            results.extend(
                (
                    from_id, to_id, raw_score, shared_count,
                    norms[from_id], norms[to_id], weight_sums[from_id], weight_sums[to_id], score,
                )
                for to_id, raw_score, shared_count, score in candidates
            )
        return results
