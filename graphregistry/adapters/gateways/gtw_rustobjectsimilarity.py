# graphregistry/adapters/gateways/gtw_rustobjectsimilarity.py
# Adapt the optional course_similarity_rust native module to the application
# scoring port. This boundary namespaces and groups typed domain rows, streams
# prepared-index batches as typed results, and never substitutes Python output.
from __future__ import annotations
from collections import defaultdict
from collections.abc import Callable, Iterator
from importlib import import_module
from math import log, sqrt
from typing import Any
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, PoweredCosineParams

# Native scores use one fixed tuple layout for both materialized and batched calls.
NativeScoreRow = tuple[str, str, float, int, float, float, float, float, float]

# Grouping, typed filtering, and tuple conversion stay in Python while indexing,
# sparse accumulation, normalization, and candidate ranking belong to the extension.
# Cross-type requests apply their final target-only top-N limit after native ranking.
# Batch size limits result/native-conversion peaks, not the complete prepared index.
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

    # Internal Method: Encode one typed object ID as an opaque native string.
    # Prefixing the type length makes every (type, ID) pair uniquely reversible,
    # while a shared type prefix preserves raw-ID lexical order within one type.
    @staticmethod
    def _native_object_id(object_type: str, object_id: str) -> str:
        return f'{len(object_type)}:{object_type}:{object_id}'

    # Internal Method: Build stable native vectors from only the requested source
    # and target types, retaining explicit sources as empty vectors when necessary.
    # Return native source selection and a reverse lookup alongside the payload so
    # equal raw IDs in different types cannot collide or lose their endpoint types.
    def _payload(
        self,
        associations: list[CourseConceptScore],
        source_object_ids: tuple[str, ...] | None,
        source_object_type: str = 'Course',
        target_object_type: str = 'Course',
    ) -> tuple[
        list[tuple[str, list[tuple[str, float]]]],
        list[str],
        dict[str, tuple[str, str]],
    ]:
        # Ignore unrelated populations before duplicate detection and group relevant
        # associations by both type and ID, keeping repeated concepts distinguishable.
        included_object_types = {source_object_type, target_object_type}
        grouped: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
        for association in associations:
            if association.object_type not in included_object_types:
                continue
            object_key = (association.object_type, association.object_id)
            if association.concept_id in grouped[object_key]:
                raise ValueError(
                    f"Duplicate {association.object_type}-concept association: "
                    f"{association.object_id}/{association.concept_id}"
                )
            grouped[object_key][association.concept_id] = association.score

        # Resolve explicit IDs only in the requested source type, including valid
        # empty sources that native zero-norm handling must turn into no pairs.
        if source_object_ids is not None:
            for source_object_id in source_object_ids:
                grouped.setdefault((source_object_type, source_object_id), {})

        # Sort typed objects and their concepts before crossing PyO3, and retain the
        # one-to-one native-to-domain mapping needed to reconstruct every result.
        payload = []
        native_object_keys = {}
        for object_key, concepts in sorted(grouped.items()):
            native_object_id = self._native_object_id(*object_key)
            native_object_keys[native_object_id] = object_key
            payload.append((native_object_id, sorted(concepts.items())))

        # An unrestricted source selection means all loaded objects of the source
        # type only. Explicit selections retain their order and any repeated IDs.
        if source_object_ids is None:
            native_source_ids = [
                native_object_id
                for native_object_id, (object_type, _object_id) in native_object_keys.items()
                if object_type == source_object_type
            ]
        else:
            native_source_ids = [
                self._native_object_id(source_object_type, source_object_id)
                for source_object_id in source_object_ids
            ]
        return payload, native_source_ids, native_object_keys

    # Internal Method: Filter each native source ranking to requested cross-type
    # targets before applying its top-N limit. Iterating supplied source IDs keeps
    # deterministic native source order without allowing other types to take slots.
    @staticmethod
    def _cross_type_rows(
        rows: list[NativeScoreRow],
        native_source_ids: list[str],
        native_object_keys: dict[str, tuple[str, str]],
        source_object_type: str,
        target_object_type: str,
        top_n: int | None,
    ) -> list[NativeScoreRow]:
        # Retain only canonical source-to-target candidates, grouped solely within
        # the current native result scope so later batches cannot consume this top-N.
        candidates_by_source = defaultdict(list)
        for row in rows:
            if (native_object_keys[row[0]][0] == source_object_type
                    and native_object_keys[row[1]][0] == target_object_type):
                candidates_by_source[row[0]].append(row)
        return [
            row
            for native_source_id in native_source_ids
            for row in candidates_by_source[native_source_id][:top_n]
        ]

    # Internal Method: Restore both typed endpoint keys while preserving native
    # ordering and all numeric evidence in newly constructed domain result rows.
    @staticmethod
    def _domain_pairs(
        rows: list[NativeScoreRow],
        native_object_keys: dict[str, tuple[str, str]],
    ) -> list[CoursePairScore]:
        # Convert only the supplied batch; no module-level or gateway result cache
        # accumulates objects after the caller has consumed a returned list.
        pairs = []
        for row in rows:
            from_object_type, from_object_id = native_object_keys[row[0]]
            to_object_type, to_object_id = native_object_keys[row[1]]
            pairs.append(CoursePairScore(
                from_object_type  = from_object_type,
                from_object_id    = from_object_id,
                to_object_type    = to_object_type,
                to_object_id      = to_object_id,
                raw_score         = row[2],
                n_shared_concepts = row[3],
                from_norm         = row[4],
                to_norm           = row[5],
                from_weight_sum   = row[6],
                to_weight_sum     = row[7],
                score             = row[8],
            ))
        return pairs

    # Public Method: Invoke the exact native scorer for a typed object pair and
    # translate all nine returned components back to their actual domain endpoints.
    # Existing three-argument calls retain Course-to-Course behavior by default.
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
        # Validate display policy before importing native code or preparing any vectors.
        # The interactive bar remains the default; lines emit only cumulative deciles.
        if progress_mode not in ('bar', 'lines'):
            raise ValueError("progress_mode must be either 'bar' or 'lines'")
        if self._module is None:
            self._module = self._module_loader()
        payload, native_source_ids, native_object_keys = self._payload(
            associations,
            source_object_ids,
            source_object_type = source_object_type,
            target_object_type = target_object_type,
        )

        # Preserve native lexical deduplication for same-type full unbounded scoring.
        # Cross-type full scoring passes directed sources explicitly, preventing
        # namespaced lexical order from discarding valid source-to-target candidates.
        native_source_selection = (
            None
            if source_object_ids is None and source_object_type == target_object_type
            else native_source_ids
        )
        native_top_n = params.top_n if source_object_type == target_object_type else None
        rows = self._module.score_objects(
            payload,
            native_source_selection,
            alpha               = params.alpha,
            progress_label      = f'{source_object_type}-to-{target_object_type}',
            min_shared_concepts = params.min_shared_concepts,
            min_similarity      = params.min_similarity,
            top_n               = native_top_n,
            metric              = params.metric,
            use_idf             = params.use_idf,
            progress_mode       = progress_mode,
        )

        # Native candidates include every vector needed for source calculations. For
        # cross-type requests, discard other endpoint populations before applying
        # top-N in Python so same-type candidates cannot consume target-type slots.
        if source_object_type != target_object_type:
            rows = self._cross_type_rows(
                rows,
                native_source_ids,
                native_object_keys,
                source_object_type,
                target_object_type,
                params.top_n,
            )

        # Restore only the materialized legacy result through the shared converter.
        return self._domain_pairs(rows, native_object_keys)

    # Public Method: Prepare one native index and yield converted results for at most
    # batch_size sources per iteration. The index remains complete in memory; only
    # native result rows, Python domain objects, and per-batch persistence peak lower.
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
        # Reject invalid iteration policy before importing native code or preparing
        # vectors. The default is the interactive bar; lines provide plain nohup logs.
        if progress_mode not in ('bar', 'lines'):
            raise ValueError("progress_mode must be either 'bar' or 'lines'")
        if batch_size <= 0:
            raise ValueError('batch_size must be greater than zero')
        if self._module is None:
            self._module = self._module_loader()
        payload, native_source_ids, native_object_keys = self._payload(
            associations,
            source_object_ids,
            source_object_type = source_object_type,
            target_object_type = target_object_type,
        )

        # Match legacy source selection and cross-type native ranking exactly. The
        # native object is constructed once, so payload grouping and IDF/index
        # preparation cannot be repeated by subsequent calls to its __next__ method.
        native_source_selection = (
            None
            if source_object_ids is None and source_object_type == target_object_type
            else native_source_ids
        )
        native_top_n = params.top_n if source_object_type == target_object_type else None
        # Construct the target index once. Bar mode delegates interactive display to
        # Indicatif, while line mode starts its one global 0% milestone immediately.
        batches = self._module.ObjectScoreBatchIterator(
            payload,
            native_source_selection,
            alpha               = params.alpha,
            progress_label      = f'{source_object_type}-to-{target_object_type}',
            min_shared_concepts = params.min_shared_concepts,
            min_similarity      = params.min_similarity,
            top_n               = native_top_n,
            metric              = params.metric,
            use_idf             = params.use_idf,
            batch_size          = batch_size,
            progress_mode       = progress_mode,
        )
        # The native iterator now owns its prepared vectors and postings, so retaining
        # the duplicated Python payload for the rest of the run would waste corpus RAM.
        del payload

        # Native resolves repeated source IDs to their first occurrence. Tracking that
        # ordered selection lets cross-type top-N use only this batch's source slices,
        # even when a batch has no pairs and therefore carries no source IDs in rows.
        native_batch_sources = list(dict.fromkeys(native_source_ids))
        source_offset = 0
        while True:
            rows = batches.__next__()
            if rows is None:
                break
            if source_object_type != target_object_type:
                batch_sources = native_batch_sources[source_offset:source_offset + batch_size]
                source_offset += len(batch_sources)
                rows = self._cross_type_rows(
                    rows,
                    batch_sources,
                    native_object_keys,
                    source_object_type,
                    target_object_type,
                    params.top_n,
                )
            # Convert just this source batch and release its raw native tuples before
            # the consumer persists Pydantic rows, avoiding a second retained result list.
            pairs = self._domain_pairs(rows, native_object_keys)
            del rows
            # An empty list represents completed sources and is yielded deliberately;
            # only native None terminates the stream without another domain batch.
            yield pairs

# Reuse the explicit arithmetic reference once per iterator, then expose its rows
# by source-batch boundaries. This small test double intentionally materializes
# tiny fixtures; unlike production it does not demonstrate bounded native memory.
#==================#
# Class Definition #
#==================#
class PythonReferenceBatchIterator:

    # Public Method: Calculate reference rows once while retaining the unique native
    # source selection and cursor needed to reproduce prepared-index batch semantics.
    def __init__(
        self,
        objects: list[tuple[str, list[tuple[str, float]]]],
        source_ids: list[str] | None = None,
        alpha: float = 1.0,
        min_shared_concepts: int = 1,
        min_similarity: float = 0.0,
        top_n: int | None = None,
        metric: str = 'cosine',
        use_idf: bool = False,
        progress_label: str = 'objects',
        batch_size: int = 128,
        progress_mode: str = 'bar',
    ) -> None:
        # Match native argument validation even though this arithmetic reference does
        # not draw progress itself. A nonpositive batch would strand the source cursor.
        if progress_mode not in ('bar', 'lines'):
            raise ValueError("progress_mode must be either 'bar' or 'lines'")
        if batch_size <= 0:
            raise ValueError('batch_size must be greater than zero')
        self._source_ids = (
            list(dict.fromkeys(source_ids))
            if source_ids is not None
            else [object_id for object_id, _concepts in objects]
        )
        self._batch_size = batch_size
        self._position = 0

        # Scoring with the coalesced selection matches native duplicate handling and
        # also validates every requested identifier before yielding any batch.
        native_source_ids = self._source_ids if source_ids is not None else None
        self._rows = PythonReferenceNativeModule.score_objects(
            objects,
            native_source_ids,
            alpha,
            min_shared_concepts,
            min_similarity,
            top_n,
            metric,
            use_idf,
            progress_label,
            progress_mode,
        )

    # Public Method: Return rows only for the next source slice, preserving empty
    # source batches as empty lists and using None exclusively after exhaustion.
    def __next__(self) -> list[NativeScoreRow] | None:
        # The final source position remains stable under repeated completion calls.
        if self._position == len(self._source_ids):
            return None
        batch_end = min(self._position + self._batch_size, len(self._source_ids))
        batch_sources = set(self._source_ids[self._position:batch_end])
        self._position = batch_end
        return [row for row in self._rows if row[0] in batch_sources]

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
    def score_objects(
        objects: list[tuple[str, list[tuple[str, float]]]],
        source_ids: list[str] | None = None,
        alpha: float = 1.0,
        min_shared_concepts: int = 1,
        min_similarity: float = 0.0,
        top_n: int | None = None,
        metric: str = 'cosine',
        use_idf: bool = False,
        progress_label: str = 'objects',
        progress_mode: str = 'bar',
    ) -> list[tuple[str, str, float, int, float, float, float, float, float]]:
        # Display metadata is irrelevant to this explicit arithmetic reference, but
        # its accepted values remain aligned with the native calling contract.
        if progress_mode not in ('bar', 'lines'):
            raise ValueError("progress_mode must be either 'bar' or 'lines'")
        del progress_label
        metric = metric.replace('-', '_')
        if metric not in ('cosine', 'weighted_jaccard', 'tanimoto'):
            raise ValueError(f"Unknown similarity metric: {metric}")
        document_frequencies: dict[str, int] = {}
        for _object_id, concepts in objects:
            for concept_id, _score in concepts:
                document_frequencies[concept_id] = document_frequencies.get(concept_id, 0) + 1
        idf = {
            concept_id: log((len(objects) + 1) / (frequency + 1)) if use_idf else 1.0
            for concept_id, frequency in document_frequencies.items()
        }
        vectors = {
            object_id: {
                concept_id: (score ** alpha) * idf[concept_id]
                for concept_id, score in concepts
            }
            for object_id, concepts in objects
        }
        norms = {
            object_id: sqrt(sum(weight * weight for weight in concepts.values()))
            for object_id, concepts in vectors.items()
        }
        weight_sums = {
            object_id: sum(concepts.values())
            for object_id, concepts in vectors.items()
        }
        selected = source_ids if source_ids is not None else [object_id for object_id, _ in objects]
        unknown = set(selected).difference(vectors)
        if unknown:
            raise ValueError(f"Unknown source object IDs: {sorted(unknown)}")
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

    # Keep legacy direct score_courses calls and expose the matching constructor
    # used by streaming gateway tests without selecting either reference in production.
    score_courses = score_objects
    ObjectScoreBatchIterator = PythonReferenceBatchIterator
