# graphregistry/adapters/gateways/gtw_configuredobjectsimilarity.py
# Route semantic pair scoring through an immutable in-memory or disk-backed policy.
# The disk adapter prepares a fresh SQLite corpus once per snapshot and weighting
# policy, then streams typed source batches without materializing Python associations.
from __future__ import annotations
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any
import json
import struct
from graphregistry.adapters.gateways.gtw_rustobjectsimilarity import NativeScoreRow, RustCourseSimilarityGateway
from graphregistry.domain.models.pipeline.mdl_scores import (
    CoursePairScore,
    DiskScoreCorpus,
    PoweredCosineParams,
    ScoreCorpus,
)

# Consume a complete exported corpus through native SQLite prep and bounded source
# scoring. Preparation failures propagate without substituting the in-memory engine;
# only successful native indexes are remembered for reverse-direction reuse.
#==================#
# Class Definition #
#==================#
class RustDiskObjectSimilarityGateway(RustCourseSimilarityGateway):

    # Public Method: Retain the native loader and per-gateway preparation records.
    # The loader remains lazy so merely selecting disk execution performs no I/O.
    def __init__(self, module_loader: Callable[[], Any] | None = None) -> None:
        super().__init__(module_loader=module_loader)
        self._prepared_indexes: dict[tuple[str, int, bool], str] = {}

    # Internal Method: Verify the small atomic export manifest against the descriptor.
    # Native preparation still hashes the large JSONL body; this check rejects stale
    # path/policy substitution before an expensive native build begins.
    @staticmethod
    def _validate_manifest(corpus: DiskScoreCorpus) -> None:
        manifest_path = Path(corpus.manifest_path)
        with manifest_path.open(encoding='utf-8') as source:
            manifest = json.load(source)
        expected = {
            'schema_version'    : corpus.schema_version,
            'state'             : 'complete',
            'snapshot_id'       : corpus.snapshot_id,
            'association_count' : corpus.association_count,
            'object_types'      : list(corpus.object_types),
            'requested_objects' : [list(item) for item in corpus.requested_objects],
            'min_concept_score' : corpus.min_concept_score,
            'file'              : Path(corpus.file_path).name,
            'content_sha256'    : corpus.content_sha256,
        }
        if any(manifest.get(key) != value for key, value in expected.items()):
            raise ValueError(f'Disk corpus manifest does not match {corpus.snapshot_id}')

    # Internal Method: Build the index once for one immutable descriptor and weighting
    # policy. Both pending directions share the frozen IDF, norms, and corpus snapshot.
    def _prepare(
        self,
        corpus: DiskScoreCorpus,
        params: PoweredCosineParams,
    ) -> str:
        if self._module is None:
            self._module = self._module_loader()
        alpha_bits = struct.unpack('>Q', struct.pack('>d', params.alpha))[0]
        preparation_key = (corpus.snapshot_id, alpha_bits, params.use_idf)
        if preparation_key in self._prepared_indexes:
            return self._prepared_indexes[preparation_key]
        self._validate_manifest(corpus)

        # Bind the immutable corpus digest, exact IEEE-754 alpha bits, and IDF flag to
        # the filename. Existing paths are reused only through the fully validating
        # native iterator below, and are never overwritten by preparation.
        index_name = (
            f'scores-{corpus.content_sha256[:16]}-{alpha_bits:016x}-'
            f'{int(params.use_idf)}.sqlite3'
        )
        index_path = str(Path(corpus.index_path).parent / index_name)
        if not Path(index_path).exists():
            self._module.prepare_sqlite_score_corpus(
                corpus.file_path,
                index_path,
                snapshot_id                = corpus.snapshot_id,
                object_types               = list(corpus.object_types),
                min_concept_score          = corpus.min_concept_score,
                alpha                      = params.alpha,
                use_idf                    = params.use_idf,
                expected_sha256            = corpus.content_sha256,
                expected_association_count = corpus.association_count,
                requested_objects          = list(corpus.requested_objects),
            )
        self._prepared_indexes[preparation_key] = index_path
        return index_path

    # Internal Method: Decode the collision-safe native key without loading an
    # object-ID mapping table into Python memory.
    @staticmethod
    def _decode_object_id(native_id: str) -> tuple[str, str]:
        length_text, remainder = native_id.split(':', 1)
        type_length = int(length_text)
        object_type = remainder[:type_length]
        if len(object_type) != type_length or remainder[type_length:type_length + 1] != ':':
            raise ValueError(f'Invalid native object identifier {native_id!r}')
        return object_type, remainder[type_length + 1:]

    # Internal Method: Restore typed domain result rows directly from their opaque
    # native identifiers while retaining every numerical evidence component.
    @classmethod
    def _disk_domain_pairs(cls, rows: list[NativeScoreRow]) -> list[CoursePairScore]:
        pairs = []
        for row in rows:
            from_object_type, from_object_id = cls._decode_object_id(row[0])
            to_object_type, to_object_id = cls._decode_object_id(row[1])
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

    # Public Method: Score a descriptor in bounded native source batches. Explicit
    # sources preserve their order and may be valid empty vectors; unrestricted
    # cross-type selection is resolved by SQLite using its stable object index.
    def score_object_batches(
        self,
        associations: DiskScoreCorpus,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        batch_size: int,
        *,
        source_object_type: str = 'Course',
        target_object_type: str = 'Course',
        progress_mode: str = 'bar',
        pending_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> Iterator[list[CoursePairScore]]:
        # Reject wrong adapter inputs and invalid iteration options before native
        # loading or corpus preparation. There is deliberately no list conversion.
        if not isinstance(associations, DiskScoreCorpus):
            raise TypeError('disk_backed scoring requires DiskScoreCorpus')
        if progress_mode not in ('bar', 'lines'):
            raise ValueError("progress_mode must be either 'bar' or 'lines'")
        if batch_size <= 0:
            raise ValueError('batch_size must be greater than zero')
        required_types = {source_object_type, target_object_type}
        if not required_types.issubset(associations.object_types):
            raise ValueError('Disk corpus object types do not match the scoring direction')
        index_path = self._prepare(associations, params)
        if self._module is None:
            raise RuntimeError('native module was not initialized by disk preparation')
        module = self._module
        native_source_ids = None
        if source_object_ids is not None:
            native_source_ids = [
                self._native_object_id(source_object_type, source_object_id)
                for source_object_id in source_object_ids
            ]

        # Directed mode covers focused and cross-type runs. Same-type full unbounded
        # runs retain the established canonical lexical deduplication in native code.
        directed = source_object_ids is not None or source_object_type != target_object_type
        native_top_n = params.top_n
        batches = module.SqliteScoreBatchIterator(
            index_path,
            native_source_ids,
            snapshot_id         = associations.snapshot_id,
            object_types        = list(associations.object_types),
            min_concept_score   = associations.min_concept_score,
            alpha               = params.alpha,
            use_idf             = params.use_idf,
            source_object_type  = source_object_type,
            directed            = directed,
            progress_label      = f'{source_object_type}-to-{target_object_type}',
            min_shared_concepts = params.min_shared_concepts,
            min_similarity      = params.min_similarity,
            top_n               = native_top_n,
            metric              = params.metric,
            batch_size          = batch_size,
            progress_mode       = progress_mode,
            target_object_type  = target_object_type if source_object_type != target_object_type else None,
        )

        # Convert only each source batch. Empty lists remain real progress batches;
        # native None alone ends the stream after the global reporter is finished.
        while True:
            rows = batches.__next__()
            if rows is None:
                break
            pairs = self._disk_domain_pairs(rows)
            del rows
            yield pairs

    # Public Method: Preserve the materializing scorer port for manual disk callers.
    # Production operations prefer batches; this convenience changes no score policy.
    def score_courses(
        self,
        associations: DiskScoreCorpus,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        *,
        source_object_type: str = 'Course',
        target_object_type: str = 'Course',
        progress_mode: str = 'bar',
    ) -> list[CoursePairScore]:
        return [
            pair
            for batch in self.score_object_batches(
                associations,
                params,
                source_object_ids,
                128,
                source_object_type = source_object_type,
                target_object_type = target_object_type,
                progress_mode      = progress_mode,
            )
            for pair in batch
        ]

# Make backend selection immutable for the operation lifetime. Valid list inputs
# always use the untouched in-memory gateway and descriptors always use SQLite;
# selecting a broken disk engine raises rather than silently choosing another path.
#==================#
# Class Definition #
#==================#
class ConfiguredObjectSimilarityGateway:

    # Public Method: Capture the selected backend and independently constructed
    # engines. Tests may inject small fakes through the same explicit boundary.
    def __init__(
        self,
        backend: str,
        memory_scorer: RustCourseSimilarityGateway,
        disk_scorer: RustDiskObjectSimilarityGateway,
    ) -> None:
        if backend not in ('in_memory', 'disk_backed'):
            raise ValueError(f'Unsupported execution backend: {backend}')
        self.backend = backend
        self._memory_scorer = memory_scorer
        self._disk_scorer = disk_scorer

    # Internal Method: Select the implementation solely from immutable policy and
    # enforce its typed corpus input before any native activity starts.
    def _for_corpus(self, associations: ScoreCorpus):
        if self.backend == 'in_memory':
            if not isinstance(associations, list):
                raise TypeError('in_memory scoring requires list[CourseConceptScore]')
            return self._memory_scorer
        if not isinstance(associations, DiskScoreCorpus):
            raise TypeError('disk_backed scoring requires DiskScoreCorpus')
        return self._disk_scorer

    # Public Method: Delegate a materializing call through the selected typed route.
    def score_courses(
        self,
        associations: ScoreCorpus,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        **kwargs,
    ) -> list[CoursePairScore]:
        return self._for_corpus(associations).score_courses(
            associations,
            params,
            source_object_ids,
            **kwargs,
        )

    # Public Method: Delegate bounded scoring without changing source or progress
    # semantics. A disk descriptor never reaches the memory adapter or vice versa.
    def score_object_batches(
        self,
        associations: ScoreCorpus,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        batch_size: int,
        **kwargs,
    ) -> Iterator[list[CoursePairScore]]:
        return self._for_corpus(associations).score_object_batches(
            associations,
            params,
            source_object_ids,
            batch_size,
            **kwargs,
        )
