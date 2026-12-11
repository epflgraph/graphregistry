# graphregistry/application/operations/ops_rustscoresmatrix.py
# Orchestrate native scoring for canonical object-type pairs without retaining a
# complete result matrix. A run loads one active association snapshot, streams
# deterministic source batches, optionally transacts each _RUST publication, and
# supports typed pending sources in either canonical or reverse orientation.
from __future__ import annotations
from collections.abc import Mapping
from loguru import logger as sysmsg
from graphregistry.application.ports.gateways.prt_objectsimilarity import CourseSimilarityScorer
from graphregistry.application.ports.repositories.prt_rustscoresmatrix import RustScoresMatrixRepository
from graphregistry.domain.models.pipeline.mdl_scores import CoursePairScore, PoweredCosineParams, RustScoresMatrixStats
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair
from graphregistry.domain.types import ActionSet

# A typed repository and scorer collaborate through narrow ports so application
# orchestration remains independent of native extension loading, matrix-domain
# routing, and transactions. The original Course,Course method is a compatibility
# wrapper over precisely the same generic operation used by other type pairs.
#==================#
# Class Definition #
#==================#
class RustScoresMatrixOperations:

    # Public Method: Capture persistence and scoring capabilities plus the maximum
    # number of sources scored per batch plus one immutable corpus execution policy.
    # Disk runs require their validated cache root now, before any extraction begins;
    # the batch limit bounds result rows and publication size, not corpus index size.
    def __init__(
        self,
        repository: RustScoresMatrixRepository,
        scorer: CourseSimilarityScorer,
        source_batch_size: int = 128,
        progress_mode: str = 'bar',
        execution_backend: str = 'in_memory',
        disk_cache_root: str | None = None,
        disk_cleanup_completed: bool = False,
    ) -> None:
        # Validate inexpensive execution options before a caller can initiate snapshot
        # extraction. Interactive bars remain the default; lines are real ordered
        # cumulative milestones, not an estimate or a terminal-redraw alternative.
        if source_batch_size <= 0:
            raise ValueError('source_batch_size must be greater than zero')
        if progress_mode not in ('bar', 'lines'):
            raise ValueError("progress_mode must be either 'bar' or 'lines'")
        if execution_backend not in ('in_memory', 'disk_backed'):
            raise ValueError('execution_backend must be either in_memory or disk_backed')
        if execution_backend == 'disk_backed' and (disk_cache_root is None or not disk_cache_root.strip()):
            raise ValueError('disk_cache_root is required for disk_backed execution')
        if not isinstance(disk_cleanup_completed, bool):
            raise ValueError('disk_cleanup_completed must be a boolean')
        self.repository = repository
        self.scorer = scorer
        self.source_batch_size = source_batch_size
        self.progress_mode = progress_mode
        self.execution_backend = execution_backend
        self.disk_cache_root = disk_cache_root
        self.disk_cleanup_completed = disk_cleanup_completed

    # Public Method: Preserve established Course-to-Course callers by constructing
    # its canonical family and delegating to the generic typed operation.
    def update_course_course(
        self,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None = None,
        actions: ActionSet = ('commit',),
    ) -> RustScoresMatrixStats:
        return self.update_object_pair(
            EdgeTypePair(from_object_type='Course', to_object_type='Course'),
            params            = params,
            source_object_ids = source_object_ids,
            actions           = actions,
        )

    # Internal Method: Swap reverse-oriented cross-type native rows into their
    # canonical endpoint orientation before publication. IDs, types, norms, and
    # optional weight sums move together; already canonical fake or native rows
    # pass through unchanged so canonicalization is idempotent.
    @staticmethod
    def _canonicalize_reverse_pair(
        pair: CoursePairScore,
        canonical: EdgeTypePair,
    ) -> CoursePairScore:
        # Only an actual reverse cross-type orientation needs transformation; a
        # same-type pair retains the repository's lexical canonicalization policy.
        if canonical.from_object_type == canonical.to_object_type:
            return pair
        if (
            pair.from_object_type != canonical.to_object_type
            or pair.to_object_type != canonical.from_object_type
        ):
            return pair
        return pair.model_copy(update={
            'from_object_type' : pair.to_object_type,
            'from_object_id'   : pair.to_object_id,
            'to_object_type'   : pair.from_object_type,
            'to_object_id'     : pair.from_object_id,
            'from_norm'        : pair.to_norm,
            'to_norm'          : pair.from_norm,
            'from_weight_sum'  : pair.to_weight_sum,
            'to_weight_sum'    : pair.from_weight_sum,
        })

    # Public Method: Extract both canonical endpoint vectors once, then calculate
    # either a manual source selection or typed pending-source directions. Pending
    # reverse sources are scored against the complete opposite population and swapped
    # back before publication; shared invalidation covers every affected endpoint.
    # Omitting pending_sources_by_type preserves the original full/manual semantics.
    def update_object_pair(
        self,
        type_pair: EdgeTypePair,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None = None,
        actions: ActionSet = ('commit',),
        pending_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> RustScoresMatrixStats:
        # Preserve the established no-action contract before canonicalization or data
        # access, so an accidental empty request cannot initiate a full type snapshot.
        if len(actions) == 0:
            sysmsg.warning("No actions specified. Supported actions are: 'print', 'eval', 'commit'.")
            return RustScoresMatrixStats()
        canonical = type_pair.canonical_order

        # Restrict pending input to this pair's actual endpoint types. Empty typed
        # snapshots are a true no-op: they must not validate, load vectors, import the
        # native module, score, or tombstone existing results. Unrelated map entries
        # cannot turn this pair into work, and dual source selectors are ambiguous.
        pending = None
        if pending_sources_by_type is not None:
            if source_object_ids is not None:
                raise ValueError('Use either source_object_ids or pending_sources_by_type, not both')
            pending = {
                object_type: tuple(pending_sources_by_type.get(object_type, ()))
                for object_type in dict.fromkeys(canonical.as_tuple)
            }
            if not any(pending.values()):
                return RustScoresMatrixStats()

            # Reject every nonexistent or deleted pending ID against its authoritative
            # type catalog before loading a corpus or beginning either scoring direction.
            for object_type, object_ids in pending.items():
                if object_ids:
                    self.repository.validate_object_sources(
                        source_object_type = object_type,
                        source_object_ids  = object_ids,
                        actions            = actions,
                    )

        # All relevant orientations reuse this one complete association snapshot.
        # Disk descriptors additionally share one prepared index; memory preparation
        # retains its established per-direction behavior for backward compatibility.
        if self.execution_backend == 'in_memory':
            associations = self.repository.load_object_scores(
                type_pair         = canonical,
                min_concept_score = params.min_concept_score,
                actions           = actions,
            )
        else:
            requested_sources = pending
            if requested_sources is None and source_object_ids is not None:
                requested_sources = {canonical.from_object_type: source_object_ids}
            associations = self.repository.export_object_scores(
                type_pair                 = canonical,
                min_concept_score         = params.min_concept_score,
                cache_root                = self.disk_cache_root,
                actions                   = actions,
                requested_sources_by_type = requested_sources,
            )

        # Complete snapshots become eligible for explicitly requested disposal only
        # after scoring and every publication outcome is known. Export failures never
        # enter this block, leaving incomplete run directories untouched for diagnosis.
        try:
            return self._score_loaded_pair(
                associations      = associations,
                canonical         = canonical,
                params            = params,
                source_object_ids = source_object_ids,
                actions           = actions,
                pending           = pending,
            )
        finally:
            if self.execution_backend == 'disk_backed' and self.disk_cleanup_completed:
                try:
                    self.repository.dispose_object_scores_corpus(associations)
                except Exception as cleanup_error:
                    # Cleanup diagnostics must not replace either the computed result or
                    # an active scoring/publication exception already leaving this frame.
                    sysmsg.warning(
                        f"Could not dispose completed scoring corpus {associations.manifest_path}: "
                        f"{cleanup_error}"
                    )

    # Internal Method: Validate manual sources, score each pending direction, and
    # publish its batches. The caller owns corpus acquisition and any final disposal,
    # keeping this method independent of filesystem policy and partial export cleanup.
    def _score_loaded_pair(
        self,
        associations,
        canonical: EdgeTypePair,
        params: PoweredCosineParams,
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet,
        pending: Mapping[str, tuple[str, ...]] | None,
    ) -> RustScoresMatrixStats:
        # Manual callers retain their original canonical source validation after the
        # snapshot read. Full runs infer the source population inside the typed gateway.
        if pending is None and source_object_ids is not None:
            self.repository.validate_object_sources(
                source_object_type = canonical.from_object_type,
                source_object_ids  = source_object_ids,
                actions            = actions,
            )

        # Build only nonempty requested directions. Same-type families run once, while
        # cross-type families run canonical A-to-B and reverse B-to-A serially so each
        # typed expiry population receives complete targets of the other type.
        if pending is None:
            directions = [(
                canonical.from_object_type,
                canonical.to_object_type,
                source_object_ids,
                False,
            )]
        elif canonical.from_object_type == canonical.to_object_type:
            directions = [(
                canonical.from_object_type,
                canonical.to_object_type,
                pending[canonical.from_object_type],
                False,
            )]
        else:
            directions = []
            canonical_ids = pending[canonical.from_object_type]
            reverse_ids = pending[canonical.to_object_type]
            if canonical_ids:
                directions.append((
                    canonical.from_object_type,
                    canonical.to_object_type,
                    canonical_ids,
                    False,
                ))
            if reverse_ids:
                directions.append((
                    canonical.to_object_type,
                    canonical.from_object_type,
                    reverse_ids,
                    True,
                ))

        # The first committed publication across both directions invalidates the union
        # of typed pending endpoints. Later opposite-direction rows only upsert, even
        # when the first direction yielded an empty batch or no native batches at all.
        input_associations = (
            len(associations)
            if self.execution_backend == 'in_memory'
            else associations.association_count
        )
        stats = RustScoresMatrixStats(input_associations=input_associations)
        invalidate = True
        last_source_ids = source_object_ids
        for source_type, target_type, direction_source_ids, reverse in directions:
            last_source_ids = direction_source_ids
            batches = self.scorer.score_object_batches(
                associations            = associations,
                params                  = params,
                source_object_ids       = direction_source_ids,
                batch_size              = self.source_batch_size,
                source_object_type      = source_type,
                target_object_type      = target_type,
                progress_mode           = self.progress_mode,
                pending_sources_by_type = pending,
            )
            for pairs in batches:
                if reverse:
                    pairs = [
                        self._canonicalize_reverse_pair(pair, canonical)
                        for pair in pairs
                    ]
                stats.ranked_pairs += len(pairs)
                if 'commit' in actions:
                    publication = {
                        'pairs'             : pairs,
                        'type_pair'         : canonical,
                        'source_object_ids' : direction_source_ids,
                        'actions'           : actions,
                        'invalidate'        : invalidate,
                    }
                    if pending is not None:
                        publication['pending_sources_by_type'] = pending
                    stats.persisted_pairs += self.repository.publish_object_pairs(**publication)
                    invalidate = False

        # A nonempty selection with no native batches still needs one empty publication
        # to tombstone old affected rows. In pending mode this also guarantees that a
        # first empty direction invalidates the combined scope before later fresh rows.
        if 'commit' in actions and invalidate:
            publication = {
                'pairs'             : [],
                'type_pair'         : canonical,
                'source_object_ids' : last_source_ids,
                'actions'           : actions,
                'invalidate'        : True,
            }
            if pending is not None:
                publication['pending_sources_by_type'] = pending
            self.repository.publish_object_pairs(**publication)

        # Print/eval modes calculate real candidates while accurately reporting that
        # no cache mutation has happened; mixed commit actions report actual totals.
        if 'print' in actions or 'eval' in actions:
            sysmsg.info(
                f"Rust {canonical.from_object_type}-to-{canonical.to_object_type}: "
                f"{stats.input_associations} associations, {stats.ranked_pairs} ranked pairs, "
                f"{stats.persisted_pairs} persisted pairs."
            )
        return stats
