# graphregistry/adapters/persistence/mysql/repositories/rpo_rustscoresmatrix.py
# Persist native object-type-pair scoring beside, never instead of, the legacy
# matrices. Extraction reads one complete active vector snapshot for a canonical
# pair; each publication call independently transactions its source batch into
# scoped _RUST tables, with invalidation enabled only for the initial batch.
from __future__ import annotations
from collections.abc import Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from time import perf_counter
import json
import os
import re
import shutil
import sqlite3
import tempfile
import uuid
from graphdb.adapters.rendering.rdr_sqlquery import print_sql
from loguru import logger as sysmsg
from sqlalchemy import bindparam, text
from graphregistry.application.ports.repositories.prt_databaseclient import DatabaseClient
from graphregistry.application.ports.repositories.resolvers import SchemaResolver
from graphregistry.common.config import ScoresConfig
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore, DiskScoreCorpus
from graphregistry.domain.models.values.mdl_typepairs import ONTOLOGY_OBJECT_TYPES, EdgeTypePair
from graphregistry.domain.types import ActionSet

# Keep destination names explicit so native experiments cannot overwrite or trigger
# downstream consumers of legacy matrices. The original constants remain aliases of
# the Education tables for existing Course-to-Course callers and tests.
EDUCATION_GBC_RUST_TABLE = "Edges_N_Object_N_Object_T_ScoresMatrix_Education_GBC_RUST"
EDUCATION_AS_RUST_TABLE  = "Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST"
RESEARCH_GBC_RUST_TABLE  = "Edges_N_Object_N_Object_T_ScoresMatrix_Research_GBC_RUST"
RESEARCH_AS_RUST_TABLE   = "Edges_N_Object_N_Object_T_ScoresMatrix_Research_AS_RUST"
ONTOLOGY_GBC_RUST_TABLE  = "Edges_N_Object_N_Object_T_ScoresMatrix_Ontology_GBC_RUST"
ONTOLOGY_AS_RUST_TABLE   = "Edges_N_Object_N_Object_T_ScoresMatrix_Ontology_AS_RUST"
GBC_RUST_TABLE = EDUCATION_GBC_RUST_TABLE
AS_RUST_TABLE  = EDUCATION_AS_RUST_TABLE

# The adapter owns SQL, configuration-driven routing, and transaction mechanics only.
# Numerical score semantics arrive as typed domain results; publication canonicalizes
# same-type undirected endpoints while preserving canonical cross-type orientation.
#==================#
# Class Definition #
#==================#
class MySQLRustScoresMatrixRepository:

    # Public Method: Inject database, schema-resolution, and optional scores-domain
    # configuration ports. Omitting scores configuration retains implicit Education
    # routing; batch size bounds execmany payloads without splitting a transaction.
    def __init__(
        self,
        db: DatabaseClient,
        schema_resolver: SchemaResolver,
        scores_config: ScoresConfig | None = None,
        verbose: bool = False,
        write_batch_size: int = 1000,
    ) -> None:
        # Reject invalid batches before retaining collaborators so no repository can
        # later enter a transaction that is incapable of making insertion progress.
        if write_batch_size <= 0:
            raise ValueError("write_batch_size must be greater than zero")
        self.db = db
        self.schema_resolver = schema_resolver
        self.scores_config = scores_config
        self.verbose = verbose
        self.write_batch_size = write_batch_size

    # Internal Method: Build the one extraction contract shared by list and file
    # producers. Canonical types determine stable bind names, and both paths return
    # only active qualifying rows without imposing a database filesort.
    def _object_score_extraction(
        self,
        type_pair: EdgeTypePair,
        min_concept_score: float,
    ) -> tuple[str, str, str, dict, tuple[str, ...]]:
        canonical = type_pair.canonical_order
        object_types = tuple(dict.fromkeys(canonical.as_tuple))
        engine_name, cache_schema = self.schema_resolver.for_graph_cache()
        type_placeholders = ', '.join(f":object_type_{index}" for index in range(len(object_types)))
        parameters = {
            f"object_type_{index}": object_type
            for index, object_type in enumerate(object_types)
        }
        parameters['min_concept_score'] = min_concept_score
        query = f"""
                    SELECT object_type, object_id, concept_id, score
                      FROM {cache_schema}.Edges_N_Object_N_Concept_T_FinalScores
                     WHERE object_type IN ({type_placeholders})
                       AND deleted = 0
                       AND score >= :min_concept_score

            """
        return engine_name, cache_schema, query, parameters, object_types

    # Public Method: Read every active qualifying concept association for the unique
    # types in one canonical pair. Named type and threshold parameters preserve the
    # complete candidate population while preventing values from entering SQL text.
    def load_object_scores(
        self,
        type_pair: EdgeTypePair,
        min_concept_score: float,
        actions: ActionSet = ('commit',),
    ) -> list[CourseConceptScore]:
        # Reuse the file producer's exact active-row query while retaining list
        # materialization solely for the default in-memory execution path.
        canonical = type_pair.canonical_order
        engine_name, _cache_schema, query, parameters, object_types = self._object_score_extraction(
            type_pair,
            min_concept_score,
        )

        # Avoid a database filesort because the typed gateway already sorts every
        # object and concept deterministically. Timings distinguish extraction time
        # from subsequent index preparation and bounded native scoring.
        extraction_started = perf_counter()
        sysmsg.info(
            f"Rust {canonical.from_object_type}-to-{canonical.to_object_type}: "
            f"loading active associations for {object_types}"
        )
        if 'print' in actions:
            print_sql(query, title='rUsTCVec')
        rows = self.db.execute_query(
            engine_name = engine_name,
            query       = query,
            params      = parameters,
            query_id    = 'rUsTCVec',
        )
        sysmsg.info(
            f"Rust {canonical.from_object_type}-to-{canonical.to_object_type}: "
            f"loaded {len(rows):,} associations in {perf_counter() - extraction_started:.2f}s; "
            "preparing native index"
        )

        # Map the unmodified active rows to typed domain associations for one shared
        # iterator; index preparation happens after this adapter-visible loading phase.
        return [
            CourseConceptScore(
                object_type = row[0],
                object_id   = row[1],
                concept_id  = row[2],
                score       = row[3],
            )
            for row in rows
        ]

    # Public Method: Export one fresh corpus as GraphDB JSON objects per line without
    # materializing associations. A unique run directory, content digest, extraction
    # manifest, and atomic renames expose the descriptor only after a complete export.
    def export_object_scores(
        self,
        type_pair: EdgeTypePair,
        min_concept_score: float,
        cache_root: str | Path,
        actions: ActionSet = ('commit',),
        fetch_size: int = 5000,
        requested_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> DiskScoreCorpus:
        # Reject an invalid streaming chunk before creating artifacts or issuing SQL.
        if fetch_size <= 0:
            raise ValueError('fetch_size must be greater than zero')
        canonical = type_pair.canonical_order
        engine_name, cache_schema, query, parameters, object_types = self._object_score_extraction(
            type_pair,
            min_concept_score,
        )
        if 'print' in actions:
            print_sql(query, title='rUsTCVecD')
        requested_sources = requested_sources_by_type or {}
        requested_objects = tuple(sorted({
            (object_type, object_id)
            for object_type, object_ids in requested_sources.items()
            if object_type in object_types
            for object_id in object_ids
        }))

        # A newly allocated run directory is the only location this exporter writes.
        # Failures leave an incomplete private directory for diagnosis and can never
        # be reinterpreted as an existing ready corpus or trigger pair publication.
        root = Path(cache_root)
        root.mkdir(parents=True, exist_ok=True)
        run_directory = Path(tempfile.mkdtemp(prefix='run-', dir=root))
        temporary_jsonl = run_directory / 'associations.jsonl.exporting'
        jsonl_path = run_directory / 'associations.jsonl'
        index_path = run_directory / 'scores.sqlite3'
        manifest_path = run_directory / 'manifest.json'
        sysmsg.info(
            f"Rust {canonical.from_object_type}-to-{canonical.to_object_type}: "
            f"streaming active associations for {object_types} to {temporary_jsonl}"
        )
        self.db.execute_query_stream_to_file(
            engine_name  = engine_name,
            query        = query,
            schema_name  = cache_schema,
            params       = parameters,
            fetch_size   = fetch_size,
            output_file  = str(temporary_jsonl),
            query_id     = 'rUsTCVecD',
        )

        # Count and hash the completed stream incrementally. Parsing one object at a
        # time verifies the producer shape without turning the export into Python rows.
        digest = sha256()
        association_count = 0
        required_fields = {'object_type', 'object_id', 'concept_id', 'score'}
        with temporary_jsonl.open('rb') as exported:
            for line_number, line in enumerate(exported, start=1):
                if not line.strip():
                    raise ValueError(f'Blank JSONL association at line {line_number}')
                record = json.loads(line)
                if not isinstance(record, dict) or not required_fields.issubset(record):
                    raise ValueError(f'Invalid JSONL association at line {line_number}')
                digest.update(line)
                association_count += 1
        os.replace(temporary_jsonl, jsonl_path)

        # The immutable signature binds extraction policy to the exported bytes. The
        # native builder independently verifies this digest before creating its index.
        snapshot_id = uuid.uuid4().hex
        manifest = {
            'schema_version'    : 1,
            'state'             : 'complete',
            'snapshot_id'       : snapshot_id,
            'association_count' : association_count,
            'object_types'      : object_types,
            'requested_objects' : requested_objects,
            'min_concept_score' : min_concept_score,
            'file'              : jsonl_path.name,
            'content_sha256'    : digest.hexdigest(),
        }
        temporary_manifest = run_directory / 'manifest.json.writing'
        with temporary_manifest.open('x', encoding='utf-8') as output:
            json.dump(manifest, output, sort_keys=True)
            output.write('\n')
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary_manifest, manifest_path)
        return DiskScoreCorpus(
            file_path         = str(jsonl_path),
            index_path        = str(index_path),
            manifest_path     = str(manifest_path),
            snapshot_id       = snapshot_id,
            content_sha256    = digest.hexdigest(),
            association_count = association_count,
            object_types      = object_types,
            requested_objects = requested_objects,
            min_concept_score = min_concept_score,
        )

    # Public Method: Dispose one explicit, complete descriptor-owned run directory.
    # All descriptor paths must agree on the same direct run-* child of its cache root;
    # symlinks, missing manifests, and incompatible or unready indexes refuse deletion.
    def dispose_object_scores_corpus(self, corpus: DiskScoreCorpus) -> None:
        # Anchor every descriptor component before inspecting or deleting anything.
        # The run directory itself is the only recursive-deletion target authorized here.
        manifest_path = Path(corpus.manifest_path)
        file_path = Path(corpus.file_path)
        base_index_path = Path(corpus.index_path)
        run_directory = manifest_path.parent
        if not run_directory.name.startswith('run-') or len(run_directory.name) == len('run-'):
            raise ValueError('Disk corpus must belong to a nonempty run-* cache child')
        if (manifest_path != run_directory / 'manifest.json'
                or file_path.parent != run_directory
                or base_index_path.parent != run_directory
                or file_path.name != 'associations.jsonl'):
            raise ValueError('Disk corpus descriptor paths have mismatched parents')
        cache_root = run_directory.parent
        if (run_directory == cache_root
                or cache_root.is_symlink()
                or not cache_root.is_dir()
                or run_directory.is_symlink()
                or not run_directory.is_dir()):
            raise ValueError('Disk corpus cache/run directory is missing or is a symlink')
        if (manifest_path.is_symlink()
                or file_path.is_symlink()
                or not manifest_path.is_file()
                or not file_path.is_file()):
            raise ValueError('Disk corpus export and manifest must be real files in the owned run directory')
        with manifest_path.open(encoding='utf-8') as source:
            manifest = json.load(source)
        expected_manifest = {
            'schema_version'    : corpus.schema_version,
            'state'             : 'complete',
            'snapshot_id'       : corpus.snapshot_id,
            'association_count' : corpus.association_count,
            'object_types'      : list(corpus.object_types),
            'requested_objects' : [list(item) for item in corpus.requested_objects],
            'min_concept_score' : corpus.min_concept_score,
            'file'              : file_path.name,
            'content_sha256'    : corpus.content_sha256,
        }
        if any(manifest.get(key) != value for key, value in expected_manifest.items()):
            raise ValueError('Disk corpus manifest does not match its descriptor')

        # Validate every canonical base or policy-suffixed ready index before removing
        # the whole run. An absent, foreign, corrupt, or incomplete index blocks disposal.
        policy_indexes = sorted(run_directory.glob('scores-*.sqlite3'))
        index_paths = ([base_index_path] if base_index_path.exists() else []) + policy_indexes
        if not index_paths:
            raise ValueError('Disk corpus has no canonical or policy-specific ready index')
        for index_path in dict.fromkeys(index_paths):
            if index_path.parent != run_directory or index_path.is_symlink() or not index_path.is_file():
                raise ValueError('Disk corpus index must be a real file in the owned run directory')
            if (index_path != base_index_path
                    and re.fullmatch(r'scores-[0-9a-f]{16}-[0-9a-f]{16}-[01]\.sqlite3', index_path.name) is None):
                raise ValueError('Disk corpus policy index has a noncanonical filename')
            connection = sqlite3.connect(f'{index_path.as_uri()}?mode=ro', uri=True)
            try:
                metadata = dict(connection.execute('SELECT key, value FROM metadata'))
                association_count = connection.execute('SELECT COUNT(*) FROM concept_weights').fetchone()[0]
                object_count = connection.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
            finally:
                connection.close()
            expected_metadata = {
                'schema_version'    : str(corpus.schema_version),
                'state'             : 'ready',
                'snapshot_id'       : corpus.snapshot_id,
                'object_types'      : json.dumps(corpus.object_types, separators=(',', ':')),
                'requested_objects' : json.dumps(corpus.requested_objects, separators=(',', ':')),
                'content_sha256'    : corpus.content_sha256,
                'association_count' : str(corpus.association_count),
                'object_count'      : str(object_count),
            }
            if (association_count != corpus.association_count
                    or any(metadata.get(key) != value for key, value in expected_metadata.items())):
                raise ValueError('Disk corpus canonical ready index does not match its descriptor')

        # Only this verified child is removed; sibling run exports, underscore streams,
        # snapshot directories, and all other cache-root entries remain untouched.
        shutil.rmtree(run_directory)

    # Public Method: Delegate established Course vector extraction to the generic
    # reader so old callers receive the same active-vector semantics with typed rows.
    def load_course_scores(self, min_concept_score: float, actions: ActionSet = ('commit',)) -> list[CourseConceptScore]:
        return self.load_object_scores(
            EdgeTypePair(from_object_type='Course', to_object_type='Course'),
            min_concept_score,
            actions,
        )

    # Public Method: Validate explicit sources against active registry nodes resolved
    # from their actual object type. Empty selections need no catalog query; missing
    # or deleted IDs fail before scoring while valid empty-vector sources remain valid.
    def validate_object_sources(
        self,
        source_object_type: str,
        source_object_ids: tuple[str, ...],
        actions: ActionSet = ('commit',),
    ) -> None:
        # An empty source request is valid and must not generate an empty IN query.
        if not source_object_ids:
            return
        engine_name, registry_schema = self.schema_resolver.for_object_type(source_object_type)

        # Resolve the actual catalog table as well as its schema. Ontology nodes do not
        # live in Nodes_N_Object; supported native Category validation therefore reads
        # Nodes_N_Category while ordinary and Course-compatible behavior stays unchanged.
        catalog_tables = {
            'Category'    : 'Nodes_N_Category',
            'Concept'     : 'Nodes_N_Concept',
            'Curated area': 'Nodes_N_CuratedArea',
        }
        catalog_table = catalog_tables.get(source_object_type, 'Nodes_N_Object')
        deleted_filter = '' if source_object_type == 'Curated area' else 'AND record_deleted = 0'

        # Keep the type and all identifiers in named parameters while retaining active
        # catalog semantics wherever that catalog tracks record deletion.
        placeholders = ', '.join(f":source_{index}" for index in range(len(source_object_ids)))
        parameters = {
            f"source_{index}": source_id
            for index, source_id in enumerate(source_object_ids)
        }
        parameters['source_object_type'] = source_object_type
        query = f"""
                    SELECT object_id
                      FROM {registry_schema}.{catalog_table}
                     WHERE object_type = :source_object_type
                       AND object_id IN ({placeholders})
                       {deleted_filter}
            """
        if 'print' in actions:
            print_sql(query, title='rUsTCatV')
        rows = self.db.execute_query(
            engine_name = engine_name,
            query       = query,
            params      = parameters,
            query_id    = 'rUsTCatV',
        )

        # Compare the complete requested ID set with active catalog results and report
        # every absent identifier in one deterministic error before any native scoring.
        found = {row[0] for row in rows}
        missing = sorted(set(source_object_ids).difference(found))
        if missing:
            raise ValueError(f"Unknown or deleted {source_object_type} IDs: {missing}")

    # Public Method: Preserve Course catalog validation through the generalized port.
    def validate_course_sources(self, source_object_ids: tuple[str, ...], actions: ActionSet = ('commit',)) -> None:
        return self.validate_object_sources('Course', source_object_ids, actions)

    # Internal Method: Canonicalize every result by lexical endpoint types, then by
    # lexical IDs for same-type families. Reverse rows carry both endpoint-dependent
    # norms and optional weight sums with their swapped IDs; exact typed four-column
    # duplicates collapse without merging equal raw IDs from different types.
    @staticmethod
    def _canonical_pairs(pairs: Sequence[CoursePairScore]) -> list[CoursePairScore]:
        canonical: dict[tuple[str, str, str, str], CoursePairScore] = {}
        for pair in pairs:
            # Type ordering canonicalizes cross-type results from either native
            # direction, while ID ordering additionally handles undirected self-pairs.
            reverse_types = pair.from_object_type > pair.to_object_type
            reverse_ids = (
                pair.from_object_type == pair.to_object_type
                and pair.from_object_id > pair.to_object_id
            )
            normalized = pair
            if reverse_types or reverse_ids:
                normalized = pair.model_copy(update={
                    'from_object_type' : pair.to_object_type,
                    'from_object_id'   : pair.to_object_id,
                    'to_object_type'   : pair.from_object_type,
                    'to_object_id'     : pair.from_object_id,
                    'from_norm'        : pair.to_norm,
                    'to_norm'          : pair.from_norm,
                    'from_weight_sum'  : pair.to_weight_sum,
                    'to_weight_sum'    : pair.from_weight_sum,
                })

            # The typed key prevents equal IDs from different populations from being
            # conflated; setdefault deterministically retains the first exact duplicate.
            key = (
                normalized.from_object_type,
                normalized.from_object_id,
                normalized.to_object_type,
                normalized.to_object_id,
            )
            canonical.setdefault(key, normalized)
        return list(canonical.values())

    # Internal Method: Resolve both isolated matrix destinations from canonical types.
    # Configured ordinary pairs use their mapped domain and unknown ordinary pairs
    # default to Education; only Category,Category may use native ontology matrices.
    def _rust_table_names(self, type_pair: EdgeTypePair) -> tuple[str, str]:
        canonical = type_pair.canonical_order
        canonical_types = canonical.as_tuple

        # Ontology relations other than Category,Category require legacy copy flows and
        # therefore cannot be accepted as native object-concept scoring destinations.
        if any(object_type in ONTOLOGY_OBJECT_TYPES for object_type in canonical_types):
            if canonical_types != ('Category', 'Category'):
                raise ValueError(f"Unsupported native ontology scores pair: {canonical_types}")
            domain = 'ontology'
        else:
            # Configuration selects known Education or Research families; implicit
            # Education also covers mixed ordinary pairs absent from scored-edge config.
            mapping = {}
            if self.scores_config is not None:
                mapping = self.scores_config.settings.get('scored_edge_tuple_to_class_mapping', {})
            domain = mapping.get(canonical_types, 'education')

        # Domain title casing and matrix kind preserve the established table convention.
        return (
            f"Edges_N_Object_N_Object_T_ScoresMatrix_{domain.title()}_GBC_RUST",
            f"Edges_N_Object_N_Object_T_ScoresMatrix_{domain.title()}_AS_RUST",
        )

    # Internal Method: Tombstone exactly the affected old rows of one canonical pair.
    # Typed pending maps cover both canonical endpoints in one pass and combine their
    # IDs for same-type undirected rows. Legacy full and source-focused behavior remains
    # unchanged when no pending map is supplied, including source-only cross-type scope.
    @staticmethod
    def _tombstone_affected(
        connection,
        table_path: str,
        type_pair: EdgeTypePair,
        source_object_ids: tuple[str, ...] | None,
        pending_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> None:
        canonical = type_pair.canonical_order
        parameters = {
            'from_object_type' : canonical.from_object_type,
            'to_object_type'   : canonical.to_object_type,
        }
        statement = text(f"""
            UPDATE {table_path}
               SET deleted = 1, to_process = 1
             WHERE from_object_type = :from_object_type
               AND to_object_type = :to_object_type
        """)

        # Pending production runs match each typed ID only at its corresponding
        # canonical endpoint. The OR is the union of affected pairs, not two separate
        # invalidations; empty branches contribute no expanding bind or broad fallback.
        if pending_sources_by_type is not None:
            from_ids = tuple(pending_sources_by_type.get(canonical.from_object_type, ()))
            to_ids = tuple(pending_sources_by_type.get(canonical.to_object_type, ()))
            if canonical.from_object_type == canonical.to_object_type:
                from_ids = tuple(sorted(set(from_ids).union(to_ids)))
                to_ids = from_ids
            filters = []
            expanding_binds = []
            if from_ids:
                filters.append('from_object_id IN :from_source_ids')
                parameters['from_source_ids'] = from_ids
                expanding_binds.append(bindparam('from_source_ids', expanding=True))
            if to_ids:
                filters.append('to_object_id IN :to_source_ids')
                parameters['to_source_ids'] = to_ids
                expanding_binds.append(bindparam('to_source_ids', expanding=True))
            if not filters:
                return
            statement = text(f"""
                UPDATE {table_path}
                   SET deleted = 1, to_process = 1
                 WHERE from_object_type = :from_object_type
                   AND to_object_type = :to_object_type
                   AND ({' OR '.join(filters)})
            """).bindparams(*expanding_binds)
            connection.execute(statement, parameters)
            return

        # Add expanding source binds only for legacy focused refreshes. Same-type IDs
        # affect either endpoint; cross-type IDs apply only to the canonical source.
        if source_object_ids is not None:
            source_filter = "AND from_object_id IN :from_source_ids"
            expanding_binds = [bindparam('from_source_ids', expanding=True)]
            parameters['from_source_ids'] = source_object_ids
            if canonical.from_object_type == canonical.to_object_type:
                source_filter = (
                    "AND (from_object_id IN :from_source_ids "
                    "OR to_object_id IN :to_source_ids)"
                )
                expanding_binds.append(bindparam('to_source_ids', expanding=True))
                parameters['to_source_ids'] = source_object_ids
            statement = text(f"""
                UPDATE {table_path}
                   SET deleted = 1, to_process = 1
                 WHERE from_object_type = :from_object_type
                   AND to_object_type = :to_object_type
                   {source_filter}
            """).bindparams(*expanding_binds)
        connection.execute(statement, parameters)

    # Internal Method: Upsert one batch into the raw GBC matrix using each row's actual
    # typed endpoints and retaining the shared-concept support behind the raw score.
    @staticmethod
    def _insert_gbc_batch(connection, table_path: str, batch: list[dict]) -> None:
        statement = text(f"""
            INSERT INTO {table_path}
                        (from_object_type, from_object_id, to_object_type, to_object_id,
                         score, n_concepts_in_common, to_process, deleted)
                 VALUES (:from_object_type, :from_object_id, :to_object_type, :to_object_id,
                         :raw_score, :n_concepts_in_common, 1, 0)
                 ON DUPLICATE KEY UPDATE score = VALUES(score),
                                         n_concepts_in_common = VALUES(n_concepts_in_common),
                                         to_process = 1,
                                         deleted = 0
        """)
        connection.execute(statement, batch)

    # Internal Method: Upsert normalized AS rows with the same typed endpoints and raw
    # numerator as GBC, allowing comparison without recalculating native similarities.
    @staticmethod
    def _insert_as_batch(connection, table_path: str, batch: list[dict]) -> None:
        statement = text(f"""
            INSERT INTO {table_path}
                        (from_object_type, from_object_id, to_object_type, to_object_id,
                         score, raw_score, n_concepts_in_common, to_process, deleted)
                 VALUES (:from_object_type, :from_object_id, :to_object_type, :to_object_id,
                         :score, :raw_score, :n_concepts_in_common, 1, 0)
                 ON DUPLICATE KEY UPDATE score = VALUES(score),
                                         raw_score = VALUES(raw_score),
                                         n_concepts_in_common = VALUES(n_concepts_in_common),
                                         to_process = 1,
                                         deleted = 0
        """)
        connection.execute(statement, batch)

    # Public Method: Publish one independent source-batch transaction for both matrices.
    # The default invalidates old scope for standalone callers; false only upserts fresh
    # rows. Pending maps add typed two-endpoint lifecycle scope. Empty pending maps and
    # evaluation modes remain write-free, including when candidate rows are supplied.
    def publish_object_pairs(
        self,
        pairs: list[CoursePairScore],
        type_pair: EdgeTypePair,
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet = ('commit',),
        invalidate: bool = True,
        pending_sources_by_type: Mapping[str, tuple[str, ...]] | None = None,
    ) -> int:
        # Evaluation can inspect native scores elsewhere but must never invalidate or
        # restore cache rows, even when the caller supplied a nonempty candidate list.
        if 'commit' not in actions:
            return 0
        canonical = type_pair.canonical_order

        # A typed empty snapshot is not a full refresh and must neither publish supplied
        # candidates nor open an invalidating transaction. Ignore unrelated map entries.
        if pending_sources_by_type is not None:
            has_pending_sources = any(
                pending_sources_by_type.get(object_type, ())
                for object_type in set(canonical.as_tuple)
            )
            if not has_pending_sources:
                return 0
        canonical_pairs = self._canonical_pairs(pairs)

        # Later empty source batches need no engine or transaction; the initial empty
        # batch still proceeds because invalidation itself is required lifecycle work.
        if not canonical_pairs and not invalidate:
            return 0
        engine_name, cache_schema = self.schema_resolver.for_graph_cache()
        gbc_table, as_table = self._rust_table_names(canonical)
        gbc_path = f"`{cache_schema}`.`{gbc_table}`"
        as_path = f"`{cache_schema}`.`{as_table}`"

        # Reuse immutable typed domain values for both matrix projections. Real endpoint
        # types and numeric values travel as SQLAlchemy parameters, never SQL literals.
        parameter_rows = [
            {
                'from_object_type'     : pair.from_object_type,
                'from_object_id'       : pair.from_object_id,
                'to_object_type'       : pair.to_object_type,
                'to_object_id'         : pair.to_object_id,
                'raw_score'            : pair.raw_score,
                'score'                : pair.score,
                'n_concepts_in_common' : pair.n_shared_concepts,
            }
            for pair in canonical_pairs
        ]

        # Invalidate both destinations only in the initial transaction. If a streamed
        # run later crashes, unrefreshed old rows stay tombstoned and fresh committed
        # batches remain visible; the partial run never claims a complete final matrix.
        engine = self.db.get_engine(engine_name)
        with engine.begin() as connection:
            if invalidate:
                self._tombstone_affected(
                    connection,
                    gbc_path,
                    canonical,
                    source_object_ids,
                    pending_sources_by_type,
                )
                self._tombstone_affected(
                    connection,
                    as_path,
                    canonical,
                    source_object_ids,
                    pending_sources_by_type,
                )
            for offset in range(0, len(parameter_rows), self.write_batch_size):
                batch = parameter_rows[offset:offset + self.write_batch_size]
                self._insert_gbc_batch(connection, gbc_path, batch)
                self._insert_as_batch(connection, as_path, batch)
        # Do not emit per-batch console logs here: the caller reports aggregate totals
        # once at completion, while the native progress bar owns live scoring output.
        return len(canonical_pairs)

    # Public Method: Preserve Course-to-Course publication by wrapping generic typed
    # routing, canonicalization, tombstoning, and transactional batch persistence.
    def publish_course_pairs(
        self,
        pairs: list[CoursePairScore],
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet = ('commit',),
        invalidate: bool = True,
    ) -> int:
        return self.publish_object_pairs(
            pairs,
            EdgeTypePair(from_object_type='Course', to_object_type='Course'),
            source_object_ids,
            actions,
            invalidate,
        )
