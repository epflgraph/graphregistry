# graphregistry/adapters/persistence/mysql/repositories/rpo_rustscoresmatrix.py
# Persist the native Course-to-Course experiment beside, never instead of, the
# legacy matrices. Extraction reads one complete active vector snapshot, while
# publication uses one SQLAlchemy transaction to tombstone affected old pairs and
# upsert canonical raw and normalized rows into identically scoped _RUST tables.
from __future__ import annotations
from collections.abc import Sequence
from loguru import logger as sysmsg
from graphdb.adapters.rendering.rdr_sqlquery import print_sql
from graphregistry.application.ports.repositories.prt_databaseclient import DatabaseClient
from graphregistry.application.ports.repositories.resolvers import SchemaResolver
from graphregistry.domain.models.pipeline.mdl_scores import CourseConceptScore, CoursePairScore
from graphregistry.domain.types import ActionSet
from sqlalchemy import bindparam, text

# Keep table names explicit so this experimental operation cannot accidentally
# resolve, overwrite, or trigger downstream consumers of the legacy matrices.
GBC_RUST_TABLE = "Edges_N_Object_N_Object_T_ScoresMatrix_Education_GBC_RUST"
AS_RUST_TABLE  = "Edges_N_Object_N_Object_T_ScoresMatrix_Education_AS_RUST"

# The adapter owns SQL and transaction mechanics only. Numerical score semantics
# arrive as domain results; publication merely canonicalizes their undirected
# endpoints and preserves the corresponding raw and adjusted representations.
#==================#
# Class Definition #
#==================#
class MySQLRustScoresMatrixRepository:

    # Public Method: Inject the existing database and schema-resolution ports;
    # batch size bounds SQL execmemory payloads without splitting the transaction.
    def __init__(self, db: DatabaseClient, schema_resolver: SchemaResolver, verbose: bool = False, write_batch_size: int = 1000) -> None:
        if write_batch_size <= 0:
            raise ValueError("write_batch_size must be greater than zero")
        self.db = db
        self.schema_resolver = schema_resolver
        self.verbose = verbose
        self.write_batch_size = write_batch_size

    # Internal Method: Build the active-vector query independently from source
    # selection so nearest-neighbour targets are never lost to source filtering.
    @staticmethod
    def _course_scores_query(cache_schema: str, min_concept_score: float) -> str:
        return f"""
                    SELECT object_id, concept_id, score
                      FROM {cache_schema}.Edges_N_Object_N_Concept_T_FinalScores
                     WHERE object_type = 'Course'
                       AND deleted = 0
                       AND score >= {min_concept_score}
                     ORDER BY object_id, concept_id
            """

    # Public Method: Optionally print and then read the complete active input,
    # mapping infrastructure tuples to domain associations without I/O in Rust.
    def load_course_scores(self, min_concept_score: float, actions: ActionSet = ('commit',)) -> list[CourseConceptScore]:
        engine_name, cache_schema = self.schema_resolver.for_graph_cache()
        query = self._course_scores_query(cache_schema, min_concept_score)
        if 'print' in actions:
            print_sql(query, title='rUsTCVec')
        rows = self.db.execute_query(
            engine_name = engine_name,
            query       = query,
            query_id    = 'rUsTCVec',
        )
        return [
            CourseConceptScore(object_id=row[0], concept_id=row[1], score=row[2])
            for row in rows
        ]

    # Public Method: Validate explicit sources against active registry nodes.
    # Returning normally preserves empty-vector sources, while every missing or
    # deleted identifier fails before the scorer or publication can run.
    def validate_course_sources(self, source_object_ids: tuple[str, ...], actions: ActionSet = ('commit',)) -> None:
        if not source_object_ids:
            return
        engine_name, registry_schema = self.schema_resolver.for_object_type('Course')
        placeholders = ', '.join(f":source_{index}" for index in range(len(source_object_ids)))
        parameters = {
            f"source_{index}": source_id
            for index, source_id in enumerate(source_object_ids)
        }
        query = f"""
                    SELECT object_id
                      FROM {registry_schema}.Nodes_N_Object
                     WHERE object_type = 'Course'
                       AND object_id IN ({placeholders})
                       AND record_deleted = 0
            """
        if 'print' in actions:
            print_sql(query, title='rUsTCatV')
        rows = self.db.execute_query(
            engine_name = engine_name,
            query       = query,
            params      = parameters,
            query_id    = 'rUsTCatV',
        )
        found = {row[0] for row in rows}
        missing = sorted(set(source_object_ids).difference(found))
        if missing:
            raise ValueError(f"Unknown or deleted Course IDs: {missing}")

    # Internal Method: Collapse opposite directed top-N orientations into one
    # undirected row, swapping norms whenever lexical endpoint order is reversed.
    @staticmethod
    def _canonical_pairs(pairs: Sequence[CoursePairScore]) -> list[CoursePairScore]:
        canonical: dict[tuple[str, str], CoursePairScore] = {}
        for pair in pairs:
            if pair.from_object_id <= pair.to_object_id:
                normalized = pair
            else:
                normalized = pair.model_copy(update={
                    'from_object_id' : pair.to_object_id,
                    'to_object_id'   : pair.from_object_id,
                    'from_norm'      : pair.to_norm,
                    'to_norm'        : pair.from_norm,
                })
            canonical.setdefault((normalized.from_object_id, normalized.to_object_id), normalized)
        return list(canonical.values())

    # Internal Method: Mark every affected persisted pair stale before fresh rows
    # replace their flags. SQLAlchemy expanding binds keep arbitrary IDs literal-safe.
    @staticmethod
    def _tombstone_affected(connection, table_path: str, source_object_ids: tuple[str, ...] | None) -> None:
        statement = text(f"""
            UPDATE {table_path}
               SET deleted = 1, to_process = 1
             WHERE from_object_type = 'Course'
               AND to_object_type = 'Course'
        """)
        parameters = {}
        if source_object_ids is not None:
            statement = text(f"""
                UPDATE {table_path}
                   SET deleted = 1, to_process = 1
                 WHERE from_object_type = 'Course'
                   AND to_object_type = 'Course'
                   AND (from_object_id IN :from_source_ids OR to_object_id IN :to_source_ids)
            """).bindparams(
                bindparam('from_source_ids', expanding=True),
                bindparam('to_source_ids', expanding=True),
            )
            parameters = {
                'from_source_ids' : source_object_ids,
                'to_source_ids'   : source_object_ids,
            }
        connection.execute(statement, parameters)

    # Internal Method: Upsert one batch into the raw GBC matrix, retaining the
    # distinct shared-concept support that motivated the final cosine threshold.
    @staticmethod
    def _insert_gbc_batch(connection, table_path: str, batch: list[dict]) -> None:
        statement = text(f"""
            INSERT INTO {table_path}
                        (from_object_type, from_object_id, to_object_type, to_object_id,
                         score, n_concepts_in_common, to_process, deleted)
                 VALUES ('Course', :from_object_id, 'Course', :to_object_id,
                         :raw_score, :n_concepts_in_common, 1, 0)
                 ON DUPLICATE KEY UPDATE score = VALUES(score),
                                         n_concepts_in_common = VALUES(n_concepts_in_common),
                                         to_process = 1,
                                         deleted = 0
        """)
        connection.execute(statement, batch)

    # Internal Method: Upsert the corresponding normalized AS batch and preserve
    # its raw numerator for inspection without recalculating any similarities.
    @staticmethod
    def _insert_as_batch(connection, table_path: str, batch: list[dict]) -> None:
        statement = text(f"""
            INSERT INTO {table_path}
                        (from_object_type, from_object_id, to_object_type, to_object_id,
                         score, raw_score, n_concepts_in_common, to_process, deleted)
                 VALUES ('Course', :from_object_id, 'Course', :to_object_id,
                         :score, :raw_score, :n_concepts_in_common, 1, 0)
                 ON DUPLICATE KEY UPDATE score = VALUES(score),
                                         raw_score = VALUES(raw_score),
                                         n_concepts_in_common = VALUES(n_concepts_in_common),
                                         to_process = 1,
                                         deleted = 0
        """)
        connection.execute(statement, batch)

    # Public Method: Publish both matrices atomically. Empty fresh output still
    # tombstones affected old pairs; eval-only calls never open a write transaction.
    def publish_course_pairs(
        self,
        pairs: list[CoursePairScore],
        source_object_ids: tuple[str, ...] | None,
        actions: ActionSet = ('commit',),
    ) -> int:
        if 'commit' not in actions:
            return 0
        canonical_pairs = self._canonical_pairs(pairs)
        engine_name, cache_schema = self.schema_resolver.for_graph_cache()
        gbc_path = f"`{cache_schema}`.`{GBC_RUST_TABLE}`"
        as_path = f"`{cache_schema}`.`{AS_RUST_TABLE}`"

        # Reuse each immutable domain row for both matrix projections; execmany
        # parameters prevent identifiers from becoming executable SQL content.
        parameter_rows = [
            {
                'from_object_id'      : pair.from_object_id,
                'to_object_id'        : pair.to_object_id,
                'raw_score'           : pair.raw_score,
                'score'               : pair.score,
                'n_concepts_in_common': pair.n_shared_concepts,
            }
            for pair in canonical_pairs
        ]
        engine = self.db.get_engine(engine_name)
        with engine.begin() as connection:

            # Both tables receive the same invalidation scope before any fresh rows
            # are restored, keeping their active pair sets equivalent on commit.
            self._tombstone_affected(connection, gbc_path, source_object_ids)
            self._tombstone_affected(connection, as_path, source_object_ids)
            for offset in range(0, len(parameter_rows), self.write_batch_size):
                batch = parameter_rows[offset:offset + self.write_batch_size]
                self._insert_gbc_batch(connection, gbc_path, batch)
                self._insert_as_batch(connection, as_path, batch)
        sysmsg.info(
            f"Persisted {len(canonical_pairs)} canonical pairs to {GBC_RUST_TABLE} and {AS_RUST_TABLE}."
        )
        return len(canonical_pairs)
