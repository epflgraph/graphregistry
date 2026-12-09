# graphregistry/scripts/explore/related_courses.py
# Read-only exploration of exact Rust-powered Course nearest neighbours. The
# script scores one source against every active Course vector, resolves English
# names from PageProfile, and prints a ranked table. It does not require a second
# catalog row beyond the cache already supplying course-concept scores. It
# never publishes matrices or computes combinations for other source courses.
from __future__ import annotations
import argparse
from collections.abc import Sequence
from tabulate import tabulate
from graphregistry.adapters.gateways.gtw_rustcoursesimilarity import RustCourseSimilarityGateway
from graphregistry.adapters.persistence.mysql.repositories.resolvers import DefaultSchemaResolver
from graphregistry.adapters.persistence.mysql.repositories.rpo_rustscoresmatrix import MySQLRustScoresMatrixRepository
from graphregistry.application.ports.repositories.prt_databaseclient import DatabaseClient
from graphregistry.application.ports.repositories.resolvers import SchemaResolver
from graphregistry.common.config import GlobalConfig
from graphregistry.domain.models.pipeline.mdl_scores import CoursePairScore, PoweredCosineParams
from graphregistry.entrypoints.dependencies import build_db

# Supported command examples:
# python scripts/explore/related_courses.py MICRO-110
# python scripts/explore/related_courses.py CS-422 --alpha 2 --top-n 25

# Internal Function: Parse the source and metric overrides used for one live run.
# Keeping all knobs optional makes the default invocation match the existing
# Course-to-Course experiment while top_n remains mandatory-positive for a table.
def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="List related courses using the native powered-cosine scorer without writing cache tables."
    )
    parser.add_argument("course_code", help="Source Course ID, for example MICRO-110 or CS-422.")
    parser.add_argument("--env", default="coresrv", help="GraphDB engine name (default: coresrv).")
    parser.add_argument("--alpha", type=float, default=1.5, help="Positive concept-score exponent (default: 1.5).")
    parser.add_argument(
        "--metric",
        choices = ('cosine', 'weighted-jaccard', 'tanimoto', 'rrf'),
        default = 'cosine',
        help    = "Similarity formula to evaluate (default: cosine).",
    )
    parser.add_argument(
        "--idf",
        action = "store_true",
        help   = "Weight concepts by inverse frequency across the active Course population.",
    )
    parser.add_argument(
        "--min-concept-score",
        type    = float,
        default = 0.1,
        help    = "Minimum active object-concept score (default: 0.1).",
    )
    parser.add_argument(
        "--min-shared-concepts",
        type    = int,
        default = 4,
        help    = "Minimum distinct shared concepts (default: 4).",
    )
    parser.add_argument(
        "--min-similarity",
        type    = float,
        default = 0.1,
        help    = "Minimum normalized cosine similarity (default: 0.1).",
    )
    parser.add_argument("--top-n", type=int, default=50, help="Maximum related courses to print (default: 50).")
    parser.add_argument(
        "--candidate-depth",
        type    = int,
        default = 100,
        help    = "Per-metric neighbours considered by RRF (default: 100).",
    )
    parser.add_argument(
        "--fusion-k",
        type    = float,
        default = 60.0,
        help    = "Positive reciprocal-rank damping constant (default: 60).",
    )
    args = parser.parse_args(argv)
    args.course_code = args.course_code.strip()
    if not args.course_code:
        parser.error("course_code cannot be empty")
    if args.top_n < 1:
        parser.error("--top-n must be at least 1")
    if args.candidate_depth < 1:
        parser.error("--candidate-depth must be at least 1")
    if args.fusion_k <= 0:
        parser.error("--fusion-k must be greater than zero")
    if args.metric == 'rrf' and args.idf:
        parser.error("--idf is implicit in --metric rrf; do not supply it separately")
    if args.metric == 'rrf' and args.top_n > args.candidate_depth:
        parser.error("--top-n cannot exceed --candidate-depth for RRF")
    return args

# Internal Function: Resolve every displayed Course ID in one read-only lookup,
# using named bind parameters so arbitrary codes cannot alter the SQL statement.
def _load_course_names(
    db: DatabaseClient,
    schema_resolver: SchemaResolver,
    course_ids: set[str],
    actions: tuple[str, ...] = (),
) -> dict[str, str | None]:
    if not course_ids:
        return {}
    engine_name, registry_schema = schema_resolver.for_object_type('Course')
    ordered_ids = sorted(course_ids)
    placeholders = ', '.join(f":course_{index}" for index in range(len(ordered_ids)))
    parameters = {
        f"course_{index}": course_id
        for index, course_id in enumerate(ordered_ids)
    }
    query = f"""
                SELECT object_id, name_en_value
                  FROM {registry_schema}.Data_N_Object_T_PageProfile
                 WHERE object_type = 'Course'
                   AND object_id IN ({placeholders})
                   AND record_deleted = 0
        """
    rows = db.execute_query(
        engine_name = engine_name,
        query       = query,
        params      = parameters,
        query_id    = 'exploreRelatedCourseNames',
        verbose     = 'print' in actions,
    )
    return {row[0]: row[1] for row in rows}

# Internal Function: Convert scorer output into a deterministic human-readable
# table, preserving every result even when a PageProfile name is unavailable.
def _result_table(
    course_code: str,
    pairs: Sequence[CoursePairScore],
    names: dict[str, str | None],
) -> str:
    if not pairs:
        source_name = names.get(course_code)
        suffix = f" ({source_name})" if source_name else ""
        return f"No related courses matched the supplied thresholds for {course_code}{suffix}."
    rows = [
        (
            rank,
            course_code,
            names.get(course_code),
            pair.to_object_id,
            names.get(pair.to_object_id),
            pair.score,
            pair.n_shared_concepts,
        )
        for rank, pair in enumerate(
            sorted(pairs, key=lambda pair: (-pair.score, pair.to_object_id)),
            start=1,
        )
    ]
    return tabulate(
        rows,
        headers   = ('rank', 'source', 'source_name', 'related', 'related_name', 'similarity', 'shared_concepts'),
        tablefmt  = 'fancy_grid',
        floatfmt  = '.6f',
        showindex = False,
    )

# Internal Function: Assign each candidate its rank within one scorer's limited
# output, preserving score-descending and ID-ascending deterministic ordering.
def _ranked_by_target(pairs: Sequence[CoursePairScore], depth: int) -> dict[str, tuple[int, CoursePairScore]]:
    return {
        pair.to_object_id: (rank, pair)
        for rank, pair in enumerate(
            sorted(pairs, key=lambda pair: (-pair.score, pair.to_object_id))[:depth],
            start=1,
        )
    }

# Internal Function: Combine baseline and IDF cosine positions with k=60-style
# reciprocal-rank damping. Courses unique to either candidate list remain eligible,
# while candidates beyond that list's depth contribute nothing to the fusion sum.
def _reciprocal_rank_fusion(
    cosine_pairs: Sequence[CoursePairScore],
    idf_pairs: Sequence[CoursePairScore],
    candidate_depth: int,
    fusion_k: float,
    top_n: int,
) -> list[dict]:
    cosine_ranks = _ranked_by_target(cosine_pairs, candidate_depth)
    idf_ranks = _ranked_by_target(idf_pairs, candidate_depth)
    fused = []
    for target_id in cosine_ranks.keys() | idf_ranks.keys():
        cosine_entry = cosine_ranks.get(target_id)
        idf_entry = idf_ranks.get(target_id)
        score = 0.0
        if cosine_entry is not None:
            score += 1.0 / (fusion_k + cosine_entry[0])
        if idf_entry is not None:
            score += 1.0 / (fusion_k + idf_entry[0])
        if score <= 0:
            continue
        evidence = cosine_entry[1] if cosine_entry is not None else idf_entry[1]
        fused.append({
            'target_id'      : target_id,
            'rrf_score'      : score,
            'cosine_rank'    : cosine_entry[0] if cosine_entry is not None else None,
            'cosine_score'   : cosine_entry[1].score if cosine_entry is not None else None,
            'idf_rank'       : idf_entry[0] if idf_entry is not None else None,
            'idf_score'      : idf_entry[1].score if idf_entry is not None else None,
            'shared_concepts': evidence.n_shared_concepts,
        })
    fused.sort(key=lambda row: (-row['rrf_score'], row['target_id']))
    return fused[:top_n]

# Internal Function: Render both independent rankings alongside the fused score so
# users can distinguish consensus hits, unique contributions, and missing evidence.
def _fusion_result_table(
    course_code: str,
    fused: Sequence[dict],
    names: dict[str, str | None],
) -> str:
    if not fused:
        source_name = names.get(course_code)
        suffix = f" ({source_name})" if source_name else ""
        return f"No fused courses matched the supplied thresholds for {course_code}{suffix}."
    rows = [
        (
            rank,
            course_code,
            names.get(course_code),
            row['target_id'],
            names.get(row['target_id']),
            row['rrf_score'],
            row['cosine_rank'],
            row['cosine_score'],
            row['idf_rank'],
            row['idf_score'],
            row['shared_concepts'],
        )
        for rank, row in enumerate(fused, start=1)
    ]
    return tabulate(
        rows,
        headers=(
            'rank', 'source', 'source_name', 'related', 'related_name', 'rrf_score',
            'cosine_rank', 'cosine_score', 'idf_rank', 'idf_score', 'shared_concepts',
        ),
        tablefmt  = 'fancy_grid',
        floatfmt  = '.6f',
        showindex = False,
    )

# Public Function: Load complete candidate vectors, invoke native scoring for
# the requested source only, and print names with scores. No catalog prerequisite
# or repository publication method is invoked by this read-only exploration.
def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    params = PoweredCosineParams(
        metric              = 'cosine' if args.metric == 'rrf' else args.metric.replace('-', '_'),
        use_idf             = args.idf,
        alpha               = args.alpha,
        min_concept_score   = args.min_concept_score,
        min_shared_concepts = args.min_shared_concepts,
        min_similarity      = args.min_similarity,
        top_n               = args.candidate_depth if args.metric == 'rrf' else args.top_n,
    )
    config = GlobalConfig()
    schema_resolver = DefaultSchemaResolver(engine_name=args.env, glbcfg=config)
    db = build_db()
    repository = MySQLRustScoresMatrixRepository(db=db, schema_resolver=schema_resolver)
    source_ids = (args.course_code,)

    # Cached vectors are authoritative for this experiment. A missing qualifying
    # source vector yields an informative empty result instead of being blocked
    # by an independently maintained registry-node projection.
    associations = repository.load_course_scores(params.min_concept_score, actions=())
    source_association_count = sum(
        association.object_id == args.course_code
        for association in associations
    )
    print(
        f"Active associations: {source_association_count} for {args.course_code}; "
        f"{len(associations)} across all candidate courses"
    )
    scorer = RustCourseSimilarityGateway()
    if args.metric == 'rrf':

        # Both rankings use exactly the same active snapshot and candidate-depth
        # limit; only corpus-frequency weighting changes between the calculations.
        cosine_pairs = scorer.score_courses(
            associations      = associations,
            params            = params.model_copy(update={'use_idf': False}),
            source_object_ids = source_ids,
        )
        idf_pairs = scorer.score_courses(
            associations      = associations,
            params            = params.model_copy(update={'use_idf': True}),
            source_object_ids = source_ids,
        )
        fused = _reciprocal_rank_fusion(
            cosine_pairs, idf_pairs,
            candidate_depth = args.candidate_depth,
            fusion_k        = args.fusion_k,
            top_n           = args.top_n,
        )
        course_ids = {args.course_code, *(row['target_id'] for row in fused)}
        names = _load_course_names(db, schema_resolver, course_ids)
        print(
            f"Related courses to {args.course_code}: metric=rrf(cosine+cosine_idf), "
            f"k={args.fusion_k}, candidate_depth={args.candidate_depth}, "
            f"alpha={params.alpha}, top_n={args.top_n}, "
            f"min_shared_concepts={params.min_shared_concepts}, min_similarity={params.min_similarity}"
        )
        print(_fusion_result_table(args.course_code, fused, names))
        return 0

    # Single-formula output applies its own metric and optional IDF directly.
    pairs = scorer.score_courses(
        associations      = associations,
        params            = params,
        source_object_ids = source_ids,
    )
    course_ids = {args.course_code, *(pair.to_object_id for pair in pairs)}
    names = _load_course_names(db, schema_resolver, course_ids)
    print(
        f"Related courses to {args.course_code}: metric={params.metric}, idf={params.use_idf}, "
        f"alpha={params.alpha}, top_n={params.top_n}, "
        f"min_concept_score={params.min_concept_score}, "
        f"min_shared_concepts={params.min_shared_concepts}, "
        f"min_similarity={params.min_similarity}"
    )
    print(_result_table(args.course_code, pairs, names))
    return 0

# Restrict database initialization and output to direct script execution so unit
# tests can import argument and table helpers without opening external resources.
if __name__ == "__main__":
    raise SystemExit(main())
