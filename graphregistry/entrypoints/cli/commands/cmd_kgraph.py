# graphregistry/entrypoints/cli/commands/cmd_kgraph.py
# Orchestrate production formula refresh, source-pending native scoring, established
# ontology-copy projection, and index patching across the knowledge graph. Command
# wiring performs no work at import time and compute never resets processing flags.
from __future__ import annotations
from datetime import date
from typing import Annotated
import typer
from graphregistry.domain.models.pipeline.mdl_scores import PoweredCosineParams, ScoreConsolidationParams
from graphregistry.entrypoints.cli.common import DEFAULT_ENV, EnvOption, VerboseOption, parse_actions
from graphregistry.entrypoints.cli.context import CLIContext
from graphregistry.entrypoints.cli.dependencies import (
    build_change_tracking_repository,
    build_formula_repository,
    build_index_integrity_repository,
    build_index_patch_operations,
    build_processing_scope,
    build_rust_scoresmatrix_operations,
    build_scoresmatrix_repository,
    build_searchindex_export_repository,
    build_typeflags_repository,
)

# Create the Typer sub-app for high-level knowledge-graph workflows.
app = typer.Typer(help="Knowledge Graph construction workflows.")

# Public Method: Execute graph (re)computation formulas.
@app.command(name="compute")
def cmd_kgraph_compute(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
) -> None:
    """Execute cache formulas and update the scores matrix."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Run the full set of cache computation formulas through the typed
    # repository.
    formula_repo = build_formula_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    formula_repo.apply_calculated_field_formulas(actions=("commit",))
    formula_repo.materialize_views(actions=("commit",))
    formula_repo.apply_traversals(actions=("commit",))
    formula_repo.apply_scoring_formulas(actions=("commit",))

    # Only after all formulas finish, load active typeflags and take one pending
    # source snapshot. Expiry flags stay set throughout this command; rollover owns
    # their later closure and no end-of-compute reset is performed here.
    scope = build_processing_scope(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
    )
    change_repo = build_change_tracking_repository(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        verbose       = verbose,
    )
    pending_sources = change_repo.load_pending_score_sources(scope)
    scores_repo = build_scoresmatrix_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, scores_config=cli_ctx.scores_config, verbose=verbose)
    selected_pairs = scores_repo.select_matrix_pairs(scope)
    consolidation_params = ScoreConsolidationParams()
    native_params = PoweredCosineParams(
        use_idf             = True,
        alpha               = 1.5,
        min_concept_score   = consolidation_params.score_threshold,
        min_shared_concepts = 8,
        min_similarity      = 0.0,
        top_n               = 50,
    )

    # Ordinary configured pairs and Category,Category use the validated native IDF
    # family. Other established ontology-copy branches explicitly target AS_RUST while
    # retaining their existing source scores; no snapshot backfill runs in this command.
    # Empty pending pairs skip native construction entirely, avoiding corpus reads,
    # native imports/scoring, and invalidating transactions instead of doing full runs.
    native_operations = None
    for type_pair in selected_pairs:
        canonical = type_pair.canonical_order
        native_family = canonical.as_tuple == ('Category', 'Category') or not canonical.is_ontology_tuple
        if not native_family:
            # Object-to-ontology and Concept-Concept are the documented copy flows.
            # Curated-area self-pairs retain their separate legacy branch rather than
            # being mislabeled as native scores or given fabricated copy metadata.
            copied_ontology_family = (
                canonical.as_tuple == ('Concept', 'Concept')
                or (canonical.is_ontology_tuple and canonical.from_object_type != canonical.to_object_type)
            )
            scores_repo.consolidate_matrix(
                type_pair          = canonical,
                params             = consolidation_params,
                update_averages    = True,
                actions            = ('commit',),
                destination_suffix = '_RUST' if copied_ontology_family else '',
            )
            continue

        # Give each pair only its own typed endpoint IDs so unrelated pending types
        # cannot trigger or broaden this calculation. None remains a legacy full-run
        # marker in devtools, but is never substituted for an empty production snapshot.
        pair_pending = {
            object_type: pending_sources.get(object_type, ())
            for object_type in dict.fromkeys(canonical.as_tuple)
        }
        if not any(pair_pending.values()):
            continue
        if native_operations is None:
            native_operations = build_rust_scoresmatrix_operations(
                db            = cli_ctx.db,
                global_config = cli_ctx.global_config,
                scores_config = cli_ctx.scores_config,
                verbose       = verbose,
            )
        native_operations.update_object_pair(
            type_pair               = canonical,
            params                  = native_params,
            actions                 = ('commit',),
            pending_sources_by_type = pair_pending,
        )

# Public Method: (Re)build and patch database for Graph Search.
@app.command(name="patch")
def cmd_kgraph_patch(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
) -> None:
    """Build and patch index field tables."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Build the staging tables, then patch, through the typed operation.
    patch_ops = build_index_patch_operations(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
        scores_config = cli_ctx.scores_config,
        verbose       = verbose,
    )
    typeflags_repo = build_typeflags_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    flags = typeflags_repo.load()
    patch_ops.build(flags=flags, actions=("commit",))
    patch_ops.patch(flags=flags, actions=("commit",))

# Public Method: Prune orphan nodes, loose edges, and small islands from the knowledge graph.
@app.command(name="prune")
def cmd_kgraph_prune(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    use_cache: Annotated[bool, typer.Option("--use-cache", help="Use the cached largest connected graph instead of recalculating.")] = False,
    eval_mode: Annotated[bool, typer.Option("--eval", help="Preview mode: count deletions, no destructive writes. Overrides --actions.")] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "commit",
) -> None:
    """Prune the knowledge graph."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj
    integrity_repo = build_index_integrity_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)

    # The --eval flag is a shorthand for a side-effect-free preview run; it
    # overrides --actions so destructive modes always stay opt-in.
    action_set = ("print", "eval") if eval_mode else parse_actions(actions)
    integrity_repo.delete_loose_ends(
        refresh_graph = not use_cache,
        actions       = action_set,
    )

# Public Method: Test for output data integrity based on different heuristics
@app.command(name="integrity")
def cmd_kgraph_integrity(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
) -> None:
    """Test for output data integrity."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj
    # integrity_repo = build_index_integrity_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    # integrity_repo.delete_loose_ends(
    #     refresh_graph = True,
    #     actions       = ("commit",),
    # )

# Public Method: Generate graph index for ElasticSearch.
@app.command(name="index")
def cmd_kgraph_index(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    index_name: Annotated[str, typer.Option("--index-name", "-n", help="Index name on ElasticSearch.")] = f"graphsearch_test_{date.today().isoformat()}",
    replace_existing: Annotated[bool, typer.Option("--replace-existing", "-r", help="Replace existing local cache and index files.")] = False,
    force_replace: Annotated[bool, typer.Option("--force-replace", "-f", help="Force replace without prompting.")] = False,
    from_cache: Annotated[bool, typer.Option("--from-cache", "-c", help="Import index file from existing local cache.")] = False,
    ignore_warnings: Annotated[bool, typer.Option("--ignore-warnings", "-i", help="Ignore warning messages.")] = False,
) -> None:
    """Generate graph index for ElasticSearch and import it."""
    cli_ctx: CLIContext = ctx.obj
    index_date = index_name.split("_")[-1]

    # Generate through the typed export repository: the local cache unless
    # the caller only wants the index file, then the import folder.
    export_repo = build_searchindex_export_repository(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
        verbose       = verbose,
    )
    if not from_cache:
        export_repo.generate_local_cache(
            index_date       = index_date,
            ignore_warnings  = ignore_warnings,
            replace_existing = replace_existing,
            force_replace    = force_replace,
        )
    # The adapter returns the folder it generated, resolving the export path
    # against the repository root the same way the retired legacy constant did.
    input_folder = export_repo.generate_index_folder(
        index_date       = index_date,
        ignore_warnings  = ignore_warnings,
        replace_existing = replace_existing,
        force_replace    = force_replace,
    )

    # Import the generated index folder into ElasticSearch.
    cli_ctx.es.import_index_from_folder(
        engine_name      = env,
        input_folder     = input_folder,
        rename_to        = index_name,
        replace_existing = replace_existing,
        force            = force_replace,
        chunk_size       = 1000,
    )
