# graphregistry/entrypoints/cli/commands/cmd_devtools.py
# Expose low-level cache, airflow, and index workflows for advanced operators.
# Native experiments and manual ontology snapshots are explicit opt-ins; legacy
# score-matrix commands retain their historical targets unless production opts in.
from __future__ import annotations
from datetime import date, timedelta
from typing import Annotated, Literal
import typer
from tabulate import tabulate
from graphregistry.common.auxfcn import print_colour
from graphregistry.domain.models.pipeline.mdl_policies import ExpirationPolicy
from graphregistry.domain.models.pipeline.mdl_scores import PoweredCosineParams, ScoreConsolidationParams
from graphregistry.domain.models.pipeline.mdl_stats import PropagationStats
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair
from graphregistry.entrypoints.cli.commands.cmd_data import _load_json_input
from graphregistry.entrypoints.cli.common import DEFAULT_ENV, EnvOption, VerboseOption, parse_actions
from graphregistry.entrypoints.cli.context import CLIContext
from graphregistry.entrypoints.cli.dependencies import (
    build_cacheprojection_repository,
    build_change_tracking_repository,
    build_formula_repository,
    build_index_integrity_repository,
    build_index_patch_operations,
    build_processing_scope,
    build_searchindex_export_repository,
    build_registry_operations_from_cli,
    build_rust_scoresmatrix_operations,
    build_scoresmatrix_repository,
    build_typeflags_repository,
)
from graphregistry.entrypoints.mappers import SpecMapper

# Create the Typer sub-app for advanced developer commands.
app = typer.Typer(help="Low-level building blocks for advanced users.")

#================================================================#
# Function Group: Rendering helper                               #
#================================================================#

# Internal Function: Render the propagation summary in the legacy tabulate
# format: one row per target table with its would-be-flagged total, skipped
# entirely when nothing was evaluated.
def _print_propagation_summary(stats: list[PropagationStats]) -> None:
    if not stats:
        return

    # Aggregate the per-query stats by target, summing the counts of the
    # multiple directions/batches that share one table.
    totals: dict[str, int] = {}
    for stat in stats:
        totals[stat.target] = totals.get(stat.target, 0) + stat.rows_flagged

    # Frame the summary with blank lines and a banner so it stands out from
    # the per-command output above it.
    print('')
    print_colour("📊 PROPAGATION SUMMARY", colour='white', background='black', style='bold')
    print(tabulate(
        [[target, total] for target, total in totals.items()],
        headers   = ['target', 'rows_flagged'],
        tablefmt  = 'fancy_grid',
        showindex = False,
    ))
    print('')

#================================================================#
# Function Group: data-* commands                                #
#================================================================#

# Public Method: Save node(s) or edge(s) from a JSON file.
@app.command(name="data-save")
def cmd_devtools_data_save(
    ctx: typer.Context,
    json_file: Annotated[str, typer.Argument(help="Path to the JSON save file.")],
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Save node(s) or edge(s) from a JSON file."""
    from graphregistry.entrypoints.cli.commands.cmd_data import (
        _is_edge,
        _is_edge_list,
        _is_node,
        _is_node_list,
        _unwrap_edge,
        _unwrap_edge_list,
        _unwrap_node,
        _unwrap_node_list,
    )

    # Declare the cli_ctx data structure.
    cli_ctx: CLIContext = ctx.obj
    payload = _load_json_input(json_file)
    node_ops, edge_ops = build_registry_operations_from_cli(ctx=cli_ctx, env=env, verbose=verbose)
    action_set = parse_actions(actions)

    # Handle the conditional case.
    if _is_node(payload):
        node = SpecMapper.from_node_spec(_unwrap_node(payload))
        node_ops.save(node, actions=action_set)
    elif _is_edge(payload):
        edge = SpecMapper.from_edge_spec(_unwrap_edge(payload))
        edge_ops.save(edge, actions=action_set)
    elif _is_node_list(payload):
        node_list = SpecMapper.from_node_list_spec(_unwrap_node_list(payload))
        node_ops.save_many(node_list, actions=action_set)
    elif _is_edge_list(payload):
        edge_list = SpecMapper.from_edge_list_spec(_unwrap_edge_list(payload))
        edge_ops.save_many(edge_list, actions=action_set)
    else:
        raise typer.BadParameter("JSON file must contain a node, edge, node_list, or edge_list.")

# Public Method: Delete node(s) or edge(s) from a JSON file.
@app.command(name="data-delete")
def cmd_devtools_data_delete(
    ctx: typer.Context,
    json_file: Annotated[str, typer.Argument(help="Path to the JSON key file.")],
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Delete node(s) or edge(s) from a JSON file."""
    from graphregistry.entrypoints.cli.commands.cmd_data import (
        _is_edge_key,
        _is_edge_key_list,
        _is_node_key,
        _is_node_key_list,
        _unwrap_key,
        _unwrap_key_list,
    )

    # Declare the cli_ctx data structure.
    cli_ctx: CLIContext = ctx.obj
    payload = _load_json_input(json_file)
    node_ops, edge_ops = build_registry_operations_from_cli(ctx=cli_ctx, env=env, verbose=verbose)
    action_set = parse_actions(actions)

    # Handle the conditional case.
    if _is_node_key(payload):
        node_key = SpecMapper.from_node_key_spec(_unwrap_key(payload))
        node_ops.delete(node_key, actions=action_set)
    elif _is_edge_key(payload):
        edge_key = SpecMapper.from_edge_key_spec(_unwrap_key(payload))
        edge_ops.delete(edge_key, actions=action_set)
    elif _is_node_key_list(payload):
        node_key_list = SpecMapper.from_node_key_list_spec(_unwrap_key_list(payload))
        node_ops.delete_many(node_key_list, actions=action_set)
    elif _is_edge_key_list(payload):
        edge_key_list = SpecMapper.from_edge_key_list_spec(_unwrap_key_list(payload))
        edge_ops.delete_many(edge_key_list, actions=action_set)
    else:
        raise typer.BadParameter("JSON file must contain a node key, edge key, or key list.")

#================================================================#
# Function Group: airflow-* commands                             #
#================================================================#

# Public Method: Inspect or reset 'to_process' flags across Airflow tables.
@app.command(name="airflow-inspect-to-process")
def cmd_devtools_airflow_inspect_to_process(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    count: Annotated[bool, typer.Option("--count", help="Count rows with to_process=1 in each Airflow table.")] = False,
    reset: Annotated[bool, typer.Option("--reset", help="Set to_process=0 for all rows currently marked to_process=1.")] = False,
) -> None:
    """Inspect or reset the Airflow 'to_process' flags across Airflow tables."""
    cli_ctx: CLIContext = ctx.obj
    glbcfg = cli_ctx.global_config
    db = cli_ctx.db

    # Prepare list_of_tables for the following steps.
    list_of_tables = [
        table_name
        for table_name in db.get_tables_in_schema(engine_name=env, schema_name=glbcfg.schema_airflow)
        if "to_process" in db.get_column_names(engine_name=env, schema_name=glbcfg.schema_airflow, table_name=table_name)
    ]

    # Handle the conditional case.
    if count:
        print(f"\n{'-'*78}\ntable_name{' '*(64 - len('table_name') + 2)}n_to_process\n{'-'*78}")
        for table_name in list_of_tables:
            n = db.count_rows_in_table(
                engine_name  = env,
                schema_name  = glbcfg.schema_airflow,
                table_name   = table_name,
                where_clause = "to_process = 1",
            )
            print(f"{table_name} {'.'*(64 - len(table_name))} {n}")
        print("-" * 78 + "\n")

    # Continue with the next step.
    elif reset:
        for table_name in list_of_tables:
            print(f"⚙️  Processing table: {table_name} ...")
            db.set_cells(
                engine_name = env,
                schema_name = glbcfg.schema_airflow,
                table_name  = table_name,
                set         = [("to_process", 0)],
                where       = [("to_process", 1)],
                verbose     = False,
            )

# Public Method: Reset orchestrator 'to_process' flags across Registry tables.
@app.command(name="airflow-reset")
def cmd_devtools_airflow_reset(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    options: Annotated[str, typer.Option("--options", help="Comma-separated options: typeflags,airflow,traversals,cache.")] = "typeflags,airflow",
) -> None:
    """Reset orchestrator 'to_process' flags across Registry tables."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj
    option_set = tuple(o.strip() for o in options.split(",") if o.strip())

    # Deactivate the typeflags through the typed repository when requested.
    if "typeflags" in option_set:
        typeflags_repo = build_typeflags_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
        typeflags_repo.reset()

    # Clear the airflow tracking flags through the typed repository when requested.
    if "airflow" in option_set:
        change_repo = build_change_tracking_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
        change_repo.clear_all_flags()

    # Clear the cache and traversals projection flags through the typed repository.
    cache_repo = build_cacheprojection_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, index_config=cli_ctx.index_config, verbose=verbose)
    cache_repo.reset_flags(
        include_cache      = "cache" in option_set,
        include_traversals = "traversals" in option_set,
    )

# Public Method: Update object checksums based on typeflag activation.
@app.command(name="airflow-update-checksums")
def cmd_devtools_airflow_update_checksums(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "commit",
) -> None:
    """Update object checksums based on typeflag activation."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj
    change_repo = build_change_tracking_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    scope = build_processing_scope(
        db                    = cli_ctx.db,
        global_config         = cli_ctx.global_config,
        index_config          = cli_ctx.index_config,
        restrict_to_indexable = True,
    )
    change_repo.update_current_checksums(scope=scope, actions=parse_actions(actions))

# Public Method: Mark objects as expired based on last cached date.
@app.command(name="airflow-expire")
def cmd_devtools_airflow_expire(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    fields: Annotated[bool, typer.Option("--fields", help="Include 'fields changed' Airflow tables.")] = False,
    scores: Annotated[bool, typer.Option("--scores", help="Include 'scores expired' Airflow table.")] = False,
    types: Annotated[str | None, typer.Option("--types", help="Comma-separated object types to restrict expiration to.")] = "Exercise,Notebook",
    older_than: Annotated[int, typer.Option("--older-than", help="Expire objects last cached more than N days ago.")] = 300,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "commit",
) -> None:
    """Mark objects as expired (has_expired=1) based on when they were last cached."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Prepare include_fields for the following steps.
    include_fields = fields or not scores
    include_scores = scores or not fields
    object_types = [t.strip() for t in types.split(",") if t.strip()] if types else None

    # Continue with the next step through the typed repository.
    change_repo = build_change_tracking_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    scope = build_processing_scope(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
    )
    policy = ExpirationPolicy(
        older_than     = timedelta(days=older_than),
        limit_per_type = None,
        include_fields = include_fields,
        include_scores = include_scores,
        include_nodes  = False,
        include_edges  = False,
        object_types   = object_types,
    )
    change_repo.apply_expiration(policy=policy, scope=scope, count_only=False, actions=parse_actions(actions))

# Public Method: Refresh 'to_process' flags.
@app.command(name="airflow-refresh")
def cmd_devtools_airflow_refresh(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    limit_per_type: Annotated[int, typer.Option("--limit-per-type", help="Maximum number of objects to refresh per document type.")] = 1000,
) -> None:
    """Refresh 'to_process' flags based on changed checksums, expired dates, and/or new objects."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj
    change_repo = build_change_tracking_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    scope = build_processing_scope(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
    )
    change_repo.refresh_flags(scope=scope, limit_per_type=limit_per_type)

# Public Method: Propagate 'to_process' flags to cache tables.
@app.command(name="airflow-propagate")
def cmd_devtools_airflow_propagate(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    fields: Annotated[bool, typer.Option("--fields", help="Propagate fields-changed flags only.")] = False,
    scores: Annotated[bool, typer.Option("--scores", help="Propagate scores-expired flags only.")] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Propagate Airflow 'to_process' flags to graph_cache tables."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Prepare include_fields for the following steps.
    include_fields = fields or not scores
    include_scores = scores or not fields

    # Continue with the next step through the typed repository.
    cache_repo = build_cacheprojection_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, index_config=cli_ctx.index_config, verbose=verbose)
    scope = build_processing_scope(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
    )
    stats = cache_repo.propagate(
        scope          = scope,
        include_fields = include_fields,
        include_scores = include_scores,
        actions        = parse_actions(actions),
    )

    # Render the propagation summary so the eval counts name the tables they
    # belong to; the repository previously returned them unrendered.
    _print_propagation_summary(stats)

#================================================================#
# Function Group: cache-* commands                               #
#================================================================#

# Public Method: Execute cache SQL formulas.
@app.command(name="cache-formulas-update")
def cmd_devtools_cache_formulas_update(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    formulas: Annotated[str, typer.Option("--formulas", help="Comma-separated formulas: reset,fields,views,traversals,scores.")] = "reset,fields,views,traversals,scores",
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Execute cache SQL formulas."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Apply the selected formula families through the typed repository.
    formula_repo = build_formula_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    action_set = parse_actions(actions)
    formula_set = tuple(f.strip() for f in formulas.split(",") if f.strip())

    # Handle the conditional case.
    if "reset" in formula_set and "commit" in action_set:
        formula_repo.apply_data_reset_formulas(actions=action_set)
    if "fields" in formula_set and "commit" in action_set:
        formula_repo.apply_calculated_field_formulas(actions=action_set)
    if "views" in formula_set:
        formula_repo.materialize_views(actions=action_set)
    if "traversals" in formula_set and "commit" in action_set:
        formula_repo.apply_traversals(actions=action_set)
    if "scores" in formula_set and "commit" in action_set:
        formula_repo.apply_scoring_formulas(actions=action_set)

# Public Method: Recalculate the scores matrix.
@app.command(name="cache-scores-matrix")
def cmd_devtools_cache_scores_matrix(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Recalculate the scores matrix."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj
    scores_repo = build_scoresmatrix_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, scores_config=cli_ctx.scores_config, verbose=verbose)
    scope = build_processing_scope(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
    )
    scores_repo.update_matrix(
        scope   = scope,
        params  = ScoreConsolidationParams(),
        actions = parse_actions(actions),
    )

# Public Function: Manually project a complete legacy Ontology_AS snapshot into the
# Rust ontology matrix without recomputing relationships. This command is intentionally
# separate from compute so a stale platform snapshot cannot overwrite fresh native work.
@app.command(name="cache-ontology-rust-copy")
def cmd_devtools_cache_ontology_rust_copy(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Copy legacy ontology adjusted scores into the Rust schema without normalization."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Reject invalid action names before dependency construction creates any clients.
    action_set = parse_actions(actions)
    scores_repo = build_scoresmatrix_repository(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        scores_config = cli_ctx.scores_config,
        verbose       = verbose,
    )

    # The repository owns the four-column-key idempotent upsert and reports its target;
    # eval counts the complete source while print/eval modes issue no migration write.
    stats = scores_repo.migrate_legacy_ontology_as_rust(actions=action_set)
    _print_propagation_summary([stats])

# Public Function: Recalculate neighbours for a canonical object-type pair through
# the sparse scorer and publish only its comparison matrices ending in _RUST.
@app.command(name="cache-scores-matrix-rust")
def cmd_devtools_cache_scores_matrix_rust(
    ctx: typer.Context,
    courses: Annotated[str, typer.Option("--source-ids", "--courses", help="Comma-separated source object IDs; empty means all of the source type.")] = "",
    from_object_type: Annotated[str, typer.Option("--from-object-type", help="Canonical source type (default: Course).")] = "Course",
    to_object_type: Annotated[str, typer.Option("--to-object-type", help="Canonical target type (default: Course).")] = "Course",
    alpha: Annotated[float, typer.Option("--alpha", help="Positive exponent applied to every concept score.")] = 1.5,
    idf: Annotated[bool, typer.Option("--idf/--no-idf", help="Weight concepts by inverse frequency in the selected object population (default: enabled).")] = True,
    min_concept_score: Annotated[float, typer.Option("--min-concept-score", help="Minimum active object-concept score.")] = 0.1,
    min_shared_concepts: Annotated[int, typer.Option("--min-shared-concepts", help="Required distinct common concepts.")] = 8,
    min_similarity: Annotated[float, typer.Option("--min-similarity", help="Minimum normalized cosine score; 0 disables it.")] = 0.0,
    top_n: Annotated[int, typer.Option("--top-n", help="Neighbours per source; 0 keeps all valid pairs.", min=0)] = 50,
    source_batch_size: Annotated[int, typer.Option("--source-batch-size", help="Sources scored and published per batch; smaller values limit result memory but slow execution.", min=1)] = 128,
    progress_mode: Annotated[Literal['bar', 'lines'], typer.Option("--progress-mode", help="Native progress: interactive bar (default) or timestamped nohup-friendly 10% lines.")] = 'bar',
    execution_backend: Annotated[Literal['in_memory', 'disk_backed'] | None, typer.Option("--execution-backend", help="Corpus engine: YAML default, in_memory, or disk_backed (CLI overrides YAML).")] = None,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Calculate exact cosine neighbours through the native Rust scorer."""
    cli_ctx: CLIContext = ctx.obj
    source_ids = tuple(course.strip() for course in courses.split(",") if course.strip()) if courses else None
    operations = build_rust_scoresmatrix_operations(
        db                = cli_ctx.db,
        global_config     = cli_ctx.global_config,
        scores_config     = cli_ctx.scores_config,
        engine_name       = env,
        verbose           = verbose,
        source_batch_size = source_batch_size,
        progress_mode     = progress_mode,
        execution_backend = execution_backend,
    )
    stats = operations.update_object_pair(
        type_pair = EdgeTypePair(
            from_object_type = from_object_type,
            to_object_type   = to_object_type,
        ),
        params = PoweredCosineParams(
            use_idf             = idf,
            alpha               = alpha,
            min_concept_score   = min_concept_score,
            min_shared_concepts = min_shared_concepts,
            min_similarity      = min_similarity,
            top_n               = None if top_n == 0 else top_n,
        ),
        source_object_ids = source_ids,
        actions           = parse_actions(actions),
    )

    # Keep the CLI summary independent of adapter logging and truthful when an
    # eval-only run produced candidates without persisting either matrix.
    print(f"Rust associations loaded: {stats.input_associations}")
    print(f"Rust ranked pairs: {stats.ranked_pairs}")
    print(f"Rust persisted canonical pairs: {stats.persisted_pairs}")

#================================================================#
# Function Group: index-* commands                               #
#================================================================#

# Public Method: Build up and/or update index field tables.
@app.command(name="index-build")
def cmd_devtools_index_build(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Build up and/or update index field tables."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Build the staging tables through the typed operation.
    patch_ops = build_index_patch_operations(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
        scores_config = cli_ctx.scores_config,
        verbose       = verbose,
    )
    typeflags_repo = build_typeflags_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    patch_ops.build(flags=typeflags_repo.load(), actions=parse_actions(actions))

# Public Method: Apply vertical and horizontal patching to index tables.
@app.command(name="index-patch")
def cmd_devtools_index_patch(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Apply vertical and horizontal patching to all index tables."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Run the full patch cycle through the typed operation.
    patch_ops = build_index_patch_operations(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
        scores_config = cli_ctx.scores_config,
        verbose       = verbose,
    )
    typeflags_repo = build_typeflags_repository(db=cli_ctx.db, global_config=cli_ctx.global_config, verbose=verbose)
    patch_ops.patch(flags=typeflags_repo.load(), actions=parse_actions(actions))

# Public Method: Delete loose ends from cache/graphsearch tables.
@app.command(name="index-delete-loose-ends")
def cmd_devtools_index_delete_loose_ends(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    use_cache: Annotated[bool, typer.Option("--use-cache", help="Use the cached largest connected graph instead of recalculating.")] = False,
    eval_mode: Annotated[bool, typer.Option("--eval", help="Preview mode: count deletions, no destructive writes. Overrides --actions.")] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "print,eval,commit",
) -> None:
    """Delete loose ends from cache and graphsearch index tables."""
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

# Public Method: Generate ElasticSearch index files from MySQL.
@app.command(name="index-es-generate")
def cmd_devtools_index_es_generate(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    index_date: Annotated[str, typer.Option("--index-date", help="Date of the ElasticSearch index (YYYY-MM-DD).")] = date.today().isoformat(),
    ignore_warnings: Annotated[bool, typer.Option("--ignore-warnings", "-i", help="Ignore warning messages.")] = False,
    replace_existing: Annotated[bool, typer.Option("--replace-existing", "-r", help="Replace existing local cache and index files.")] = False,
    force_replace: Annotated[bool, typer.Option("--force-replace", "-f", help="Force replace without prompting.")] = False,
    local_cache_only: Annotated[bool, typer.Option("--local-cache-only", "-lco", help="Generate local cache only.")] = False,
    index_file_only: Annotated[bool, typer.Option("--index-file-only", "-ifo", help="Generate index file only (from existing local cache).")] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "commit",
) -> None:
    """Generate ElasticSearch index files from MySQL."""
    del env  # Registry uses the configured environment internally.
    cli_ctx: CLIContext = ctx.obj

    # Generate through the typed export repository.
    export_repo = build_searchindex_export_repository(
        db            = cli_ctx.db,
        global_config = cli_ctx.global_config,
        index_config  = cli_ctx.index_config,
        verbose       = verbose,
    )

    # Handle the conditional case.
    if not index_file_only:
        export_repo.generate_local_cache(
            index_date       = index_date,
            ignore_warnings  = ignore_warnings,
            replace_existing = replace_existing,
            force_replace    = force_replace,
        )

    # Handle the conditional case.
    if not local_cache_only:
        export_repo.generate_index_folder(
            index_date       = index_date,
            ignore_warnings  = ignore_warnings,
            replace_existing = replace_existing,
            force_replace    = force_replace,
        )

# Public Method: Import an ElasticSearch index from a local folder.
@app.command(name="index-es-import")
def cmd_devtools_index_es_import(
    ctx: typer.Context,
    env: Annotated[str, EnvOption()] = DEFAULT_ENV,
    verbose: Annotated[bool, VerboseOption()] = False,
    input_folder: Annotated[str | None, typer.Option("--input-folder", help="Input folder containing the exported index.")] = None,
    rename_to: Annotated[str | None, typer.Option("--rename-to", help="Rename index to this name on target server.")] = None,
    chunk_size: Annotated[int, typer.Option("--chunk-size", help="Number of documents to import per batch.")] = 1000000,
    replace_existing: Annotated[bool, typer.Option("--replace-existing", "-r", help="Replace existing files in the output folder.")] = False,
    force: Annotated[bool, typer.Option("--force", "-f", help="Force replace without prompting for confirmation.")] = False,
    actions: Annotated[str, typer.Option("--actions", help="Comma-separated actions: print,eval,commit.")] = "commit",
) -> None:
    """Import an ElasticSearch index from a local folder."""
    cli_ctx: CLIContext = ctx.obj
    es = cli_ctx.es

    # Handle the conditional case.
    if input_folder is None:
        raise typer.BadParameter("--input-folder is required.")

    # Handle the conditional case.
    if rename_to is None:
        rename_to = __import__("os").path.basename(input_folder)

    # Continue with the next step.
    es.import_index_from_folder(
        engine_name      = env,
        input_folder     = input_folder,
        rename_to        = rename_to,
        chunk_size       = chunk_size,
        replace_existing = replace_existing,
        force            = force,
    )
