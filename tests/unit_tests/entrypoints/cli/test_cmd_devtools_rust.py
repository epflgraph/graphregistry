# graphregistry/tests/unit_tests/entrypoints/cli/test_cmd_devtools_rust.py
"""Verify the opt-in Rust CLI parses metric scope and leaves legacy wiring alone."""
from __future__ import annotations
from unittest.mock import MagicMock, patch
import pytest
import typer
from typer.testing import CliRunner
from graphregistry.domain.models.pipeline.mdl_scores import RustScoresMatrixStats
from graphregistry.domain.models.pipeline.mdl_stats import PropagationStats
from graphregistry.entrypoints.cli.commands.cmd_devtools import cmd_devtools_cache_ontology_rust_copy, cmd_devtools_cache_scores_matrix_rust

# Public Function: Invoke the command directly with mocked construction and verify
# both source IDs, the selected engine, evaluation actions, and scalar metric input.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_dispatches_focused_powered_cosine(mock_builder) -> None:
    context = MagicMock()
    operations = MagicMock()
    operations.update_object_pair.return_value = RustScoresMatrixStats(
        input_associations=20, ranked_pairs=2, persisted_pairs=0,
    )
    mock_builder.return_value = operations

    # No config files are read from the mock context and eval guarantees that the
    # fake operation represents a candidate-only run.
    cmd_devtools_cache_scores_matrix_rust(
        context,
        courses             = 'MICRO-110, CS-422',
        alpha               = 1.25,
        min_concept_score   = 0.15,
        min_shared_concepts = 5,
        min_similarity      = 0.2,
        top_n               = 25,
        source_batch_size   = 17,
        progress_mode       = 'lines',
        env                 = 'coresrv',
        verbose             = False,
        actions             = 'eval',
    )

    # The command trims source IDs while preserving their requested order.
    mock_builder.assert_called_once()
    assert mock_builder.call_args.kwargs['engine_name'] == 'coresrv'
    assert mock_builder.call_args.kwargs['source_batch_size'] == 17
    assert mock_builder.call_args.kwargs['progress_mode'] == 'lines'
    call = operations.update_object_pair.call_args.kwargs
    assert call['source_object_ids'] == ('MICRO-110', 'CS-422')
    assert call['actions'] == ('eval',)
    assert call['type_pair'].as_tuple == ('Course', 'Course')
    assert call['params'].alpha == 1.25
    assert call['params'].min_concept_score == 0.15
    assert call['params'].min_shared_concepts == 5
    assert call['params'].min_similarity == 0.2
    assert call['params'].top_n == 25

# Public Function: Verify an empty source selector and top_n=0 become the explicit
# full-snapshot/unbounded-pair values understood by the native scoring contract.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_maps_full_and_unbounded_options(mock_builder) -> None:
    context = MagicMock()
    operations = MagicMock()
    operations.update_object_pair.return_value = RustScoresMatrixStats()
    mock_builder.return_value = operations

    # Full-map construction overrides only top_n/actions while retaining the tested
    # IDF alpha, support threshold, and no-cutoff production experiment defaults.
    cmd_devtools_cache_scores_matrix_rust(context, top_n=0, actions='print')

    # None source IDs means all courses; None top_n means no truncation per source.
    call = operations.update_object_pair.call_args.kwargs
    assert call['source_object_ids'] is None
    assert call['params'].top_n is None
    assert call['params'].alpha == 1.5
    assert call['params'].use_idf is True
    assert call['params'].min_concept_score == 0.1
    assert call['params'].min_shared_concepts == 8
    assert call['params'].min_similarity == 0.0
    assert call['actions'] == ('print',)
    assert mock_builder.call_args.kwargs['source_batch_size'] == 128
    assert mock_builder.call_args.kwargs['progress_mode'] == 'bar'

# Public Function: Verify users can still request the unweighted cosine baseline
# without editing metric policy or invoking the legacy matrix implementation.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_allows_disabling_idf(mock_builder) -> None:
    context = MagicMock()
    operations = MagicMock()
    operations.update_object_pair.return_value = RustScoresMatrixStats()
    mock_builder.return_value = operations

    # Disabling IDF is the only change from the recommended default experiment.
    cmd_devtools_cache_scores_matrix_rust(context, idf=False, actions=('eval'))
    call = operations.update_object_pair.call_args.kwargs
    assert call['params'].use_idf is False
    assert call['params'].metric == 'cosine'
    assert call['actions'] == ('eval',)

# Public Function: Verify the command forwards a configured cross-type population
# pair and its concrete node IDs instead of silently treating every type as Course.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_supports_other_type_pairs(mock_builder) -> None:
    context = MagicMock()
    operations = MagicMock()
    operations.update_object_pair.return_value = RustScoresMatrixStats()
    mock_builder.return_value = operations

    # A focused research example also verifies scores_config propagation, required
    # to route Person-Publication rows into the Research _RUST matrix family.
    cmd_devtools_cache_scores_matrix_rust(
        context,
        courses          = 'person-1',
        from_object_type = 'Person',
        to_object_type   = 'Publication',
        actions          = 'eval',
    )
    assert mock_builder.call_args.kwargs['scores_config'] is context.obj.scores_config
    call = operations.update_object_pair.call_args.kwargs
    assert call['type_pair'].as_tuple == ('Person', 'Publication')
    assert call['source_object_ids'] == ('person-1',)

# Public Function: Verify Typer rejects anything except the exact bar/lines options
# before dependency construction could create runtime clients or start native work.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_rejects_invalid_progress_mode(mock_builder) -> None:
    app = typer.Typer()
    app.command(name='cache-scores-matrix-rust')(cmd_devtools_cache_scores_matrix_rust)

    # Standalone parsing avoids the root callback's database-backed context entirely.
    result = CliRunner().invoke(
        app, ['cache-scores-matrix-rust', '--progress-mode', 'verbose'],
    )
    assert result.exit_code == 2
    assert 'bar' in result.output
    assert 'lines' in result.output
    mock_builder.assert_not_called()

# Public Function: Verify the explicit execution override reaches dependency wiring
# unchanged so CLI > YAML precedence is resolved once, before any corpus extraction.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_forwards_execution_backend_override(mock_builder) -> None:
    mock_builder.return_value.update_object_pair.return_value = RustScoresMatrixStats()

    # Direct invocation avoids a real database client while exercising the new option.
    cmd_devtools_cache_scores_matrix_rust(
        MagicMock(), execution_backend='disk_backed', actions='eval', progress_mode='lines',
    )

    # The builder receives both the backend override and established progress policy.
    assert mock_builder.call_args.kwargs['execution_backend'] == 'disk_backed'
    assert mock_builder.call_args.kwargs['progress_mode'] == 'lines'

# Public Function: Verify Typer accepts only the exact backend names before construction.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_rejects_invalid_execution_backend(mock_builder) -> None:
    app = typer.Typer()
    app.command(name='cache-scores-matrix-rust')(cmd_devtools_cache_scores_matrix_rust)

    # The standalone parser rejects unknown spellings without loading repository code.
    result = CliRunner().invoke(
        app, ['cache-scores-matrix-rust', '--execution-backend', 'sqlite'],
    )
    assert result.exit_code == 2
    assert 'in_memory' in result.output
    assert 'disk_backed' in result.output
    mock_builder.assert_not_called()

# Public Function: Verify the manual ontology-copy command parses safe preview actions,
# uses the legacy matrix repository, and forwards its resolved Rust target statistics.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_scoresmatrix_repository')
def test_ontology_rust_copy_command_dispatches_print_eval(mock_builder) -> None:
    context = MagicMock()
    repository = mock_builder.return_value
    repository.migrate_legacy_ontology_as_rust.return_value = PropagationStats(
        target       = 'graph_cache.Edges_N_Object_N_Object_T_ScoresMatrix_Ontology_AS_RUST',
        rows_flagged = 11,
    )

    # Direct invocation exercises action parsing without creating a real database client.
    cmd_devtools_cache_ontology_rust_copy(context, actions='print,eval', verbose=True)

    # All collaborators and preview actions cross the command boundary unchanged.
    assert mock_builder.call_args.kwargs['db'] is context.obj.db
    assert mock_builder.call_args.kwargs['scores_config'] is context.obj.scores_config
    assert mock_builder.call_args.kwargs['verbose'] is True
    repository.migrate_legacy_ontology_as_rust.assert_called_once_with(actions=('print', 'eval'))

# Public Function: Verify commit is forwarded only when explicitly requested by actions.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_scoresmatrix_repository')
def test_ontology_rust_copy_command_dispatches_commit(mock_builder) -> None:
    repository = mock_builder.return_value
    repository.migrate_legacy_ontology_as_rust.return_value = PropagationStats(target='graph_cache.snapshot')

    # An explicit commit action is the only invocation mode forwarded by this call.
    cmd_devtools_cache_ontology_rust_copy(MagicMock(), actions='commit')

    # The repository receives exactly the requested write action.
    repository.migrate_legacy_ontology_as_rust.assert_called_once_with(actions=('commit',))

# Public Function: Verify malformed actions fail before repository construction, ensuring
# an invalid CLI invocation cannot accidentally trigger snapshot writes.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_scoresmatrix_repository')
def test_ontology_rust_copy_command_rejects_invalid_actions(mock_builder) -> None:
    with pytest.raises(typer.BadParameter):
        cmd_devtools_cache_ontology_rust_copy(MagicMock(), actions='commit,reset')

    # Parsing rejection occurs before any dependency can be built or invoked.
    mock_builder.assert_not_called()
