# graphregistry/tests/unit_tests/entrypoints/cli/test_cmd_devtools_rust.py
"""Verify the opt-in Rust CLI parses metric scope and leaves legacy wiring alone."""
from __future__ import annotations
from unittest.mock import MagicMock, patch
from graphregistry.domain.models.pipeline.mdl_scores import RustScoresMatrixStats
from graphregistry.entrypoints.cli.commands.cmd_devtools import cmd_devtools_cache_scores_matrix_rust

# Public Function: Invoke the command directly with mocked construction and verify
# both source IDs, the selected engine, evaluation actions, and scalar metric input.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_dispatches_focused_powered_cosine(mock_builder) -> None:
    context = MagicMock()
    operations = MagicMock()
    operations.update_course_course.return_value = RustScoresMatrixStats(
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
        env                 = 'coresrv',
        verbose             = False,
        actions             = 'eval',
    )

    # The command trims source IDs while preserving their requested order.
    mock_builder.assert_called_once()
    assert mock_builder.call_args.kwargs['engine_name'] == 'coresrv'
    call = operations.update_course_course.call_args.kwargs
    assert call['source_object_ids'] == ('MICRO-110', 'CS-422')
    assert call['actions'] == ('eval',)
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
    operations.update_course_course.return_value = RustScoresMatrixStats()
    mock_builder.return_value = operations

    # Full-map construction overrides only top_n/actions while retaining the tested
    # IDF alpha, support threshold, and no-cutoff production experiment defaults.
    cmd_devtools_cache_scores_matrix_rust(context, top_n=0, actions='print')

    # None source IDs means all courses; None top_n means no truncation per source.
    call = operations.update_course_course.call_args.kwargs
    assert call['source_object_ids'] is None
    assert call['params'].top_n is None
    assert call['params'].alpha == 1.5
    assert call['params'].use_idf is True
    assert call['params'].min_concept_score == 0.1
    assert call['params'].min_shared_concepts == 8
    assert call['params'].min_similarity == 0.0
    assert call['actions'] == ('print',)

# Public Function: Verify users can still request the unweighted cosine baseline
# without editing metric policy or invoking the legacy matrix implementation.
@patch('graphregistry.entrypoints.cli.commands.cmd_devtools.build_rust_scoresmatrix_operations')
def test_rust_command_allows_disabling_idf(mock_builder) -> None:
    context = MagicMock()
    operations = MagicMock()
    operations.update_course_course.return_value = RustScoresMatrixStats()
    mock_builder.return_value = operations

    # Disabling IDF is the only change from the recommended default experiment.
    cmd_devtools_cache_scores_matrix_rust(context, idf=False, actions=('eval'))
    call = operations.update_course_course.call_args.kwargs
    assert call['params'].use_idf is False
    assert call['params'].metric == 'cosine'
    assert call['actions'] == ('eval',)
