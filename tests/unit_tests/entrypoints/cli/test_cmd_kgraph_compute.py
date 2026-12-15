# graphregistry/tests/unit_tests/entrypoints/cli/test_cmd_kgraph_compute.py
# Verify production knowledge-graph computation keeps formula sequencing while
# replacing ordinary legacy matrices with pending-source native IDF scoring.
from __future__ import annotations
from unittest.mock import MagicMock, patch
from graphregistry.domain.models.pipeline.mdl_policies import ProcessingScope
from graphregistry.domain.models.values.mdl_typepairs import EdgeTypePair
from graphregistry.entrypoints.cli.commands.cmd_kgraph import cmd_kgraph_compute

# Public Function: Verify formulas precede typeflags and one pending snapshot, native
# calls use the validated IDF configuration, and only special ontology families keep
# legacy consolidation. No legacy ordinary calculation or flag reset may occur.
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_rust_scoresmatrix_operations')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_scoresmatrix_repository')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_change_tracking_repository')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_processing_scope')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_formula_repository')
def test_compute_orders_formulas_and_dispatches_native_pending_families(
    formula_builder, scope_builder, change_builder, scores_builder, rust_builder,
) -> None:
    events = []
    formula = formula_builder.return_value
    for method_name in (
        'apply_calculated_field_formulas',
        'materialize_views',
        'apply_traversals',
        'apply_scoring_formulas',
    ):
        getattr(formula, method_name).side_effect = lambda name=method_name, **_kwargs: events.append(name)
    scope = ProcessingScope()
    scope_builder.side_effect = lambda **_kwargs: events.append('typeflags') or scope
    change = change_builder.return_value
    pending = {'Category': ('cat-1',), 'Course': ('c-1',), 'Person': ('p-1',)}
    change.load_pending_score_sources.side_effect = lambda _scope: events.append('pending') or pending
    scores = scores_builder.return_value
    selected = [
        EdgeTypePair(from_object_type='Course', to_object_type='Course'),
        EdgeTypePair(from_object_type='Person', to_object_type='Course'),
        EdgeTypePair(from_object_type='Category', to_object_type='Category'),
        EdgeTypePair(from_object_type='Lecture', to_object_type='Exercise'),
        EdgeTypePair(from_object_type='Course', to_object_type='Category'),
        EdgeTypePair(from_object_type='Concept', to_object_type='Concept'),
        EdgeTypePair(from_object_type='Curated area', to_object_type='Curated area'),
    ]
    scores.select_matrix_pairs.side_effect = lambda _scope: events.append('select') or selected
    operations = rust_builder.return_value
    context = MagicMock()

    # Direct invocation exercises command orchestration without CLI, DB, or native I/O.
    cmd_kgraph_compute(context)

    # The four formula families retain their original sequence before all planning.
    assert events == [
        'apply_calculated_field_formulas',
        'materialize_views',
        'apply_traversals',
        'apply_scoring_formulas',
        'typeflags',
        'pending',
        'select',
    ]
    formula.apply_calculated_field_formulas.assert_called_once_with(actions=('commit',))
    formula.materialize_views.assert_called_once_with(actions=('commit',))
    formula.apply_traversals.assert_called_once_with(actions=('commit',))
    formula.apply_scoring_formulas.assert_called_once_with(actions=('commit',))

    # Exactly three nonempty supported pairs invoke native operations; the empty
    # Lecture/Exercise family neither builds a second operation nor triggers a full run.
    rust_builder.assert_called_once()
    assert 'source_batch_size' not in rust_builder.call_args.kwargs
    native_calls = operations.update_object_pair.call_args_list
    assert [call.kwargs['type_pair'].as_tuple for call in native_calls] == [
        ('Course', 'Course'),
        ('Course', 'Person'),
        ('Category', 'Category'),
    ]
    assert native_calls[0].kwargs['pending_sources_by_type'] == {'Course': ('c-1',)}
    assert native_calls[1].kwargs['pending_sources_by_type'] == {
        'Course': ('c-1',), 'Person': ('p-1',),
    }
    assert native_calls[2].kwargs['pending_sources_by_type'] == {'Category': ('cat-1',)}

    # Every direction inherits one immutable recommended IDF/threshold configuration.
    for call in native_calls:
        assert call.kwargs.get('source_object_ids') is None
        params = call.kwargs['params']
        assert params.use_idf is True
        assert params.alpha == 1.5
        assert params.min_concept_score == 0.1
        assert params.min_shared_concepts == 8
        assert params.min_similarity == 0.0
        assert params.top_n == 50
        assert call.kwargs['actions'] == ('commit',)

    # Established object-to-ontology and Concept copies explicitly select their Rust
    # projection. The separate Curated-area self branch remains untouched, and no manual
    # snapshot backfill is allowed to overwrite fresh production calculations.
    consolidated = [
        (call.kwargs['type_pair'].as_tuple, call.kwargs['destination_suffix'])
        for call in scores.consolidate_matrix.call_args_list
    ]
    assert consolidated == [
        (('Category', 'Course'), '_RUST'),
        (('Concept', 'Concept'), '_RUST'),
        (('Curated area', 'Curated area'), ''),
    ]
    for call in scores.consolidate_matrix.call_args_list:
        assert call.kwargs['update_averages'] is True
        assert call.kwargs['params'].score_threshold == 0.1
        assert call.kwargs['actions'] == ('commit',)
    scores.migrate_legacy_ontology_as_rust.assert_not_called()
    scores.update_matrix.assert_not_called()
    scores.calculate_matrix.assert_not_called()
    change.reset_flags.assert_not_called()
    change.rollover_checksums.assert_not_called()

# Public Function: Verify selected native families with no pending IDs never construct
# the native operation, import its gateway, load a corpus, or invalidate persistence.
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_rust_scoresmatrix_operations')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_scoresmatrix_repository')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_change_tracking_repository')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_processing_scope')
@patch('graphregistry.entrypoints.cli.commands.cmd_kgraph.build_formula_repository')
def test_compute_with_no_pending_native_ids_skips_native_builder(
    _formula_builder, scope_builder, change_builder, scores_builder, rust_builder,
) -> None:
    scope_builder.return_value = ProcessingScope()
    change_builder.return_value.load_pending_score_sources.return_value = {'Course': ()}
    scores = scores_builder.return_value
    scores.select_matrix_pairs.return_value = [
        EdgeTypePair(from_object_type='Course', to_object_type='Course'),
        EdgeTypePair(from_object_type='Category', to_object_type='Category'),
    ]

    # Neither selected ordinary/native family has an ID in the pending snapshot.
    cmd_kgraph_compute(MagicMock())

    # Empty flags retain their no-work meaning rather than becoming a legacy full run.
    rust_builder.assert_not_called()
    scores.consolidate_matrix.assert_not_called()
    scores.update_matrix.assert_not_called()
    change_builder.return_value.reset_flags.assert_not_called()
