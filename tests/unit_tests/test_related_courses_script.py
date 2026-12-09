# graphregistry/tests/unit_tests/test_related_courses_script.py
"""Test the read-only related-course script helpers without database connections."""
from __future__ import annotations
import pytest
from graphregistry.domain.models.pipeline.mdl_scores import CoursePairScore
from scripts.explore.related_courses import _fusion_result_table, _load_course_names, _parse_args, _reciprocal_rank_fusion, _result_table

# Return a scalar page-profile lookup while recording bind and schema arguments.
#==================#
# Class Definition #
#==================#
class FakeDatabase:

    # Public Method: Initialize the statement history used by the assertions.
    def __init__(self):
        self.calls = []

    # Public Method: Simulate two English name rows instead of opening MySQL.
    def execute_query(self, **kwargs):
        self.calls.append(kwargs)
        return [('CS-422', 'Database Systems'), ('CS-423', 'Advanced Databases')]

# Resolve only Course profile lookups to the configured registry test schema.
#==================#
# Class Definition #
#==================#
class FakeResolver:

    # Public Method: Confirm the expected node type and return its schema mapping.
    def for_object_type(self, object_type):
        assert object_type == 'Course'
        return ('coresrv', 'graph_registry')

# Public Function: Verify positional input remains intact and optional numerical
# overrides control the on-the-fly metric without any global pair-generation flag.
def test_parse_args_accepts_one_course_and_metric_options():
    args = _parse_args([
        'CS-422', '--alpha', '2', '--top-n', '25',
        '--metric', 'weighted-jaccard', '--idf',
    ])
    assert args.course_code == 'CS-422'
    assert args.alpha == 2.0
    assert args.top_n == 25
    assert args.min_shared_concepts == 4
    assert args.min_similarity == 0.1
    assert args.metric == 'weighted-jaccard'
    assert args.idf is True

# Public Function: Verify names are loaded in one registry query with bind values,
# active-profile filtering, and no course identifiers interpolated into the SQL.
def test_load_course_names_uses_parameterized_registry_schema():
    db = FakeDatabase()
    names = _load_course_names(db, FakeResolver(), {'CS-422', 'CS-423'})

    # Returned rows become an ID-to-name mapping used independently by the table.
    assert names == {'CS-422': 'Database Systems', 'CS-423': 'Advanced Databases'}
    call = db.calls[0]
    assert call['engine_name'] == 'coresrv'
    assert 'graph_registry.Data_N_Object_T_PageProfile' in call['query']
    assert 'record_deleted = 0' in call['query']
    assert call['params'] == {'course_0': 'CS-422', 'course_1': 'CS-423'}
    assert 'CS-422' not in call['query']

# Public Function: Verify the output includes source and target English names,
# numerical score formatting, shared counts, and deterministic descending ranks.
def test_result_table_contains_course_names_scores_and_shared_counts():
    low = CoursePairScore(
        from_object_id    = 'CS-422',
        to_object_id      = 'MICRO-110',
        raw_score         = 1.0,
        n_shared_concepts = 4,
        from_norm         = 2.0,
        to_norm           = 2.5,
        score             = 0.2,
    )
    high = low.model_copy(update={
        'to_object_id': 'CS-423', 'score': 0.8, 'n_shared_concepts': 10,
    })

    # Input order is deliberately reversed to exercise final rank sorting.
    output = _result_table(
        'CS-422', [low, high],
        {
            'CS-422'    : 'Database Systems',
            'CS-423'    : 'Advanced Databases',
            'MICRO-110' : 'Microbiology',
        },
    )

    # All user-facing identification and numeric evidence appears in the table.
    assert 'Database Systems' in output
    assert 'Advanced Databases' in output
    assert 'Microbiology' in output
    assert '0.800000' in output
    assert '0.200000' in output
    assert output.index('Advanced Databases') < output.index('Microbiology')

# Public Function: Build one rankable target with arbitrary metric-specific score
# values; only ordering and fixed evidence fields matter to RRF arithmetic.
def _ranked_pair(target_id: str, score: float) -> CoursePairScore:
    return CoursePairScore(
        from_object_id    = 'CS-422',
        to_object_id      = target_id,
        raw_score         = score,
        n_shared_concepts = 12,
        from_norm         = 1.0,
        to_norm           = 1.0,
        score             = score,
    )

# Public Function: Verify consensus candidates outrank unique neighbours while
# every included candidate retains both ranking positions and raw metric scores.
def test_reciprocal_rank_fusion_promotes_consensus_and_retains_evidence() -> None:
    cosine = [_ranked_pair('A', 0.9), _ranked_pair('B', 0.8), _ranked_pair('D', 0.1)]
    idf = [_ranked_pair('B', 0.9), _ranked_pair('C', 0.8), _ranked_pair('A', 0.1)]

    # Candidate depth three includes all supplied ranks, so B receives rank 2
    # from baseline and rank 1 from IDF, while A receives ranks 1 and 3.
    fused = _reciprocal_rank_fusion(cosine, idf, candidate_depth=3, fusion_k=60, top_n=2)

    # Both shared candidates outrank IDF-only C because they receive two terms;
    # D remains outside the requested final output rather than being destroyed.
    assert [row['target_id'] for row in fused] == ['B', 'A']
    assert fused[0]['rrf_score'] == pytest.approx(1 / 61 + 1 / 62)
    assert fused[0]['cosine_rank'] == 2
    assert fused[0]['idf_rank'] == 1
    assert fused[1]['cosine_rank'] == 1
    assert fused[1]['idf_rank'] == 3

# Public Function: Verify candidates below each list's depth contribute no term
# and therefore cannot use opaque non-returned ranks to affect fused ordering.
def test_reciprocal_rank_fusion_applies_candidate_depth() -> None:
    cosine = [_ranked_pair('A', 0.9), _ranked_pair('B', 0.8), _ranked_pair('D', 0.1)]
    idf = [_ranked_pair('B', 0.9), _ranked_pair('C', 0.8), _ranked_pair('A', 0.1)]

    # At depth two A loses its IDF-rank-three term, while D has no eligible term
    # at all and must disappear rather than becoming a zero-scored output row.
    fused = _reciprocal_rank_fusion(cosine, idf, candidate_depth=2, fusion_k=60, top_n=10)

    # Unique baseline A and IDF C remain eligible; D is wholly excluded because
    # both of its potential contributions lie outside the candidate depth.
    assert [row['target_id'] for row in fused] == ['B', 'A', 'C']
    assert fused[1]['idf_rank'] is None
    assert all(row['rrf_score'] > 0 for row in fused)

# Public Function: Verify the fused table exposes diagnostic ranks and score values
# instead of obscuring which comparisons contributed to the combined ordering.
def test_fusion_result_table_includes_both_metric_columns():
    cosine = [_ranked_pair('CS-423', 0.9)]
    idf = [_ranked_pair('MATH-442', 0.95)]
    fused = _reciprocal_rank_fusion(cosine, idf, candidate_depth=100, fusion_k=60, top_n=10)

    # The table retains both independent courses and their original scalar scores.
    output = _fusion_result_table(
        'CS-422', fused,
        {
            'CS-422'   : 'Database Systems',
            'CS-423'   : 'Advanced Databases',
            'MATH-442' : 'Statistical Theory',
        },
    )
    assert 'rrf_score' in output
    assert 'cosine_rank' in output
    assert 'cosine_score' in output
    assert 'idf_rank' in output
    assert 'Advanced Databases' in output
    assert 'Statistical Theory' in output

# Public Function: Verify RRF parser options and reject an explicit redundant IDF
# selector that could otherwise make the two required rankings ambiguous.
def test_parse_rrf_options_and_redundant_idf_rejection():
    args = _parse_args(['CS-422', '--metric', 'rrf', '--candidate-depth', '80', '--fusion-k', '45'])
    assert args.metric == 'rrf'
    assert args.candidate_depth == 80
    assert args.fusion_k == 45.0
    with pytest.raises(SystemExit):
        _parse_args(['CS-422', '--metric', 'rrf', '--idf'])

# Public Function: Verify an empty valid result remains informative and preserves
# the source name instead of manufacturing a Header-only ranking.
def test_empty_result_mentions_source_and_its_name():
    output = _result_table('CS-422', [], {'CS-422': 'Database Systems'})
    assert 'No related courses matched' in output
    assert 'CS-422' in output
    assert 'Database Systems' in output
