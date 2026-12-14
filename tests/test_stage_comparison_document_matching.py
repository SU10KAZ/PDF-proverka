from __future__ import annotations

from backend.app.services.stage_comparison import document_matching


def test_shared_assignment_preserves_the_best_overall_sheet_pairing():
    weights = [[0.8, 0.7], [0.9, 0.1]]
    assert sorted(document_matching.maximum_weight_assignment(weights)) == [(0, 1), (1, 0)]
    assert document_matching.maximum_weight_assignment([]) == []
