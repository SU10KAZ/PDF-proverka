"""Shared assignment algorithm for sheet matching and version lineage."""
from __future__ import annotations


def maximum_weight_assignment(weights: list[list[float]]) -> list[tuple[int, int]]:
    """Return a maximum-weight one-to-one assignment using O(n³) Hungarian.

    Shared with the production Sheet Matcher: a greedy pass down one side
    lets an early weak pair consume a page that a later strong pair needed.
    """
    if not weights or not weights[0]:
        return []
    rows = len(weights)
    columns = len(weights[0])
    size = max(rows, columns)
    padded = [
        [weights[row][column] if row < rows and column < columns else 0.0 for column in range(size)]
        for row in range(size)
    ]
    u = [0.0] * (size + 1)
    v = [0.0] * (size + 1)
    matched_row = [0] * (size + 1)
    previous_column = [0] * (size + 1)
    for row in range(1, size + 1):
        matched_row[0] = row
        column0 = 0
        min_value = [float("inf")] * (size + 1)
        used = [False] * (size + 1)
        while True:
            used[column0] = True
            row0 = matched_row[column0]
            delta = float("inf")
            column1 = 0
            for column in range(1, size + 1):
                if used[column]:
                    continue
                cost = 1.0 - padded[row0 - 1][column - 1]
                current = cost - u[row0] - v[column]
                if current < min_value[column]:
                    min_value[column] = current
                    previous_column[column] = column0
                if min_value[column] < delta:
                    delta = min_value[column]
                    column1 = column
            for column in range(size + 1):
                if used[column]:
                    u[matched_row[column]] += delta
                    v[column] -= delta
                else:
                    min_value[column] -= delta
            column0 = column1
            if matched_row[column0] == 0:
                break
        while True:
            column1 = previous_column[column0]
            matched_row[column0] = matched_row[column1]
            column0 = column1
            if column0 == 0:
                break
    assignment = []
    for column in range(1, size + 1):
        row = matched_row[column] - 1
        if 0 <= row < rows and column - 1 < columns:
            assignment.append((row, column - 1))
    return assignment
