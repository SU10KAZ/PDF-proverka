"""R6 за один проход (IdTokens) находит то же, что прежний поиск выражением на каждый номер.

11.12.2026: на паре ИОС1.1 ЭОМ (3619 карточек, 12 722 подсказки) прежний поиск
занимал ~2 мин на группу, ~7 ч на сводку.
"""
from __future__ import annotations

import random
import re

import pytest

from backend.app.services.project_change_consolidator.validator import IdTokens


def _old(raw, ids):
    for kind, values in ids.items():
        for token in values:
            if token and re.search(rf"(?<![0-9A-Za-zА-Яа-яЁё]){re.escape(token)}(?![0-9A-Za-zА-Яа-яЁё])", raw):
                return kind
    return None


IDS = {"card": {"PC-001", "PC-1", "PC-1~3", "PC-12"},
       "region": {"R010", "HYB_R_R010"},
       "hint": {"T-O1N3-H005~95", "HYB_R_R010/T-O1N3-H005~95", "H5", "", "a.b:c"}}


@pytest.mark.parametrize("raw, kind", [
    ("см. PC-001.", "card"), ("PC-0011", None), ("xPC-1", None), ("ЩPC-1", None), ("(PC-1~3)", "card"),
    ("PC-1~3x", "card"),  # «PC-1» перед «~» — граница, как в прежнем выражении
    ("HYB_R_R010/T-O1N3-H005~95", "region"), ("ёR010", None), ("R010ё", None), ("R010—текст", "region"),
    ("H5", "hint"), ("ЩМ-1 и H50", None), ("a.b:c", "hint"), ("", None), ("нет номеров", None),
])
def test_examples_match_the_previous_rule(raw, kind):
    hit = IdTokens(IDS).found(raw)
    assert (hit[0] if hit else None) == kind == _old(raw, IDS)


def test_random_texts_match_the_previous_rule():
    rnd = random.Random(20261211)
    alphabet = "PCRHT-_~./:01235 ЩМёa,()"
    tokens = sorted({t for v in IDS.values() for t in v if t})
    matcher = IdTokens(IDS)
    for _ in range(3000):
        parts = [rnd.choice(tokens) if rnd.random() < 0.3 else
                 "".join(rnd.choice(alphabet) for _ in range(rnd.randint(0, 4))) for _ in range(rnd.randint(1, 5))]
        raw = "".join(parts)
        hit = matcher.found(raw)
        assert (hit[0] if hit else None) == _old(raw, IDS), raw
