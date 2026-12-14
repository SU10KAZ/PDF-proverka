"""Lossless Dedupe merge (PROJECT_COMPARISON_V3_DEDUPE_LOSSLESS)."""
from __future__ import annotations

import copy

import pytest

from backend.app.services.project_change_v3.dedupe import (
    DEDUPE_LOSSLESS_ENV,
    apply_dedupe,
    dedupe_lossless_enabled,
    salient_tokens,
)


def _card(pid, subject, summary, new_state, params, evidence):
    return {
        "projectchange_id": pid, "engineering_subject": subject, "scope": "ВПВ жилой части",
        "change_summary": summary, "old_state": "Одна установка АЛЬФА на всю систему ВПВ.", "new_state": new_state,
        "locations": [f"loc-{pid}"], "modalities": ["TEXT"], "old_pages": [11], "new_pages": [20],
        "changed_parameters": params, "evidence_items": evidence, "why_one_event": "w", "confidence": 0.8,
    }


HEAD = {"name": "Требуемый напор", "old_value": "97,5", "new_value": "88,45", "unit": "м", "location": "ПЗ п. е)"}
PUMP = {"name": "Марка установки", "old_value": "АЛЬФА", "new_value": "Wilo CO 2 MVL 2005", "unit": "", "location": "NEW28"}
EV = {"side": "NEW", "physical_page": 20, "block_id": "b1", "relevant_fragment": "Hp=88,45"}


def _pair():
    narrow = _card("PCA-A-R003-C013", "Гидравлический расчёт требуемого напора ВПВ",
                   "Пересчитан требуемый напор ВПВ: 97,5 → 88,45 м.", "Требуемый напор 88,45 м.", [HEAD], [EV])
    rich = _card("PCA-A-R007-C001", "Насосная установка ВПВ: перерасчёт напора и замена оборудования",
                 "Установка АЛЬФА заменена двумя зональными Wilo CO 2 BL 40/110 и CO 2 MVL 2005; напор 88,45 м.",
                 "Wilo CO 2 BL 40/110 (1 зона), Wilo CO 2 MVL 2005 (2 зона), напор 88,45 м.", [HEAD, PUMP], [EV])
    raw = {"pair": "p", "decisions": [
        {"decision": "MERGE_DUPLICATES", "projectchange_ids": [narrow["projectchange_id"], rich["projectchange_id"]],
         "reason": "тот же пересчёт напора"}]}
    return [narrow, rich], raw


def test_legacy_merge_is_unchanged_without_flag(monkeypatch):
    monkeypatch.delenv(DEDUPE_LOSSLESS_ENV, raising=False)
    assert dedupe_lossless_enabled() is False
    changes, raw = _pair()
    [card] = apply_dedupe("p", copy.deepcopy(changes), raw)
    assert card["projectchange_id"] == "PCA-A-R003-C013"          # first id wins, as in 3.7.0
    assert card["change_summary"] == changes[0]["change_summary"]  # the replacement text is lost
    assert card["changed_parameters"] == [HEAD, HEAD, PUMP]        # plain concatenation
    assert "dedupe_members" not in card and "dedupe_residual" not in card


def test_lossless_picks_the_most_inclusive_member_and_keeps_every_text():
    changes, raw = _pair()
    [card] = apply_dedupe("p", copy.deepcopy(changes), raw, lossless=True)
    assert card["projectchange_id"] == "PCA-A-R007-C001"
    assert "Wilo" in card["change_summary"]
    assert card["dedupe_lineage"] == ["PCA-A-R007-C001", "PCA-A-R003-C013"]
    assert card["dedupe_canonical_reselected"] is True
    assert [m["projectchange_id"] for m in card["dedupe_members"]] == card["dedupe_lineage"]
    assert card["dedupe_members"][1]["change_summary"] == changes[0]["change_summary"]
    assert card["changed_parameters"] == [HEAD, PUMP]               # exact duplicate collapsed
    assert card["evidence_items"] == [EV]
    assert card["old_pages"] == [11] and card["new_pages"] == [20]


def test_lossless_records_what_the_representative_does_not_say():
    a = _card("A", "Счётчик ВСХНд-40 → ВСХНд-65", "Счётчик ВСХНд-40 заменён на ВСХНд-65.", "ВСХНд-65", [], [EV])
    b = _card("B", "Вставка", "Вставка Ду40 → Ду80.", "Ду80", [], [EV])
    raw = {"pair": "p", "decisions": [{"decision": "MERGE_DUPLICATES", "projectchange_ids": ["A", "B"], "reason": "r"}]}
    [card] = apply_dedupe("p", [a, b], raw, lossless=True)
    assert card["projectchange_id"] == "A"
    assert card["dedupe_canonical_reselected"] is False
    assert card["dedupe_residual"] == {"B": ["ду40", "ду80"]}  # A never mentions the insert sizes


def test_ties_keep_the_model_order():
    a = _card("A", "Ду200", "Ду200", "Ду200", [], [EV])
    b = _card("B", "Ду200", "Ду200", "Ду200", [], [EV])
    raw = {"pair": "p", "decisions": [{"decision": "MERGE_DUPLICATES", "projectchange_ids": ["A", "B"], "reason": "r"}]}
    [card] = apply_dedupe("p", [a, b], raw, lossless=True)
    assert card["projectchange_id"] == "A" and card["dedupe_residual"] == {}


def test_keep_separate_is_untouched_and_partition_still_enforced():
    changes, _ = _pair()
    keep = {"pair": "p", "decisions": [
        {"decision": "KEEP_SEPARATE", "projectchange_ids": [c["projectchange_id"]], "reason": "r"} for c in changes]}
    out = apply_dedupe("p", copy.deepcopy(changes), keep, lossless=True)
    assert [c["projectchange_id"] for c in out] == [c["projectchange_id"] for c in changes]
    assert all("dedupe_members" not in c for c in out)
    partial = {"pair": "p", "decisions": keep["decisions"][:1]}
    with pytest.raises(RuntimeError):
        apply_dedupe("p", copy.deepcopy(changes), partial, lossless=True)


def test_salient_tokens_are_designations_and_numbers():
    tokens = salient_tokens("Установка Wilo CO 2 MVL 2005, Ду200, 52,45 м, 3В1.1, ВПВ, насосная")
    assert {"wilo", "mvl", "2005", "ду200", "52.45", "3в1.1", "впв"} <= tokens
    assert "насосная" not in tokens and "установка" not in tokens


def test_flag_reads_exactly_one(monkeypatch):
    monkeypatch.setenv(DEDUPE_LOSSLESS_ENV, "1")
    assert dedupe_lossless_enabled() is True
    monkeypatch.setenv(DEDUPE_LOSSLESS_ENV, "true")
    assert dedupe_lossless_enabled() is False


def test_lossless_deduplicates_semantic_duplicate_parameters_across_members():
    # Two members report the same area changes with varied Russian phrasing and zero-notation,
    # while distinct parameters (Тип 1 vs Тип 6, QF1 vs QF2) and same-member items stay separate.
    m1 = _card(
        "M1",
        "Покрытие Тип 1 и Тип 6 с плитами ПД 30-12-14",
        "Площадь Тип 1 уменьшена с 235 до 213 м², Тип 6 — 22 м²; плиты ПД 30-12-14 7 шт.",
        "Тип 1: 213 м², Тип 6: 22 м²",
        [
            {"name": "Площадь покрытия проездов Тип 1", "old_value": "235", "new_value": "213", "unit": "м²"},
            {"name": "Площадь покрытия проездов Тип 6", "old_value": "0 (в таблицах ТЭП OLD не указано)", "new_value": "22", "unit": "м²"},
            {"name": "Номинал QF1", "old_value": "400", "new_value": "250", "unit": "А"},
            {"name": "Номинал QF2", "old_value": "400", "new_value": "250", "unit": "А"},
        ],
        [EV],
    )
    m2 = _card(
        "M2",
        "Площадь покрытий Тип 1 / Тип 6",
        "Уменьшение Тип 1 до 213 м², Тип 6 — 22 м².",
        "213 м² и 22 м²",
        [
            {"name": "Площадь покрытия проезда из асфальтобетона Тип 1", "old_value": "235", "new_value": "213", "unit": "м2"},
            {"name": "Площадь покрытия проезда Тип 6", "old_value": "на листах OLD не показан (0)", "new_value": "22", "unit": "м²"},
        ],
        [EV],
    )
    # A third member strictly subsumes m1's plates row (carries dimensions 3000x1200x140 too).
    m3 = _card(
        "M3",
        "Плиты ПД 30-12-14",
        "Плиты 7 шт.",
        "7 шт.",
        [
            {"name": "Дорожные разгрузочные плиты Тип 6 ПД 30-12-14 (3000×1200×140 мм)", "old_value": "не предусмотрены (0)", "new_value": "7", "unit": "шт."},
        ],
        [EV],
    )
    m1["changed_parameters"].append(
        {"name": "Разгрузочные дорожные плиты Тип 6 ПД 30-12-14", "old_value": "не указаны", "new_value": "7", "unit": "шт. / м²"}
    )
    raw = {"pair": "p", "decisions": [
        {"decision": "MERGE_DUPLICATES", "projectchange_ids": ["M1", "M2", "M3"], "reason": "одно событие"}
    ]}
    [card] = apply_dedupe("p", [m1, m2, m3], raw, lossless=True)
    names = [p["name"] for p in card["changed_parameters"]]
    assert len(card["changed_parameters"]) == 5
    assert "Номинал QF1" in names and "Номинал QF2" in names
    assert sum("Тип 1" in n for n in names) == 1
    assert sum("Тип 6" in n and "Площадь" in n for n in names) == 1
    plate_param = [p for p in card["changed_parameters"] if "плит" in p["name"].lower()][0]
    assert "3000" in plate_param["name"]


def test_lossless_never_collapses_distinct_locations_zones_or_objects():
    m1 = _card(
        "M1",
        "ХВС/ГВС",
        "Уклоны и приборы",
        "0,001 и 2 шт.",
        [
            {"name": "Допустимый уклон трубопроводов при стесненных условиях", "location": "Корпус 14.2, К14.Д", "old_value": "0", "new_value": "0,001", "unit": "—"},
            {"name": "Количество раковин / умывальников с подключением В1.1 и Т3.1", "location": "Корпус 14.1, 1 этаж, Санузел", "old_value": "1 (Р — в помещении Санузел)", "new_value": "2 (Ум. — напольный и настенный)", "unit": "шт."},
            {"name": "Топология циркуляции ГВС", "location": "Корпус 14.1, 2–11 этажи", "old_value": "Две ветви", "new_value": "1 кольцо", "unit": "схема"},
        ],
        [EV],
    )
    m2 = _card(
        "M2",
        "ХВС/ГВС",
        "Уклоны и приборы",
        "0,001 и 2 шт.",
        [
            {"name": "Минимально допустимый уклон трубопроводов при стесненных условиях", "location": "Корпус 14.7", "old_value": "0 (без уклона)", "new_value": "0,001", "unit": "б/р"},
            {"name": "Минимально допустимый уклон трубопроводов при стесненных условиях", "location": "Помещение насосной станции", "old_value": "0", "new_value": "0,001", "unit": "-"},
            {"name": "Количество зон водоразбора ХВС/ГВС в помещении мойки лап/ПУИ 1 этажа", "location": "Корпус 14.1, 1 этаж, пом. 1.МОП.107", "old_value": "1 (Дл — смеситель)", "new_value": "2 (у левой стены и у 1.МОП.108, В1.1 Ø20)", "unit": "шт."},
            {"name": "Топология циркуляции ГВС", "location": "Корпус 14.1, 18 этаж", "old_value": "Две ветви", "new_value": "1 кольцо", "unit": "схема"},
        ],
        [EV],
    )
    raw = {"pair": "p", "decisions": [
        {"decision": "MERGE_DUPLICATES", "projectchange_ids": ["M1", "M2"], "reason": "одна система"}
    ]}
    [card] = apply_dedupe("p", [m1, m2], raw, lossless=True)
    assert len(card["changed_parameters"]) == 7
