"""Verified revision (3.30.0): how verification verdicts change a card, claim by claim.

Все вердикты в этом файле синтетические: проверяется правило применения, а не чтение источника моделью.
"""
from __future__ import annotations

import copy

import pytest

from backend.app.services.project_change_v3.quality import build_quality_ledger
from backend.app.services.project_change_v3.verification import (
    apply_verification_results, build_verification_batches, statement_parameter,
)
from backend.app.services.project_change_v3.verified_revision import (
    application_summary, apply_verified_revisions, build_verified_revision, check_application, sync_quality_claims,
)


def card(**over) -> dict:
    base = {
        "projectchange_id": "PC-1", "engineering_subject": "Вводная панель щита ЩС-7",
        "change_summary": "Номинал вводного аппарата уменьшен с 400 до 250 А.",
        "old_state": "Вводной аппарат 400 А.", "new_state": "Вводной аппарат 250 А.",
        "changed_parameters": [{"name": "Номинал вводного аппарата", "unit": "А", "old_value": "400",
                                "new_value": "250", "location": "ЩС-7"}],
        "evidence_items": [{"side": "NEW", "physical_page": 4, "block_id": "g_new", "relevant_fragment": "QF1 250 А"}],
    }
    base.update(over)
    return base


def work(ordinal: int, verdict: str, old="", new="", unit="", explanation="") -> dict:
    return {"work_item_id": f"VERIFY-PC-1-P{ordinal:03d}", "projectchange_id": "PC-1", "parameter_ordinal": ordinal,
            "status": verdict, "result": {"verdict": verdict, "old_value": old, "new_value": new, "unit": unit,
                                           "explanation": explanation}}


def rev(c):
    return c["verification_revision"]


THREE = dict(
    change_summary="Вводной аппарат уменьшен с 400 до 250 А, кабель заменён с 5х95 на 5х70, длина с 12 до 9 м.",
    old_state="Вводной аппарат 400 А, кабель 5х95, длина 12 м.",
    new_state="Вводной аппарат 250 А, кабель 5х70, длина 9 м.",
    changed_parameters=[
        {"name": "Номинал вводного аппарата", "unit": "А", "old_value": "400", "new_value": "250", "location": "ЩС-7"},
        {"name": "Сечение кабеля", "unit": "мм2", "old_value": "5х95", "new_value": "5х70", "location": "ЩС-7"},
        {"name": "Длина кабеля", "unit": "м", "old_value": "12", "new_value": "9", "location": "ЩС-7"},
    ])


# ---------------------------------------------------------------- 1. исправление числа

def test_corrected_number_reaches_the_parameter_and_its_dependent_statements():
    source = card()
    result = build_verified_revision(source, [work(1, "CORRECTED", old="400", new="200", unit="А")])
    assert result["changed_parameters"][0]["new_value"] == "200"
    assert result["changed_parameters"][0]["old_value"] == "400"
    assert result["new_state"] == "Вводной аппарат 200 А."
    assert result["change_summary"] == "Номинал вводного аппарата уменьшен с 400 до 200 А."
    assert result["old_state"] == "Вводной аппарат 400 А."            # сторона OLD не затронута
    assert rev(result)["publication_state"] == "VERIFIED_WITH_CORRECTIONS"
    assert rev(result)["prose"] == "CORRECTED_IN_PLACE"
    assert [h["field"] for h in rev(result)["history"]] == ["changed_parameters[1].new_value", "new_state", "change_summary"]
    assert check_application(result, source) == []


def test_original_card_history_and_evidence_are_preserved():
    source = card()
    snapshot = copy.deepcopy(source)
    quality = {"verification_work_items": [work(1, "CORRECTED", old="400", new="200")]}
    revised, originals = apply_verified_revisions([source], quality)
    assert source == snapshot                                           # вход не изменён
    assert originals["PC-1"] == snapshot                                # исходная карточка сохранена целиком
    assert rev(revised[0])["history"][0] == {
        "field": "changed_parameters[1].new_value", "side": "NEW", "before": "250", "after": "200",
        "reason": "CORRECTED", "work_item_id": "VERIFY-PC-1-P001"}
    assert rev(revised[0])["parameter_status"][0]["original_values"] == {"old_value": "400", "new_value": "250", "unit": "А"}
    # цитата доказательства — история чтения; она не переписывается
    assert revised[0]["evidence_items"][0]["relevant_fragment"] == "QF1 250 А"
    assert check_application(revised[0], originals["PC-1"]) == []
    assert check_application(revised[0], card(change_summary="другая карточка")) != []


# ------------------------------------- 6. одинаковые числа на разных сторонах и у разных устройств

def test_same_number_on_the_other_side_is_not_rewritten():
    source = card(change_summary="Номинал изменён с 16 на 20 А.", old_state="Аппарат 16 А, кабель длиной 20 м.",
                  new_state="Аппарат 20 А.",
                  changed_parameters=[{"name": "Номинал", "unit": "А", "old_value": "16", "new_value": "20"}])
    result = build_verified_revision(source, [work(1, "CORRECTED", old="16", new="25")])
    assert result["new_state"] == "Аппарат 25 А."
    assert result["change_summary"] == "Номинал изменён с 16 на 25 А."
    assert result["old_state"] == "Аппарат 16 А, кабель длиной 20 м."   # «20 м» стороны OLD сохранено
    assert check_application(result, source) == []


def test_same_number_of_another_device_is_not_rewritten_and_text_goes_to_manual_review():
    source = card(
        change_summary="Номиналы QF1 и QF2 изменены на 250 А.", old_state="QF1 — 400 А; QF2 — 320 А.",
        new_state="QF1 — 250 А; QF2 — 250 А.",
        changed_parameters=[{"name": "Номинал QF1", "unit": "А", "old_value": "400", "new_value": "250"},
                            {"name": "Номинал QF2", "unit": "А", "old_value": "320", "new_value": "250"}])
    result = build_verified_revision(source, [work(1, "CORRECTED", old="400", new="200"), work(2, "CONFIRMED")])
    assert [p["new_value"] for p in result["changed_parameters"]] == ["200", "250"]   # QF2 не тронут
    # Чьё «250» стоит в тексте, программа знать не может: текст не правится вслепую, а уходит на ручную проверку.
    assert rev(result)["publication_state"] == "PARTIALLY_VERIFIED"
    assert {m["reason"] for m in rev(result)["manual_review"]} == {"AMBIGUOUS"}
    assert rev(result)["confirmed_parameter_ordinals"] == [1, 2]
    assert "QF1" in result["change_summary"] and "400 А → 200 А" in result["change_summary"]
    assert "320 А → 250 А" in result["change_summary"]
    original_texts = [h["before"] for h in rev(result)["history"] if h["reason"] == "PROSE_REBUILT_FROM_CONFIRMED_PARAMETERS"]
    assert "QF1 — 250 А; QF2 — 250 А." in original_texts                # исходная формулировка сохранена
    assert check_application(result, source) == []


def test_value_inside_a_longer_number_or_designation_is_not_replaced():
    source = card(change_summary="Аппарат ВА-250 заменён; ток уставки 250 А вместо 400 А, длина 1250 м.",
                  new_state="ВА-250, уставка 250 А, длина 1250 м.")
    result = build_verified_revision(source, [work(1, "CORRECTED", old="400", new="200")])
    assert result["new_state"] == "ВА-250, уставка 200 А, длина 1250 м."
    assert "ВА-250" in result["change_summary"] and "1250 м" in result["change_summary"]


def test_decimal_comma_and_point_are_one_value():
    source = card(change_summary="Мощность изменена с 51,84 до 79,95 кВт.", old_state="51,84 кВт", new_state="79,95 кВт",
                  changed_parameters=[{"name": "Мощность", "unit": "кВт", "old_value": "51.84", "new_value": "79.95"}])
    result = build_verified_revision(source, [work(1, "CORRECTED", old="51,84", new="89,5")])
    assert result["new_state"] == "89,5 кВт"
    assert rev(result)["parameter_status"][0]["corrected_sides"] == ["NEW"]   # 51,84 и 51.84 — одно значение


# ---------------------------------------------------------------- 3, 4, 5. ограничения

@pytest.mark.parametrize("verdict, phrase", [("CONFLICT", "противоречат"), ("UNREADABLE", "не читается"),
                                              ("PENDING", "не завершена"), ("FAILED", "не завершена")])
def test_unconfirmed_single_parameter_is_never_published_as_a_confirmed_change(verdict, phrase):
    source = card()
    result = build_verified_revision(source, [work(1, verdict, explanation="На схеме 250, в таблице 200.")])
    assert result["changed_parameters"] == source["changed_parameters"]      # значения не подменяются
    assert result["new_state"] == source["new_state"]
    assert rev(result)["publication_state"] == "REVIEW"
    assert rev(result)["limited_parameter_ordinals"] == [1]
    assert any(phrase in text for text in rev(result)["visible_limitations"])
    assert check_application(result, source) == []


def test_parameter_without_a_work_item_is_not_verified():
    result = build_verified_revision(card(), [])
    assert rev(result)["parameter_status"][0]["verification"] == "NOT_VERIFIED"
    assert rev(result)["publication_state"] == "REVIEW"


# ------------------------------- 7. независимое подтверждённое утверждение смешанной карточки сохраняется

def test_confirmed_claim_of_a_mixed_card_is_kept_and_unconfirmed_values_leave_the_text():
    source = card(**THREE)
    result = build_verified_revision(source, [
        work(1, "CONFIRMED"), work(2, "CONFLICT", explanation="На схеме 5х70, в таблице 5х50"), work(3, "UNREADABLE")])
    r = rev(result)
    assert r["publication_state"] == "PARTIALLY_VERIFIED"
    assert r["confirmed_parameter_ordinals"] == [1] and r["limited_parameter_ordinals"] == [2, 3]
    assert result["changed_parameters"] == source["changed_parameters"]      # ничего не подменено
    assert result["change_summary"] == ("Подтверждено проверкой по источникам: "
                                        "Номинал вводного аппарата (ЩС-7): 400 А → 250 А.")
    for field in ("change_summary", "old_state", "new_state"):
        assert "5х70" not in result[field] and "9 м" not in result[field]    # неподтверждённое не утверждается
    assert r["prose"] == "REBUILT_FROM_CONFIRMED_PARAMETERS"
    assert any("5х50" in text for text in r["visible_limitations"])
    assert {m["reason"] for m in r["manual_review"]} == {"CARD_HAS_UNCONFIRMED_PARAMETERS"}
    assert source["new_state"] in [h["before"] for h in r["history"]]        # исходный текст в истории
    assert check_application(result, source) == []


def test_corrected_and_confirmed_parameters_without_limits_stay_fully_published():
    source = card(**THREE)
    result = build_verified_revision(source, [work(1, "CORRECTED", old="400", new="200"), work(2, "CONFIRMED"),
                                              work(3, "CONFIRMED")])
    assert rev(result)["publication_state"] == "VERIFIED_WITH_CORRECTIONS"
    assert result["new_state"] == "Вводной аппарат 200 А, кабель 5х70, длина 9 м."
    assert rev(result)["manual_review"] == []


# ---------------------------------------------- 2. снятие ошибочного смыслового вывода без чисел

def test_verbal_claim_is_withdrawn_when_the_verifier_reads_the_same_on_both_sides():
    """«Требование добавлено», хотя оно есть на графике OLD: проверка возвращает одно и то же для обеих сторон."""
    source = card(
        engineering_subject="Степень защиты оболочек щитов",
        change_summary="В NEW добавлено требование к степени защиты оболочек.",
        old_state="Требование не указано.", new_state="Степень защиты не ниже IP31.",
        changed_parameters=[{"name": "Степень защиты оболочки", "unit": "", "old_value": "не указано",
                             "new_value": "IP31", "location": "щиты"}])
    result = build_verified_revision(source, [work(1, "CORRECTED", old="IP31", new="IP31",
                                                   explanation="IP31 указано на схеме OLD у каждого щита")])
    r = rev(result)
    assert r["parameter_status"][0]["verification"] == "WITHDRAWN"
    assert r["publication_state"] == "WITHDRAWN"
    assert any("не подтвердила изменение" in text and "IP31" in text for text in r["visible_limitations"])
    assert result["changed_parameters"][0] == {**source["changed_parameters"][0], "old_value": "IP31"}
    assert r["history"][0]["before"] == "не указано"                          # исходное чтение сохранено
    assert check_application(result, source) == []


def test_withdrawn_parameter_does_not_take_the_confirmed_one_with_it():
    source = card(**THREE)
    result = build_verified_revision(source, [work(1, "CONFIRMED"), work(2, "CORRECTED", old="5х70", new="5х70"),
                                              work(3, "CONFIRMED")])
    r = rev(result)
    assert r["publication_state"] == "PARTIALLY_VERIFIED"
    assert r["withdrawn_parameter_ordinals"] == [2] and r["confirmed_parameter_ordinals"] == [1, 3]
    assert "5х70" not in result["change_summary"] and "12 м → 9 м" in result["change_summary"]


def test_statement_card_without_parameters_confirmed_corrected_withdrawn_and_unreadable():
    source = card(changed_parameters=[], change_summary="Потребители исключены из проекта.",
                  old_state="Линии к потребителям показаны.", new_state="Линий нет.")

    def statement(verdict, old="", new=""):
        return {"work_item_id": "VERIFY-PC-1-S000", "projectchange_id": "PC-1", "parameter_ordinal": 0,
                "status": verdict, "result": {"verdict": verdict, "old_value": old, "new_value": new,
                                               "explanation": "проверено по схемам"}}

    assert rev(build_verified_revision(source, [statement("CONFIRMED")]))["publication_state"] == "VERIFIED"
    withdrawn = build_verified_revision(source, [statement("CORRECTED", "Линии показаны", "Линии показаны")])
    assert rev(withdrawn)["publication_state"] == "WITHDRAWN"
    assert withdrawn["change_summary"] == source["change_summary"]            # проза не переписывается программой
    corrected = build_verified_revision(source, [statement("CORRECTED", "Линии показаны", "Линии перенесены на щит ЩР-2")])
    assert rev(corrected)["publication_state"] == "REVIEW"
    assert rev(corrected)["manual_review"][0]["reason"] == "STATEMENT_CORRECTED_BY_VERIFIER"
    assert any("перенесены на щит ЩР-2" in text for text in rev(corrected)["visible_limitations"])
    assert rev(build_verified_revision(source, [statement("UNREADABLE")]))["publication_state"] == "REVIEW"
    assert rev(build_verified_revision(source, []))["publication_state"] == "REVIEW"     # проверка не выполнялась


# ---------------------------------------------------------------- реестр качества и пакеты проверки

def _evidence(side, block):
    return {"side": side, "physical_page": 1, "block_id": block, "relevant_fragment": "Вводной аппарат"}


PAGES = {("OLD", 1): {"blocks": [{"block_id": "t_old", "modality": "TEXT", "structured_md": "Вводной аппарат 400 А", "tables": []}]},
         ("NEW", 1): {"blocks": [{"block_id": "t_new", "modality": "TEXT", "structured_md": "Вводной аппарат 250 А", "tables": []}]}}


def _ledger(cards, **kwargs):
    return build_quality_ledger(pair_id="pair", run_id="run", projectchanges=cards, unresolved_hints=[],
                                hint_identities=[], coverage={"summary": {}}, page_records=PAGES, **kwargs)


def test_literal_markdown_match_exempts_from_verification_only_without_verify_all():
    source = card(evidence_items=[_evidence("OLD", "t_old"), _evidence("NEW", "t_new")])
    assert _ledger([source])["verification_work_items"] == []                 # прежнее поведение
    items = _ledger([source], verify_all=True)["verification_work_items"]
    assert [(w["parameter_ordinal"], w["reason"]) for w in items] == [(1, "LITERAL_MATCH_IS_NOT_VERIFICATION")]


def test_statement_card_gets_one_work_item_and_a_batch_with_its_states():
    source = card(changed_parameters=[], evidence_items=[_evidence("OLD", "t_old"), _evidence("NEW", "t_new")])
    assert _ledger([source])["verification_work_items"] == []
    ledger = _ledger([source], verify_all=True)
    assert [w["work_item_id"] for w in ledger["verification_work_items"]] == ["VERIFY-PC-1-S000"]
    batch = build_verification_batches(work_items=ledger["verification_work_items"], projectchanges=[source],
                                       page_records=PAGES)[0]
    parameter = batch["data"]["items"][0]["parameter"]
    assert parameter == statement_parameter(source) and parameter["kind"] == "STATEMENT"
    assert parameter["old_value"] == source["old_state"] and parameter["new_value"] == source["new_state"]


def test_quality_claims_and_summary_follow_the_revisions():
    source = card(**THREE, evidence_items=[_evidence("OLD", "t_old"), _evidence("NEW", "t_new")])
    quality = _ledger([source], verify_all=True)
    results = [{"work_item_id": w["work_item_id"], "verdict": v, "old_value": "", "new_value": "", "unit": "",
                "explanation": "", "evidence_refs": []}
               for w, v in zip(quality["verification_work_items"], ("CONFIRMED", "CONFLICT", "UNREADABLE"))]
    apply_verification_results(quality, results)
    revised, _originals = apply_verified_revisions([source], quality)
    sync_quality_claims(quality, revised)
    claim = quality["claims"][0]
    assert claim["verification_status"] == "PARTIALLY_VERIFIED"
    assert [p["verification_status"] for p in claim["parameters"]] == ["CONFIRMED", "CONFLICT", "UNREADABLE"]
    summary = application_summary(revised)
    assert summary["publication_states"]["PARTIALLY_VERIFIED"] == 1 and summary["cards_not_publishable"] == 0
    assert summary["parameters"] == {"CONFIRMED": 1, "CORRECTED": 0, "WITHDRAWN": 0, "CONFLICT": 1, "UNREADABLE": 1,
                                     "PENDING": 0, "FAILED": 0, "NOT_VERIFIED": 0}
    assert summary["cards_with_text_for_manual_review"] == 1


def test_rebuilt_confirmed_prose_is_bounded_and_matches_confirmed_count():
    import re as _re

    params = []
    works = []
    long_loc = "Участки дополнительного благоустройства примыканий зу1–зу2 (к.н. 77:08:0015001:18114)"
    for i in range(1, 21):
        params.append({
            "name": f"Инженерный параметр №{i:02d} конструкции дорожного покрытия проездов",
            "old_value": f"Старое подробное значение параметра номер {i} с длинным описанием и пояснением " + ("текста " * 25),
            "new_value": f"Новое подробное значение параметра номер {i} с длинным описанием и пояснением " + ("текста " * 25),
            "unit": "м²",
            "location": long_loc,
        })
        works.append(work(i, "CONFIRMED"))
    # Include an equivalent-looking parameter with different wording and an unconfirmed parameter to trigger REBUILT_FROM_CONFIRMED_PARAMETERS.
    params.append({
        "name": "Инженерный параметр №21 конструкции дорожного покрытия",
        "old_value": params[0]["old_value"],
        "new_value": params[0]["new_value"],
        "unit": "м²",
        "location": long_loc,
    })
    works.append(work(21, "CONFIRMED"))
    params.append({"name": "Спорный узел опирания", "old_value": "10", "new_value": "15", "unit": "см", "location": long_loc})
    works.append(work(22, "CONFLICT", explanation="Расхождение"))
    source = card(
        change_summary="Короткое резюме.",
        old_state="Было.",
        new_state="Стало.",
        changed_parameters=params,
    )
    result = build_verified_revision(source, works)
    assert rev(result)["publication_state"] == "PARTIALLY_VERIFIED"
    assert rev(result)["prose"] == "REBUILT_FROM_CONFIRMED_PARAMETERS"
    assert len(result["changed_parameters"]) == 22
    for field in ("change_summary", "old_state", "new_state"):
        assert len(result[field]) <= 1300
    m = _re.search(r"и ещё (\d+) подтвержд\. парам\. \(см\. таблицу параметров\)", result["change_summary"])
    assert m is not None
    shown_in_summary = result["change_summary"].count("Инженерный параметр №")
    assert shown_in_summary + int(m.group(1)) == 21
    assert check_application(result, source) == []
