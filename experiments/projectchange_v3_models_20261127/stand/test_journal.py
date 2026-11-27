"""Короткий тест измерений: повтор, ошибка, обрезанный ответ и возобновление не теряются в сводке.

Обращений к моделям нет: вместо CLI Codex и Claude подставлен ``fake_cli.py``, а вызовы идут через настоящие
провайдер и шлюз движка — то есть через те же обёртки журнала, что в прогонах.

Запуск из корня рабочей копии:
  PYTHONPATH=. <venv>/python experiments/projectchange_v3_models_20261127/stand/test_journal.py
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
FAKE = str(HERE / "fake_cli.py")
SCHEMA = {"type": "object", "properties": {"ok": {"type": "boolean"}}, "required": ["ok"], "additionalProperties": False}


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="pcv3_journal_test_"))
    os.chmod(FAKE, 0o755)
    os.environ["STAGE_COMPARISON_AI_CODEX_BIN"] = FAKE
    os.environ["FAKE_CLI_STATE"] = str(work / "fake_state")
    os.environ["STAGE_COMPARISON_AI_ENV_ALLOWLIST_EXTRA"] = "FAKE_CLI_STATE"
    sys.path.insert(0, str(HERE))
    import normalize
    import reconcile
    from journal import Journal

    from backend.app.services.project_change_v3.provider import ClaudeOpusProvider, CodexProvider, ProviderError
    from backend.app.services.stage_comparison.ai import gateway

    # состояние подставного CLI должно дойти до дочернего процесса: шлюз чистит окружение по белому списку
    original_env = gateway._clean_env
    gateway._clean_env = lambda run_id: {**original_env(run_id), "FAKE_CLI_STATE": os.environ["FAKE_CLI_STATE"]}

    kit = work / "kit"
    root = kit / "testseries"

    def call(provider, text, call_id):
        try:
            return provider.complete(stage="TEST", call_id=call_id, pair_id="t", prompt=text, data={"n": call_id},
                                     schema=SCHEMA, images=[]), None
        except ProviderError as exc:
            return None, exc.code

    codex = lambda: CodexProvider(model="fake-codex")                                   # noqa: E731
    claude = lambda: ClaudeOpusProvider(model="claude-fake", binary=FAKE)             # noqa: E731
    outcomes = {}
    journal = Journal(root, experiment_id="test", config_id="cfg", run_id="run1", series="test", blobs=kit / "blobs",
                      sample_load_s=0).start(reason="test")
    outcomes["codex_ok"] = call(codex(), "задание [[FAKE:ok]]", "c1")
    outcomes["codex_error"] = call(codex(), "задание [[FAKE:error]]", "c2")
    outcomes["codex_truncated"] = call(codex(), "задание [[FAKE:truncated]]", "c3")
    outcomes["claude_ok"] = call(claude(), "задание [[FAKE:ok]]", "c4")
    outcomes["claude_truncated"] = call(claude(), "задание [[FAKE:truncated]]", "c5")
    outcomes["claude_format_retry"] = call(claude(), "задание [[FAKE:format_retry]]", "c6")
    # повтор стенда: первая попытка — отказ провайдера, вторая — ответ
    outcomes["retry_first"] = call(codex(), "задание [[FAKE:fail_once:k1]]", "c7_a1")
    outcomes["retry_second"] = call(codex(), "задание [[FAKE:fail_once:k1]]", "c7_a2")
    journal.stop()
    # возобновление: новый процесс журнала на той же папке продолжает нумерацию и виден как второй старт
    resumed = Journal(root, experiment_id="test", config_id="cfg", run_id="run1", series="test", blobs=kit / "blobs",
                      sample_load_s=0).start(reason="resume")
    outcomes["after_resume"] = call(claude(), "задание [[FAKE:ok]]", "c8")
    # ответ упёрся в предел выхода, CLI сам продолжил вторым запросом — обращение принято, но обрезание должно быть видно
    outcomes["claude_limit_continue"] = call(claude(), "задание [[FAKE:limit_continue]]", "c9")
    # смешанная конфигурация: исполнитель выбирается по имени стадии, квитанция — от того, кто выполнил обращение
    import common
    import copy
    routing = common.RoutingProvider(codex(), {"TEST_ROUTED": claude()})
    clone = copy.copy(routing)
    routed = {}
    for stage, call_id in (("TEST", "c10"), ("TEST_ROUTED", "c11")):
        try:
            clone.complete(stage=stage, call_id=call_id, pair_id="t", prompt="задание [[FAKE:ok]]", data={"n": call_id}, schema=SCHEMA, images=[])
        except ProviderError as exc:
            routed[call_id] = ("ERROR", exc.code)
            continue
        routed[call_id] = (clone.last_transport or {}).get("model") or (clone.last_transport or {}).get("requested_model")
    resumed.stop()

    data = normalize.build(kit)
    report = reconcile.check(kit, data)
    run = data["runs"][0]
    calls = {c["call_id"]: c for c in data["calls"]}
    attempts = data["attempts"]
    limit = next(a for a in attempts if a["call_seq"] == calls["c9"]["call_seq"])
    checks = {
        "все 12 обращений в сводке": run["calls"] == 12 and len(data["calls"]) == 12,
        "все 12 запусков CLI в сводке": run["launches"] == 12 and len(attempts) == 12,
        "смешанная конфигурация: стадия по умолчанию ушла в Codex, назначенная — в Claude; исходный объект не тронут":
            next(a for a in attempts if a["call_seq"] == calls["c10"]["call_seq"])["transport"] == "codex_exec_json"
            and next(a for a in attempts if a["call_seq"] == calls["c11"]["call_seq"])["transport"] == "claude_cli_stream_json"
            and calls["c10"]["model_requested"] == "fake-codex" and calls["c11"]["model_requested"] == "claude-fake"
            and routing.last_transport is None,
        "ошибки учтены (4 неуспешных обращения)": run["calls_error"] == 4
        and {k for k, v in outcomes.items() if v[1]} == {"codex_error", "codex_truncated", "claude_truncated", "retry_first"},
        "повтор виден двумя обращениями, первое — отказ": calls["c7_a1"]["status"] == "ERROR" and calls["c7_a2"]["status"] == "OK",
        "обрезанные ответы Claude видны (отказ по пределу + продолжение после предела = 2)": run["truncated_requests"] == 2,
        "продолжение после предела выхода: обращение принято, 2 запроса, первый восстановлен вычитанием из итога сессии":
            calls["c9"]["status"] == "OK" and limit["requests_visible"] == 2 and limit["output_limit_hits"] == 1
            and limit["requests"][0]["output_tokens"] == 128000 and limit["requests"][1]["output_tokens"] == 45,
        "снимок недельного лимита подписки из потока сохранён": limit["subscription_seven_day_utilization"] == 0.33,
        "исправление формата внутри сессии видно (1 отклонённая выдача, 2 запроса)": run["structured_output_rejected"] == 1
        and next(a for a in attempts if a["call_seq"] == calls["c6"]["call_seq"])["requests_visible"] == 2,
        "возобновление видно (2 старта процесса, нумерация продолжена)": run["process_starts"] == 2
        and calls["c8"]["call_seq"] == 9,
        # расход: Codex ok/truncated/retry_second дали turn.completed (3 × 1000/50); Codex error и первый повтор — без счётчика;
        # Claude ok ×2 = 510/40, truncated = 510/40, format_retry = 1082/85, limit_continue = 1082/128045
        "расход входа сходится, включая неуспешные обращения": run["input_tokens"] == 4 * 1000 + 4 * 510 + 2 * 1082,
        "расход выхода сходится": run["output_tokens"] == 4 * 50 + 4 * 40 + 85 + 128045,
        "расход неуспешных обращений выделен": run["failed_calls_input_tokens"] == 1000 + 510
        and report["G_failed_call_tokens"]["input_tokens"] == 1510,
        "запуски с неизвестным расходом сосчитаны (2) и имеют причину": report["G_launches_usage_unknown"] == 2
        and all(row["reason"] for row in report["C_launches_usage_unknown"]),
        "кэш и рассуждение не прибавлены второй раз": run["cached_input_tokens"] == 4 * 200 + 2 * 500
        and run["reasoning_tokens"] == 4 * 30 + 6 * 15,
        "сумма запросов внутри сессии Claude равна итогу сессии": not report["F_claude_request_sum_mismatch"],
        "сверка без необъяснённых расхождений": report["ok"],
        # отказавших запусков три (ошибка Codex, первая попытка повтора, обрезанный ответ Claude); уведомление Codex
        # о Code Mode есть в каждом потоке Codex и отказом не считается
        "уведомление Codex не считается отказом запуска": run["launches_failed"] == 3,
        "обрезанный ответ Codex виден (сессия завершена, ответа нет)": run["launches_completed_without_answer"] == 1
        and calls["c3"]["status"] == "ERROR",
    }
    print(json.dumps({"outcomes": {k: (bool(v[0]), v[1]) for k, v in outcomes.items()},
                      "run": {k: run[k] for k in ("calls", "calls_error", "launches", "launches_failed", "launches_usage_unknown",
                                                  "truncated_requests", "structured_output_rejected", "process_starts",
                                                  "input_tokens", "cached_input_tokens", "output_tokens", "reasoning_tokens",
                                                  "failed_calls_input_tokens", "cost_usd_cli_estimate")},
                      "problems": report["problems"]}, ensure_ascii=False, indent=1))
    failed = [name for name, ok in checks.items() if not ok]
    for name, ok in checks.items():
        print(("ПРОЙДЕНО  " if ok else "ОТКАЗ     ") + name)
    shutil.rmtree(work, ignore_errors=True)
    print(f"итог: {len(checks) - len(failed)} из {len(checks)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
