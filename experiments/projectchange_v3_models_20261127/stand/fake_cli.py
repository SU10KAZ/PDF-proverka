#!/home/coder/auditmanager/current/venv/bin/python
"""Подставной CLI для теста измерений: изображает потоки ``codex exec --json`` и ``claude -p stream-json``.

К моделям не обращается. Поведение задаёт метка в тексте запроса: [[FAKE:ok]], [[FAKE:error]],
[[FAKE:truncated]], [[FAKE:format_retry]], [[FAKE:limit_continue]] (ответ упёрся в предел выхода, CLI Claude сам
просит модель продолжить вторым запросом той же сессии), [[FAKE:fail_once:<ключ>]] (первый запуск с этим ключом —
отказ, следующий — ответ; состояние хранится в папке ``FAKE_STATE`` рядом со скриптом либо в /tmp).
"""
import json
import os
import re
import sys
from pathlib import Path

ANSWER = {"ok": True}


def emit(event: dict) -> None:
    sys.stdout.write(json.dumps(event, ensure_ascii=False) + "\n")


def scenario(text: str) -> tuple[str, str]:
    match = re.search(r"\[\[FAKE:([a-z_]+)(?::([A-Za-z0-9_]+))?\]\]", text)
    return (match.group(1), match.group(2) or "") if match else ("ok", "")


def fail_once(key: str) -> bool:
    state = Path(os.environ.get("FAKE_CLI_STATE") or Path(__file__).resolve().parent / ".fake_state")
    state.mkdir(parents=True, exist_ok=True)
    marker = state / f"{key}.seen"
    if marker.exists():
        return False
    marker.write_text("1")
    return True


def codex(argv: list[str]) -> int:
    text = sys.stdin.read()
    kind, key = scenario(text)
    out_file = argv[argv.index("-o") + 1]
    emit({"type": "thread.started", "thread_id": "fake-thread"})
    emit({"type": "turn.started"})
    emit({"type": "item.completed", "item": {"id": "n1", "type": "error", "message": "Code Mode is unavailable (fake notice)"}})
    usage = {"input_tokens": 1000, "cached_input_tokens": 200, "cache_write_input_tokens": 0, "output_tokens": 50,
             "reasoning_output_tokens": 30}
    if kind == "error" or (kind == "fail_once" and fail_once(key)):
        emit({"type": "turn.failed", "error": {"message": "fake provider failure 500"}})
        sys.stderr.write("fake: stream error 500\n")
        return 1
    if kind == "truncated":
        # ход завершён, расход списан, но сообщения с ответом нет — ответ обрезан
        emit({"type": "turn.completed", "usage": usage})
        return 0
    emit({"type": "item.completed", "item": {"id": "m1", "type": "agent_message", "text": json.dumps(ANSWER)}})
    emit({"type": "turn.completed", "usage": usage})
    Path(out_file).write_text(json.dumps(ANSWER), encoding="utf-8")
    return 0


def claude(argv: list[str]) -> int:
    model = argv[argv.index("--model") + 1]
    line = sys.stdin.readline()
    content = json.loads(line)["message"]["content"]
    kind, key = scenario(content[-1]["text"])
    emit({"type": "system", "subtype": "init", "model": model, "claude_code_version": "fake-1.0", "tools": ["StructuredOutput"],
          "mcp_servers": [], "apiKeySource": "none", "permissionMode": "default"})
    request = {"input_tokens": 10, "cache_creation_input_tokens": 500, "cache_read_input_tokens": 0, "output_tokens": 40}
    model_usage = lambda inp, out, write, read: {model: {"inputTokens": inp, "outputTokens": out, "cacheReadInputTokens": read,  # noqa: E731
                                                         "cacheCreationInputTokens": write, "thinkingTokens": 15, "costUSD": 0.01,
                                                         "contextWindow": 1000000, "maxOutputTokens": 128000}}
    if kind == "error" or (kind == "fail_once" and fail_once(key)):
        emit({"type": "result", "subtype": "error_during_execution", "is_error": True, "result": "API Error: 500 fake",
              "usage": {}, "modelUsage": {}, "num_turns": 0, "session_id": "fake"})
        return 1
    if kind == "truncated":
        emit({"type": "assistant", "message": {"id": "msg_t", "model": model, "stop_reason": "max_tokens", "usage": request,
                                               "content": [{"type": "text", "text": "{\"ok\": tr"}]}})
        emit({"type": "result", "subtype": "error_max_output_tokens", "is_error": True, "result": "max output tokens reached",
              "stop_reason": "max_tokens", "usage": request, "modelUsage": model_usage(10, 40, 500, 0), "total_cost_usd": 0.01,
              "num_turns": 1, "session_id": "fake"})
        return 1
    if kind == "format_retry":
        emit({"type": "assistant", "message": {"id": "msg_1", "model": model, "stop_reason": "tool_use", "usage": request,
                                               "content": [{"type": "tool_use", "id": "t1", "name": "StructuredOutput", "input": {}}]}})
        emit({"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "is_error": True,
                                                                        "content": "InputValidationError: could not be parsed as JSON"}]}})
        second = {"input_tokens": 12, "cache_creation_input_tokens": 60, "cache_read_input_tokens": 500, "output_tokens": 45}
        emit({"type": "assistant", "message": {"id": "msg_2", "model": model, "stop_reason": "tool_use", "usage": second,
                                               "content": [{"type": "tool_use", "id": "t2", "name": "StructuredOutput", "input": ANSWER}]}})
        total = {"input_tokens": 22, "cache_creation_input_tokens": 560, "cache_read_input_tokens": 500, "output_tokens": 85}
        emit({"type": "result", "subtype": "success", "is_error": False, "structured_output": ANSWER, "stop_reason": "end_turn",
              "usage": total, "modelUsage": model_usage(22, 85, 560, 500), "total_cost_usd": 0.02, "num_turns": 2, "session_id": "fake"})
        return 0
    if kind == "limit_continue":
        # Как в настоящем потоке: у событий assistant stop_reason пуст, счётчик выхода — снимок на начало ответа;
        # итог сессии — сумма двух запросов, а iterations содержит только последний запрос.
        emit({"type": "rate_limit_event", "rate_limit_info": {"status": "allowed_warning", "rateLimitType": "seven_day",
                                                              "utilization": 0.33, "resetsAt": 1796256000}})
        emit({"type": "assistant", "message": {"id": "msg_1", "model": model, "stop_reason": None, "usage": {**request, "output_tokens": 7},
                                               "content": [{"type": "text", "text": "{\"ok\": tr"}]}})
        emit({"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": "Output token limit hit. Resume directly — "
                                                                        "no apology, no recap of what you were doing."}]}})
        last = {"input_tokens": 12, "cache_creation_input_tokens": 60, "cache_read_input_tokens": 500, "output_tokens": 45}
        emit({"type": "assistant", "message": {"id": "msg_2", "model": model, "stop_reason": None, "usage": {**last, "output_tokens": 3},
                                               "content": [{"type": "tool_use", "id": "t2", "name": "StructuredOutput", "input": ANSWER}]}})
        total = {"input_tokens": 22, "cache_creation_input_tokens": 560, "cache_read_input_tokens": 500, "output_tokens": 128045,
                 "iterations": [last]}
        emit({"type": "result", "subtype": "success", "is_error": False, "structured_output": ANSWER, "stop_reason": "end_turn",
              "usage": total, "modelUsage": model_usage(22, 128045, 560, 500), "total_cost_usd": 0.5, "num_turns": 2, "session_id": "fake"})
        return 0
    emit({"type": "assistant", "message": {"id": "msg_1", "model": model, "stop_reason": "tool_use", "usage": request,
                                           "content": [{"type": "tool_use", "id": "t1", "name": "StructuredOutput", "input": ANSWER}]}})
    emit({"type": "result", "subtype": "success", "is_error": False, "structured_output": ANSWER, "stop_reason": "end_turn",
          "usage": request, "modelUsage": model_usage(10, 40, 500, 0), "total_cost_usd": 0.01, "num_turns": 1, "session_id": "fake"})
    return 0


def main() -> int:
    argv = sys.argv[1:]
    if "--version" in argv:
        print("fake-cli 1.0")
        return 0
    if argv and argv[0] == "exec":
        return codex(argv)
    return claude(argv)


if __name__ == "__main__":
    sys.exit(main())
