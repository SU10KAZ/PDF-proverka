"""Задание очереди: дождаться, пока другая подписка освободится (0 обращений к моделям).

Смешанная конфигурация занимает обе подписки, а по протоколу на подписке одновременно идёт не больше одного сквозного
прогона. Это задание ставится в очередь перед смешанными прогонами и завершается, когда у очереди указанного канала
нет выполняемого задания и она либо исчерпана, либо остановлена (файл STOP, процесс очереди завершён).

Запуск: python .../stand/wait_channel.py --channel claude [--poll 30]
"""
from __future__ import annotations

import argparse
import json
import os
import time

import common


def state(channel: str) -> dict:
    protocol = common.kit() / "protocol"
    rows = lambda name: [json.loads(line) for line in (protocol / name).read_text(encoding="utf-8").splitlines() if line.strip()]  # noqa: E731
    queue = [job["job_id"] for job in rows(f"QUEUE_{channel}.jsonl")]
    started, finished = set(), set()
    for event in rows(f"EXECUTION_{channel}.jsonl") if (protocol / f"EXECUTION_{channel}.jsonl").exists() else []:
        (started if event.get("event") == "start" else finished).add(event.get("job_id"))
    pid_path = protocol / f"orchestrator_{channel}.pid"
    alive = False
    if pid_path.exists():
        try:
            os.kill(int(pid_path.read_text().strip()), 0)
            alive = True
        except (OSError, ValueError):
            alive = False
    return {"running": sorted(started - finished), "pending": [j for j in queue if j not in started and j != "END"],
            "orchestrator_alive": alive, "stop_file": (protocol / f"STOP_{channel}").exists()}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True, choices=("claude", "codex"))
    ap.add_argument("--poll", type=int, default=30)
    args = ap.parse_args()
    t0 = time.monotonic()
    while True:
        now = state(args.channel)
        free = not now["running"] and (not now["pending"] or now["stop_file"] or not now["orchestrator_alive"])
        if free:
            print(json.dumps({"at": common.now(), "channel": args.channel, "waited_s": round(time.monotonic() - t0, 1), **now}, ensure_ascii=False), flush=True)
            return
        time.sleep(args.poll)


if __name__ == "__main__":
    main()
