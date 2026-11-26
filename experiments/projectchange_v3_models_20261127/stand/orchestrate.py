"""Очередь заданий одной подписки: задания выполняются строго по одному, план и факт записываются.

Очередь — ``<комплект>/protocol/QUEUE_<канал>.jsonl`` (строка = задание: job_id, kind, argv, env, note).
Факт — ``<комплект>/protocol/EXECUTION_<канал>.jsonl`` (start / end / interrupted с временем и кодом возврата).
Задания можно дописывать в конец очереди во время работы. Остановка: файл ``protocol/STOP_<канал>``
(текущее задание доводится до конца) или строка очереди с job_id == "END".

Прерванное задание (процесс очереди убит) при следующем запуске помечается ``interrupted`` и НЕ перезапускается
под тем же идентификатором: повтор ставится в очередь отдельной строкой с новой меткой.

Запуск (из корня рабочей копии, отвязанным от терминала процессом):
  setsid nohup <venv>/python .../stand/orchestrate.py --channel codex > <комплект>/protocol/orchestrator_codex.log 2>&1 &
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import common


def read_lines(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def append(path: Path, row: dict) -> None:
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True)
    ap.add_argument("--idle-poll-s", type=int, default=30)
    args = ap.parse_args()
    kit = common.kit()
    protocol = kit / "protocol"
    queue, execution = protocol / f"QUEUE_{args.channel}.jsonl", protocol / f"EXECUTION_{args.channel}.jsonl"
    stop = protocol / f"STOP_{args.channel}"
    logs = protocol / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    pid_file = protocol / f"orchestrator_{args.channel}.pid"
    if pid_file.exists():
        try:
            other = int(pid_file.read_text().strip())
            os.kill(other, 0)
            print(f"очередь {args.channel} уже выполняется процессом {other}", flush=True)
            raise SystemExit(2)
        except (ValueError, ProcessLookupError, PermissionError):
            pass
    pid_file.write_text(str(os.getpid()))
    append(execution, {"event": "orchestrator_start", "at": common.now(), "pid": os.getpid()})
    # задания, начатые прежним процессом очереди и не законченные, — прерваны
    state: dict[str, str] = {}
    for row in read_lines(execution):
        if row.get("event") in ("start", "end", "interrupted"):
            state[row["job_id"]] = row["event"]
    for job_id, last in state.items():
        if last == "start":
            append(execution, {"event": "interrupted", "job_id": job_id, "at": common.now(),
                               "note": "процесс очереди был остановлен во время задания"})
            state[job_id] = "interrupted"
    python = sys.executable
    try:
        while True:
            if stop.exists():
                append(execution, {"event": "orchestrator_stop", "at": common.now(), "reason": "файл STOP"})
                break
            pending = [job for job in read_lines(queue) if job["job_id"] not in state]
            if not pending:
                time.sleep(args.idle_poll_s)
                continue
            job = pending[0]
            if job["job_id"] == "END":
                append(execution, {"event": "orchestrator_stop", "at": common.now(), "reason": "конец очереди"})
                break
            env = {**os.environ, "PYTHONPATH": ".", "PYTHONDONTWRITEBYTECODE": "1", "PCV3_MODELS_KIT": str(kit),
                   **{k: str(v) for k, v in (job.get("env") or {}).items()}}
            argv = [python, str(common.STAND / job["argv"][0]), *[str(a) for a in job["argv"][1:]]]
            log_path = logs / f"{job['job_id']}.stdout.log"
            started, t0 = common.now(), time.monotonic()
            append(execution, {"event": "start", "job_id": job["job_id"], "kind": job.get("kind"), "at": started,
                               "argv": job["argv"], "log": str(log_path.relative_to(kit))})
            state[job["job_id"]] = "start"
            with log_path.open("ab") as log:
                code = subprocess.call(argv, stdout=log, stderr=subprocess.STDOUT, env=env, cwd=os.getcwd())
            append(execution, {"event": "end", "job_id": job["job_id"], "kind": job.get("kind"), "started": started,
                               "at": common.now(), "wall_s": round(time.monotonic() - t0, 1), "exit_code": code})
            state[job["job_id"]] = "end"
            pause = int(job.get("pause_after_s") or 0)
            if pause:
                time.sleep(pause)
    finally:
        try:
            pid_file.unlink()
        except OSError:
            pass


if __name__ == "__main__":
    main()
