"""Расписание запусков: порядок перемешан воспроизводимым генератором и записан до первого запуска серии.

Для каждой подписки (канала) — свой порядок: за одну подписку одновременно идёт один сквозной прогон.
Запуск: python .../stand/make_schedule.py [--seed 20261127]   (повторный запуск с тем же зерном даёт тот же файл)
"""
from __future__ import annotations

import argparse
import random

import common

CHANNELS = {"claude": ["opus55", "sonnet55", "haiku55"], "codex": ["sol61", "sol62", "astra62"]}
E2E_SETS = {"eom": ("e", 3), "control272": ("c", 2)}     # набор: (буква метки, число сквозных повторов на модель)


def shuffled(seed: int, series: str, channel: str, rows: list[dict]) -> list[dict]:
    rows = list(rows)
    random.Random(f"{seed}:{series}:{channel}").shuffle(rows)
    return [{"order": index, **row} for index, row in enumerate(rows, start=1)]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=20261127)
    args = ap.parse_args()
    schedule = {"seed": args.seed, "generator": "random.Random(f'{seed}:{series}:{channel}').shuffle — Python 3.12",
                "created": common.now(), "channels": CHANNELS,
                "rule": "порядок фиксирован до запуска; за одну подписку одновременно один сквозной прогон; "
                        "изолированные серии на той же подписке не пересекаются со сквозными прогонами",
                "miner": {}, "verifier": {}, "consolidator": {}, "e2e": {}}
    for channel, profiles in CHANNELS.items():
        isolated = [{"profile": p, "repeat": r} for p in profiles for r in (1, 2, 3)]
        schedule["miner"][channel] = shuffled(args.seed, "miner", channel, isolated)
        schedule["verifier"][channel] = shuffled(args.seed, "verifier", channel, isolated)
        schedule["consolidator"][channel] = shuffled(args.seed, "consolidator", channel, isolated)
        e2e = [{"profile": p, "set": name, "repeat": r, "label": f"{p}_{letter}{r}"}
               for p in profiles for name, (letter, count) in E2E_SETS.items() for r in range(1, count + 1)]
        schedule["e2e"][channel] = shuffled(args.seed, "e2e", channel, e2e)
    path = common.kit() / "protocol" / "SCHEDULE.json"
    if path.exists():
        previous = common.read_json(path)
        same = all(previous.get(k) == schedule[k] for k in ("seed", "miner", "verifier", "consolidator", "e2e"))
        print("расписание уже записано;", "совпадает с пересчитанным" if same else "ОТЛИЧАЕТСЯ от пересчитанного — файл не изменён")
        return
    common.write_json(path, schedule)
    for channel in CHANNELS:
        print(channel, "miner:", " ".join(f"{r['profile']}/r{r['repeat']}" for r in schedule["miner"][channel]))
        print(channel, "e2e:  ", " ".join(r["label"] for r in schedule["e2e"][channel]))


if __name__ == "__main__":
    main()
