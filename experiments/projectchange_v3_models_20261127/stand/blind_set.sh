#!/bin/bash
# Обезличенный набор ответов для разметчиков: scoring/blind/<набор>/answers, ключ — scoring/blind_keys/<набор>.json.
# Запуск: blind_set.sh <набор> <зерно> <папка серии> [<папка серии> ...]
set -euo pipefail
KIT="${PCV3_MODELS_KIT:-/home/coder/projects/PDF-proverka/experiments/projectchange_v3_models_20261127/results}"
PY="${PCV3_PYTHON:-/home/coder/auditmanager/current/venv/bin/python}"
NAME="$1"; SEED="$2"; shift 2
cd "$KIT/scoring"
"$PY" -I blind_export.py "$@" --out "blind/$NAME" --seed "$SEED"
mkdir -p blind_keys "blind/$NAME/labels"
mv "blind/$NAME/KEY_DO_NOT_SHARE.json" "blind_keys/$NAME.json"
ls "blind/$NAME/answers" | wc -l
