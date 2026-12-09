#!/bin/bash
# Полная цепочка гибрида на одной паре: текст → графика → остатки. Повторный запуск продолжает
# с непринятых запросов (принятые ответы не запрашиваются заново).
#   bash run_chain.sh <имя пары> <каталог прогона с исходниками> <метка> [профиль]
# Остановка между этапами: файл <results>/STOP_<метка>.
set -u
NAME=$1; RUN=$2; LABEL=$3; PROFILE=${4:-opus55}
WT=/home/coder/projects/PDF-proverka-worktrees/pcv3-hybrid
OUT=/home/coder/projects/PDF-proverka/experiments/projectchange_v3_hybrid_20261209/results
ST=$WT/experiments/projectchange_v3_hybrid_20261209/stand
PY="systemd-run --user --scope -q -p CPUQuota=320% -p AllowedCPUs=0-3 nice -n 10 /home/coder/auditmanager/current/venv/bin/python -B"
LOG=$OUT/chain_${LABEL}.log
cd $WT || exit 1
step() { echo "$(date -u +%FT%TZ) $*" >> $LOG; }
stop() { [ -e $OUT/STOP_${LABEL} ] && { step "STOP"; exit 0; }; }
step "START commit=$(git rev-parse --short HEAD) dirty=$(git status --porcelain --untracked-files=no | wc -l)"
$PY $ST/text_pass_run.py --name $NAME --run-dir $RUN --label ${LABEL}_t --out $OUT --profile $PROFILE >> $LOG 2>&1
step "text rc=$?"; stop
$PY $ST/graphic_pass_run.py --name $NAME --run-dir $RUN --text-pass $OUT/text_pass/${LABEL}_t \
    --label ${LABEL}_g --out $OUT --profile $PROFILE >> $LOG 2>&1
step "graphic rc=$?"; stop
$PY $ST/residual_pass_run.py --name $NAME --run-dir $RUN --text-pass $OUT/text_pass/${LABEL}_t \
    --graphic-pass $OUT/graphic_pass/${LABEL}_g --label ${LABEL}_r --out $OUT --profile $PROFILE >> $LOG 2>&1
step "residual rc=$?"
step "END"
