# Исполнитель прогонов ProjectChange V3 вне backend

## Зачем

10.12.2026: прогоны V3 (сравнение стадий) выполнялись в потоках процесса
backend и держали его от 40 минут до 2,5 часов. Пока шли прогоны, портал
отвечал минутами (журнал действий 08–10.12: список проектов — p90 14,7 с без
прогонов и 229–369 с при идущих, максимум 12 мин). Любая выкатка
перезапускала backend и обрывала анализ.

Исполнитель выносит прогоны V3 в отдельную службу `auditmanager-v3-runner`.
Backend кладёт заявку в файловую очередь и сразу отвечает; каждая заявка идёт
своим процессом из текущего релиза.

## Что выносится

| Заявка | Что делает процесс | Откуда |
|---|---|---|
| `pair_run` | прогон пары (в т.ч. досборка `resume_from_run_id`) | `POST …/pairs/{pair}/production/run` |
| `lane` | очередь пар одной подписки (Codex / Claude / Gemini) | `POST …/production/batch` |
| `consolidation` | повтор этапа «Сведение дублей» | `POST …/production/consolidation` |
| `selftest` | проверка исполнителя (пишет pid/cwd в файл) | вручную |

Ручной откат на legacy (`PROJECT_COMPARISON_ENGINE=legacy`), сравнение версий,
группы документов и разбор ИТ остаются в backend.

## Как устроено

Каталог `<COMPARISON_ROOT>/v3_runner/` (на проде
`/srv/auditmanager/data/comparison/v3_runner/`):

```
requests/<id>.json  заявка ждёт супервизор (пишет backend)
active/<id>.json    заявку взял супервизор: pid, релиз
done/<id>.json      итог: completed / failed / cancelled_before_start / exited
logs/<id>.log       вывод процесса заявки
supervisor.lock     flock держит живой супервизор
```

- Живость прогона и очереди определяется замками (этап 1, `5ad027995`):
  `.pair.lock` пары и `.production_batch_<дорожка>.lock` сессии. Упавший процесс
  снимает их сам. Поэтому backend при рестарте не считает такие прогоны
  оборванными, а портал по-прежнему видит `runner_active`.
- «Остановить анализ» доходит до процесса исполнителя заявкой
  `cancel_request.json` в каталоге пары. Прогон проверяет её раз в 2 с.
  Ещё не взятую заявку backend просто снимает (`cancelled_before_start`).
- Пока заявка ждёт запуска, `GET …/production/state` отдаёт `status=RUNNING`,
  `runner_pending=true` и сообщение «Анализ передан исполнителю V3, ожидает
  запуска…». Если процесс упал, не записав своё состояние, в ответе будут
  `runner_error` и сообщение об ошибке.
- Процесс заявки запускается интерпретатором и из каталога **реального** пути
  релиза (а не через `current`). Выкатка видит, что релиз используется, и не
  удаляет его (`deploy_center_release._release_dirs_in_use`). Новые заявки
  берут код нового релиза; рестарт службы при выкатке **не нужен**.
- `KillMode=process`: рестарт или остановка службы снимает только супервизор,
  идущие прогоны доживают.
- Выбор моделей (`shared/projectchange-models.env`) перечитывается при каждом
  запуске процесса заявки.
- Флаг `V3_EXTERNAL_RUNNER_ENABLED` выключен **или** супервизор не отвечает —
  backend выполняет V3 у себя, как раньше (в журнале — предупреждение).

## Установка (нужен root)

```bash
sudo install -m 0644 deploy/systemd/auditmanager-v3-runner.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now auditmanager-v3-runner.service
systemctl status auditmanager-v3-runner.service
```

Проверка без включения флага (backend продолжает работать по-старому):

```bash
cd /home/coder/auditmanager/current/app
../venv/bin/python -m backend.app.services.stage_comparison.v3_runner status
```

Ожидается `"supervisor_alive": true`. Запускать `status` нужно с тем же
`COMPARISON_ROOT`, что у службы. Проще всего смотреть на файл
`/srv/auditmanager/data/comparison/v3_runner/supervisor.lock` и журнал
`journalctl -u auditmanager-v3-runner`.

## Включение

1. Убедиться, что служба работает.
2. Дописать `V3_EXTERNAL_RUNNER_ENABLED=1` в
   `/home/coder/auditmanager/shared/projectchange-models.env`.
3. Перезапустить backend, когда нет идущих прогонов: это последний рестарт,
   который их обрывает.
4. Запустить одну пару и проверить: в `v3_runner/active/` появилась заявка,
   у процесса `cwd` = `releases/<релиз>/app`, портал показывает этапы,
   «Остановить анализ» срабатывает за несколько секунд.

## Откат

Убрать флаг из `projectchange-models.env` и перезапустить backend: новые
прогоны снова пойдут в backend. Идущие в исполнителе прогоны доработают сами.
Службу можно оставить или остановить (`systemctl stop`), это идущие процессы
не прервёт.

## Ограничения

- Супервизор — единственная точка запуска. Пока он стоит, заявки ждут в
  `requests/`, а портал показывает «ожидает запуска». Backend при живом флаге и
  мёртвом супервизоре выполняет V3 у себя.
- Изменение кода самого супервизора (`v3_runner.py`, функции `serve`/`tick`)
  вступает в силу после `systemctl restart auditmanager-v3-runner`. Идущие
  прогоны рестарт не трогает.
- Разрешения sudoers для деплоя покрывают только рестарт backend. Рестарт
  исполнителя — вручную.
