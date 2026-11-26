# Журналы комплекта: файлы, поля, единицы

Цепочка: эксперимент → конфигурация → прогон → стадия → обращение движка к модели → внешний запуск CLI → запрос к
модели внутри запуска → итог обращения.

| Уровень | Идентификатор | Где |
|---|---|---|
| Эксперимент | `experiment_id` = `pcv3_models_20261127` | все файлы |
| Конфигурация | `config_id`: `e2e/<набор>/<профиль>`, `miner_G1/<профиль>`, `verifier/<профиль>`, `consolidator/<профиль>` | все файлы |
| Прогон | `run_id`: метка сквозного прогона (`opus55_e1`) либо `<серия>/<профиль>/r<N>` / `p<N>` | все файлы |
| Стадия | `stage`: `MAPPING`, `MINING`, `UNMATCHED_REVIEW`, `DEDUPE`, `SOURCE_VERIFICATION`, стадия сведения, `PROBE` | calls, stages |
| Обращение движка | `call_uid` = `<папка журнала>#C<call_seq>`; `call_id` — идентификатор движка | calls.jsonl |
| Запуск CLI | `attempt_id` = `<папка журнала>#L<launch_seq>`; связь с обращением — `call_seq` | attempts.jsonl |
| Запрос внутри запуска | `requests[].request_index`, `message_id` (только Claude) | attempts.jsonl, usage_raw.jsonl |

Время: `*_utc` — ISO 8601, UTC, миллисекунды; длительности — секунды по монотонным часам процесса.
Токены — штуки, как сообщил провайдер. Стоимость — доллары США.

## Сырые журналы (`<папка прогона>/journal/`)

| Файл | Строка | Содержание |
|---|---|---|
| `events.jsonl` | событие | старты процесса (`process_start`, `resumed`), отметки стенда (`run_start`, `stand_ready`, `pipeline_returned`, `export_start`, `export_end`, `run_end`), ожидания (`retry_wait`, `limit_wait`, `technical_retry`), снимки подписки и нагрузки |
| `calls.jsonl` | обращение движка | стадия, запрошенная модель и рассуждение, время, статус и ошибка, хеши промпта, схемы, данных, текста входа и каждого изображения (с размером в пикселях и байтах), квитанция транспорта целиком, файл ответа |
| `launches.jsonl` | запуск CLI | команда (без текста входа), версия CLI, модель и уровень рассуждения из команды, время, код возврата, отказ, хеши отправленного текста и изображений, разбор потока событий |
| `usage_raw.jsonl` | сырой счётчик | счётчик провайдера без пересчёта и область его действия (`scope`) |
| `load.jsonl` | выборка раз в 30 с | средняя загрузка машины, свободная память, число процессов codex и claude на машине, число вызовов в работе |
| `raw/launch_<N>.stdout.jsonl.gz`, `.stderr.txt` | — | сырой поток событий CLI и stderr |
| `raw/call_<N>.response.json` | — | ответ модели, который получил движок (в том числе отклонённый затем проверкой) |

Общие хранилища по содержимому — `blobs/`: `payload/<sha256>.txt.gz` (полный текст входа модели), `images/<sha256>.<расш>`
(каждое отправленное изображение), `schema/<sha256>.json.gz` (схема ответа). По хешам из `calls.jsonl` вход любого
обращения восстанавливается полностью.

## Область действия счётчиков (`usage_raw.jsonl` → `scope`)

| `source` | `scope` | Что это |
|---|---|---|
| `claude.assistant.message.usage` | `request` | один запрос к модели внутри сессии CLI, снимок на начало ответа: вход верен, **выход занижен** — для итогов не используется |
| `claude.result.usage` → `iterations[]` | `request` | итоговый счётчик каждого запроса сессии; `input_tokens + cache_creation_input_tokens + cache_read_input_tokens` — размер контекста этого запроса |
| `claude.result.usage` | `cli_session_total` | итог сессии CLI = сумма её запросов |
| `claude.result.modelUsage` | `cli_session_total_by_model` | тот же итог по моделям + `thinkingTokens`, `costUSD`, `contextWindow`, `maxOutputTokens` |
| `codex.turn.completed.usage` | `cli_session_cumulative` | нарастающий итог сессии Codex CLI; отдельные запросы не видны |
| `codex.app_server.tokenUsage.last` | `last_request_of_thread` | счётчик последнего запроса (транспорт для входа длиннее одного хода) |

Правила: счётчики разных областей не складываются; в расход идёт один итог сессии на запуск CLI. `cached_input_tokens`
входит в `input_tokens`; рассуждение входит в `output_tokens` — второй раз они не прибавляются. Размер одного контекста
и сумма токенов за несколько запросов — разные числа: первое есть только у Claude (`requests[].context_tokens`).

## Нормализованные журналы (`logs/`, строит `normalize.py`)

### `attempts.jsonl` — один внешний запуск CLI

| Поле | Содержание |
|---|---|
| `attempt_id`, `call_seq`, `launch_seq`, `process_start_id` | идентификаторы и связь с обращением; `process_start_id` меняется при возобновлении |
| `transport` | `claude_cli_stream_json`, `codex_exec_json`, `codex_app_server` |
| `model_requested`, `models_reported`, `model_disclosed_by_transport` | запрошенная модель; модели, названные в потоке (Claude); раскрывает ли транспорт модель |
| `effort_requested`, `cli_version` | уровень рассуждения из команды, версия CLI |
| `started_utc`, `finished_utc`, `duration_s` | время запуска |
| `first_token_s` | **null**: поток CLI читается целиком после завершения процесса, меток времени в событиях нет |
| `exit_code`, `failure`, `failed` | код возврата; `TIMEOUT` / `CANCELLED`; итоговый признак отказа запуска |
| `completed_without_answer` | сессия Codex завершена и расход списан, но итогового сообщения нет (пустой или обрезанный ответ) |
| `requests_visible`, `requests[]` | число запросов к модели внутри сессии и их счётчики (Claude); у Codex **null** — транспорт не показывает |
| `structured_output_calls`, `structured_output_rejected` | выдачи ответа по схеме и отклонённые CLI (исправление формата внутри сессии; Claude) |
| `truncated_requests`, `stop_reason` | запросы, оборванные по пределу ответа (`max_tokens`) |
| `context_compactions` | сжатия контекста клиентом Codex (ответ после сжатия движок отклоняет) |
| `input_tokens`, `cached_input_tokens`, `cache_write_tokens`, `output_tokens`, `reasoning_tokens` | расход сессии в единой форме; **null** — счётчика нет, причина в `usage_missing_reason` |
| `usage_scope` | область действия исходного счётчика |
| `cost_usd_cli_estimate` | расчётная стоимость по прайсу из квитанции Claude CLI; это не списание по подписке; у Codex **null** — CLI стоимость не сообщает |
| `sent_text_sha256`, `sent_images`, `sent_image_sha256` | что фактически ушло в CLI |
| `stdout_file`, `stderr_file`, `source` | сырые файлы и строка сырого журнала |

Токены изображений отдельно не раскрывает ни один из двух транспортов — такой колонки нет; оценка движка по каждому
вызову лежит в квитанции (`calls.jsonl` → `receipt.context_budget`).

### `calls.jsonl` — одно обращение движка к модели

`call_uid`, `call_id`, `stage`, `status` (`OK` / `ERROR`), `error_code`, `error_message`, время, `inflight_calls_at_start`
(сколько обращений шло одновременно), хеши входа (`prompt_sha256`, `schema_sha256`, `data_sha256`, `payload_sha256`,
`image_sha256[]`), `launches` (число запусков CLI), расход (сумма по запускам), `usage_by_engine` (расход, который движок
записал в квитанцию), `cost_usd_cli_estimate`, `response_file`, `repo_commit`, `backend_tree`.

### `stages.csv` — стадия прогона

`calls`, `calls_error`, `launches`, `first_start_utc`, `last_end_utc`, `span_s` (от первого старта до последнего конца),
`calls_union_s` (объединение интервалов вызовов — время, когда шёл хотя бы один вызов), `calls_sum_s` (сумма длительностей
параллельных вызовов; это не время ожидания пользователя), `max_inflight_calls`, расход, расчётная стоимость.

### `runs.csv` — прогон

| Поле | Содержание |
|---|---|
| `wall_s`, `wall_scope` | для сквозного прогона — от старта прогона до готового отчёта (JSON и Excel); для изолированных серий — от первого вызова до конца последнего |
| `t_prepare_s` | от старта прогона до первого обращения к модели: подготовка источников и планирование |
| `t_calls_union_s`, `t_calls_sum_s` | время, когда шёл хотя бы один вызов; сумма длительностей вызовов |
| `t_local_s` | `wall_s − t_calls_union_s`: подготовка, проверка ответов, слияние, экспорт — всё, что не ожидание модели |
| `t_waits_s`, `waits` | ожидания перед повтором (перегрузка провайдера, лимит) |
| `t_export_s` | построение итогового представления и Excel |
| `process_starts` | число стартов процесса; больше 1 — прогон возобновлялся |
| `calls`, `calls_error`, `launches`, `launches_failed`, `launches_usage_unknown`, `launches_completed_without_answer` | счётчики обращений и запусков, включая неуспешные |
| `requests_visible`, `requests_unknown_launches` | запросы к модели (Claude); число запусков, где запросы не видны (Codex) |
| `input_tokens` … `reasoning_tokens` | расход прогона = сумма итогов сессий всех запусков, включая неуспешные |
| `failed_calls_input_tokens`, `failed_calls_output_tokens` | расход неуспешных обращений (входит в общий) |
| `cost_usd_cli_estimate` | сумма расчётной стоимости из квитанций Claude; у Codex пусто |
| `peak_inflight_calls` | фактический максимум одновременных обращений |

Пустая ячейка в CSV — значение не раскрыто транспортом (null), а не ноль.

## Сверка (`logs/RECONCILIATION.json`, строит `reconcile.py`)

A — обращения без запуска CLI (отказ до запуска — с кодом причины); B — запуски без обращения; C — запуски без потока
или без счётчика (с причиной); D — расхождение расхода обращения с квитанцией движка; E — сквозные прогоны: итог движка
против журнала, число обращений, которых нет в итоге движка; F — сумма запросов Claude против итога сессии; G — расход
неуспешных обращений и число запусков с неизвестным расходом. `problems` — расхождения без объяснения.

## Чего в журналах нет

Время первого токена; фактическая модель Codex; токены изображений отдельной категорией; списания по подписке (ни одна
из подписок их не сообщает — есть только снимок процента недельного лимита Claude, который хранит сам CLI, в событиях
`process_start` / `process_end`); расход оценщика и подготовки эксперимента (агенты-разметчики и координирующая сессия
работают вне стенда — их учёт в `scoring/EVALUATOR_COST.md`).
