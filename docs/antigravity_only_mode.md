# Режим «только Antigravity»: модели по этапам конвейера

Статус: **реализован, включается пресетом «Только Antigravity»** в окне «Конфигурация моделей»
портала. Только центр: удалённым воркерам пресет не выдаётся.

Режим: 100% вызовов моделей конвейера идут через standalone `agy` CLI (подписка Antigravity,
`Gemini Models`), без вызовов Claude CLI, Codex CLI и OpenRouter. Вместе с пресетом
автоматически включаются проверенные антишумовые правила и докрученная калибровка `КРИТИЧЕСКОЕ`
(`backend/app/pipeline/stages/prepare/antinoise_prompts.py`), а также обязательная проверка
полноты блоков после этапа `01`.

## Раскладка по этапам

| Этап | Ключ таблицы | Фактическая модель / действие |
|---|---|---|
| `01 Блоки` | `ensemble/antigravity-only` | `agy/gemini-helium-high` (1 нога, `parallelism=3`, `timeout_s=600`) + судья `agy/gemini-helium-medium` (gap-search). Для `ВК`/`ОВ` добавляется проверка числовых суффиксов артикулов фитингов. |
| `02 Текст` | `agy/gemini-4-neon-medium` | JSON-режим с нарезкой по листам и `ANTINOISE_S02_BLOCK` (6 фильтров + калибровка `severity`) |
| `03 Свод` | `agy/gemini-helium-medium` | Базовый свод (`targeted=0`) с `ANTINOISE_S03_BLOCK` (ужесточённый запрет завышать `КРИТИЧЕСКОЕ` на арифметике/ведомостях; не склеивать разнородные дефекты) |
| `Верификатор + Страж` | `agy/gemini-helium-medium` | Детерминированные проверки + `absence_guard.run_agy_verification` (`run_agy_json_sync`) |
| `04 Нормы` | `agy/gemini-4-neon-medium` | Сверка пунктов Python + `clause_binding` через `agy` CLI |
| `04b Пересмотр` | `agy/gemini-helium-medium` | `run_norm_fix` / `run_optimization_norm_fix` через `agy` CLI |
| `05 Оптимизация` | `ensemble/antigravity-opt` | 2 ветки параллельно: `agy/gemini-4-neon-medium` (текст, без PNG) + `agy/gemini-helium-high` (с PNG) + `ANTINOISE_S05_BLOCK` |
| `C OPT Critic` | `agy/gemini-4-neon-low` | Критик оптимизаций + детерминированное дополнение |
| `F OPT Fix` | `agy/gemini-4-neon-low` | Детерминированная правка при `OPTIMIZATION_CRITIC_DETERMINISTIC=true` |

## Основание (бенчмарк Alia-10, 2026-12)

Прогон 10 актуальных проектов `214_Alia_ASTERUS` по 10 дисциплинам (`EOM, SS, OV, VK, KM, KJ, GP, TX, ITP, AR`,
`328/328` блоков, `0` внешних вызовов CLI, слепой судья `claude-sonnet-5-5 medium`):

- **Подтверждённые экспертами замечания (`58` шт.):** `46/58` строго (`79,3%`), `56/58` с учётом `partial` (`96,6%`);
  `100%` (loose) против `Только Claude` (`AR`: `8/8`) и `Только Codex` (`KM/TX/ITP`: `12/12`).
- **Критические (`5` шт.):** `3/5` строго, `5/5` (`100%`) с учётом `partial` (оба `partial` — `SS/F-002`, `ITP/F-003` — присутствуют в `03_findings.json`).
- **Отклонённые экспертами замечания прода (`232` шт.):** `232 → 77` (`−66,8%`).
- **Точность на пересечении с оценённым пулом прода:** `20,0% → 37,4%` (при росте общего числа карточек `290 → 359`).
- **Оптимизации:** `6/6` (`100%`) подтверждённых, пересечение с отклонёнными — `158 → 96` (`−39,2%`).
- **Расход недельной квоты `Gemini Models`:** `10,36%` за все 10 проектов (~`1,04%` на проект).

## Проверка полноты этапа `01` и переменные окружения

После инцидента на первом прогоне `GP/13АВ-РД-ГП2` (молчаливый переход к `02` с пустым `01_blocks_analysis.json`)
в `block_analysis/runner.py` добавлен health-gate: для `ensemble/antigravity-only` он **включён всегда**
(при `blocks_failed > 0`, `not_analyzed > 0` или `blocks_ok < blocks_total` этап завершается ошибкой и не пускает аудит дальше).
Для остальных пресетов включается флагом `STAGE01_REQUIRE_COMPLETE_BLOCKS=true`.

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `AUDIT_AGY_CLI` | авто (`PATH`, `~/.gemini/bin/agy`) | Путь к бинарю `agy` |
| `STAGE01_ANTIGRAVITY_ONLY_LEG_MODEL` | `agy/gemini-helium-high` | Модель детектора этапа `01` |
| `STAGE01_ANTIGRAVITY_ONLY_JUDGE_MODEL` | `agy/gemini-helium-medium` | Модель судьи gap-search этапа `01` |
| `STAGE01_ANTIGRAVITY_PARALLELISM` | `3` | Параллельность блоков этапа `01` (безопасно для тяжёлых PNG `GP`) |
| `STAGE01_ANTIGRAVITY_TIMEOUT_S` | `600` | Таймаут на блок этапа `01` (`block_hard_timeout_s = 900s`) |
| `STAGE01_REQUIRE_COMPLETE_BLOCKS` | `false` | Включить обязательную полноту этапа `01` и для других пресетов |
| `AUDIT_OPTIMIZATION_ANTIGRAVITY_PRIMARY_MODEL` | `agy/gemini-4-neon-medium` | Текстовая ветка этапа `05` |
| `AUDIT_OPTIMIZATION_ANTIGRAVITY_VISUAL_MODEL` | `agy/gemini-helium-high` | Визуальная ветка этапа `05` |
| `AUDIT_ANTINOISE_PROMPTS_ENABLED` | `false` | Включить антишум-блоки и вне пресета Antigravity |
| `AUDIT_SKIP_AGY_AUTH_PREFLIGHT` | `0` | Пропустить preflight `agy usage --json` (только для отладки) |

## Авторизация `agy` CLI

Если в окне моделей или на preflight этапа `01` появилась ошибка авторизации, выполните на сервере в чистом окружении:

```bash
env -i HOME="$HOME" USER="$USER" PATH="$HOME/.gemini/bin:/usr/local/bin:/usr/bin:/bin" TERM=xterm-256color LANG=C.UTF-8 agy
```

Проверка: `GET /api/audit/antigravity/status` (или кнопка «Только Antigravity» в окне «Конфигурация моделей»).
