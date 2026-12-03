# ProjectChange V3: боевая конфигурация A2t (Sol 6.2 и Opus 5.5)

Решение инженера от 03.12.2026: алгоритм A2t работает отдельно на подписке Codex (Sol 6.2) и
отдельно на подписке Claude (Opus 5.5); модель выбирает инженер при запуске, в одном прогоне
модели не смешиваются (охрана `v3_model_mixing`).

Основание — приёмочная серия `experiments/projectchange_v3_a2_20261201/results/protocol/PROTOCOL_A2.md`:

| Модель | ЭОМ, найдено из 19 | Ложных в отчёте | Медиана времени ЭОМ | Пороги |
|---|---|---|---|---|
| Sol 6.2 A2t | 16, 18, 18 | 0, 1, 1 | 36,1 мин | все пройдены |
| Opus 5.5 A2t | 16, 15, 13 | 0, 1, 0 | 32,2 мин | порог полноты не пройден; принята решением инженера |

Opus 5.5 делает крупные карточки и теряет мелкие изменения внутри них (в эталоне — клапаны,
контакторы, дренажные насосы, слаботочные щиты, поштучные пары щитов дымоудаления).

## Что входит

Слои A1 (флаги и модули — `docs/project_change_v3_a1.md`) плюс:

| Флаг | Что включает |
|---|---|
| `PROJECT_COMPARISON_V3_PROMPT_SET=a2` | Набор промптов a2: правило проверки о распознанном тексте. |
| `PROJECTCHANGE_CONSOLIDATOR_COMPOSITE_PUBLISH=1` | Составная карточка канала отчёта публикуется в отчёте с пометкой в Excel, а не уходит на проверку инженера. |
| `PROJECT_COMPARISON_V3_MINER_MAX_ATTEMPTS=3` | Третья попытка поиска изменений при отказе проверки происхождения (допустимо 2 или 3). |
| `PROJECT_COMPARISON_V3_MINER_TIMEOUT_RETRY=1` | Один повтор того же вызова поиска изменений при таймауте модели; на попытки отказов не расходуется. |
| `PROJECT_COMPARISON_V3_DEFAULT_PROFILE=sol62` | Модель установки по умолчанию (без флага — `astra62` при провайдере codex). Неизвестное значение — ошибка при запуске. |
| `PROJECT_COMPARISON_V3_MODEL_CHOICES=sol62,opus55` | Меню выбора модели. |

Досборка упавшего прогона без явного выбора модели идёт на модели исходного прогона, даже если
эта модель снята из меню; новый прогон на снятой модели не запускается.

## Строки для `/home/coder/auditmanager/shared/projectchange-models.env`

```bash
PROJECT_COMPARISON_V3_MODEL_CHOICES=sol62,opus55
PROJECT_COMPARISON_V3_DEFAULT_PROFILE=sol62
PROJECT_COMPARISON_V3_APPLY_VERIFICATION=1
PROJECT_COMPARISON_V3_VERIFY_ALL=1
PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1
PROJECT_COMPARISON_V3_SHEET_IDENTITY=1
PROJECT_COMPARISON_V3_TOC_INTEGRITY=1
PROJECT_COMPARISON_V3_CLAIM_GUARDS=1
PROJECT_COMPARISON_V3_PROMPT_SET=a2
PROJECTCHANGE_CONSOLIDATOR_COMPOSITE_PUBLISH=1
PROJECT_COMPARISON_V3_MINER_MAX_ATTEMPTS=3
PROJECT_COMPARISON_V3_MINER_TIMEOUT_RETRY=1
```

Строка `PROJECT_COMPARISON_V3_MODEL_CHOICES` заменяет прежнюю (`astra62,sol62,opus55,sonnet55`), остальные
добавляются. `PROJECTCHANGE_CONSOLIDATOR_MAX_CALLS=100` и пути CLI в файле уже есть. `PROJECT_COMPARISON_V3_PROVIDER=codex`
и базовые флаги `ALLOW_INFERENCE`, `ABSENCE_CHECK`, `NUMERIC_CHECK`, `OPTION_CHECK`, `DOCUMENTARY_FLAG`, `TABLE_ROWS`,
`DEDUPE_LOSSLESS` (на 03.12.2026) заданы в `/etc/auditmanager/backend.phaseb.env` и не меняются.

## Откат

Без флагов движок ведёт себя как прежний релиз. Порядок:

1. Вернуть прежний файл окружения из копии, сделанной перед правкой
   (`projectchange-models.env.bak-<дата>`), и перезапустить службу:
   `sudo -n systemctl --system restart auditmanager-backend.service`.
2. Если нужен прежний код — `scripts/deploy_center_release.py --release <прежний ui-real-…> --service-scope system`
   (сначала `--dry-run`; перед переключением проверить, что нет идущих аудитов).
