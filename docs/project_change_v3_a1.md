# ProjectChange V3 3.30.0 (ветка A1): слои за флагами, включение и откат

Ветка `experiment/projectchange-v3-a1`, основание — `4213ceb87` (боевой релиз
`ui-real-4213ceb8`, движок 3.29.1). Ветка не опубликована и на портал не
выкатывалась. Без флагов прогон совпадает с 3.29.1: это проверяет тест
`backend/tests/project_change_v3/test_a1_flags_e2e.py::test_all_flags_off_is_the_previous_engine`.

Все флаги читаются из окружения процесса, значение по умолчанию — выключено.

## Флаги

| Флаг | Что включает | Модуль |
|---|---|---|
| `PROJECT_COMPARISON_V3_APPLY_VERIFICATION=1` | Вердикт проверки по источникам применяется к карточке: исправленное значение заменяет исходное у того же предмета и стороны, зависимый текст пересобирается, оригинал, доказательства и история сохраняются. Карточка получает `verification_revision` с состоянием публикации `VERIFIED` / `VERIFIED_WITH_CORRECTIONS` / `PARTIALLY_VERIFIED` / `WITHDRAWN` / `REVIEW`. Артефакт прогона `project_change_v3_verified_revision`. | `verified_revision.py`, `engine.py` |
| `PROJECT_COMPARISON_V3_VERIFY_ALL=1` | На независимую проверку уходят все параметры и само утверждение карточки без чисел; буквальное совпадение с Markdown больше не освобождает от проверки. | `quality.py`, `verification.py` |
| `PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1` | Читаемый источник: оценка читаемости каждой страницы, текстовый слой PDF с координатами, фрагменты листа в достаточном масштабе с перекрытием. Источник получают Miner, проверка параметров и разбор страниц без пары. При нехватке бюджета уровень подачи понижается постранично и записывается в `provenance.legible_sources`. | `source_legibility.py`, `source_prep.py` |
| `PROJECT_COMPARISON_V3_SHEET_IDENTITY=1` | Сверка марки и названия листа из распознанного текста со штампом, текстовым слоем PDF и содержанием. Исходное чтение, исправление и основание сохраняются в `critical_fields`; противоречие внутри самого PDF не исправляется. | `sheet_identity.py` |
| `PROJECT_COMPARISON_V3_TOC_INTEGRITY=1` | Реестр листов по содержанию тома, собранный со всех страниц содержания. Передаётся в каждый вызов Mapper и в разбор страниц без пары; лист «в содержании есть, не приложен» — отдельный статус; при неполном чтении содержания вывод об отсутствии запрещён. Файл прогона `SHEET_REGISTER.json`. | `toc_register.py`, `mapper_portions.py` |
| `PROJECT_COMPARISON_V3_CLAIM_GUARDS=1` | Границы вывода: «появилось», хотя то же обозначение есть на другой стороне; вывод по тексту при непрочитанной графике другой стороны; «исключено из проекта» по отсутствию на одном листе. Блокирующая находка отправляет карточку инженеру, карточка не правится и не удаляется. | `claim_guards.py` |
| `PROJECT_COMPARISON_V3_PROMPT_SET=base\|r1\|a1` | Набор промптов (`prompts/<набор>/`), читается при старте процесса. `base` — промпты 3.29.1; `r1` — промпт Miner вариантов C/D исследования; `a1` — промпты Miner, Mapper, проверки и разбора страниц без пары с правилами читаемого источника, реестра и границ вывода. | `contracts.py` |

Сведение дублей (консолидатор) отдельного флага не имеет: оно работает по данным
и меняет поведение только для карточек, у которых есть `verification_revision`
(то есть при включённом `PROJECT_COMPARISON_V3_APPLY_VERIFICATION`). Карточки в
состоянии `WITHDRAWN` и `REVIEW` в план сведения не попадают и остаются в списке
для инженера; статусы параметров доходят до итоговых карточек, портала и Excel.

Настройки упаковки читаемого источника (нужны только для измеряемых опытов):
`PROJECT_COMPARISON_V3_LEGIBLE_TARGET_FONT_PX` (12), `…_MIN_FONT_PX` (9),
`…_ASSUMED_FONT_PT` (7), `…_TILE_MAX_PX` (1568), `…_OVERLAP_PX` (150),
`…_LAYER` (`bbox` | `center` | `text`), `…_SKIP_BLANK_TILES` (0), `…_START_LEVEL` (0).

## Включение на стенде

Полный набор A1 — файл окружения стенда (в исследовании
`experiments/projectchange_v3_stage3_20261126/results/e2e/env_A1.env`):

```bash
PROJECT_COMPARISON_V3_APPLY_VERIFICATION=1
PROJECT_COMPARISON_V3_VERIFY_ALL=1
PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1
PROJECT_COMPARISON_V3_SHEET_IDENTITY=1
PROJECT_COMPARISON_V3_TOC_INTEGRITY=1
PROJECT_COMPARISON_V3_CLAIM_GUARDS=1
PROJECT_COMPARISON_V3_PROMPT_SET=a1
```

Флаги независимы: каждый по отдельности не ломает прогон
(`test_each_flag_alone_does_not_break_the_run`). Набор промптов `a1` рассчитан
на включённые `LEGIBLE_SOURCES` и `TOC_INTEGRITY`: он ссылается на фрагменты
листа и на реестр листов.

## Откат

Ветка не слита и не выкачена, поэтому боевой портал откатывать не от чего.
Порядок на случай, когда код ветки уже работает в каком-либо процессе:

```bash
# 1. Вернуть поведение 3.29.1 без смены кода: убрать семь строк флагов A1 из файла
#    окружения процесса (у боевой службы — /home/coder/auditmanager/shared/projectchange-models.env)
#    и перезапустить процесс. Для боевой службы:
sudo -n systemctl --system restart auditmanager-backend.service

# 2. Вернуть прежний код портала (перед переключением проверить, что нет идущих аудитов):
python scripts/deploy_center_release.py --release ui-real-4213ceb8 --service-scope system --dry-run
python scripts/deploy_center_release.py --release ui-real-4213ceb8 --service-scope system

# 3. Убрать изменения из ветки, куда они были перенесены (новые коммиты, история не переписывается):
git revert --no-edit 38a41c1ca 5a6c0cf55 c41b9da30

# 4. Убрать саму ветку и её рабочую копию, если от A1 отказались:
git worktree remove ../PDF-proverka-worktrees/pcv3-a1
git branch -D experiment/projectchange-v3-a1
```

Результаты прогонов, выполненных с флагами, остаются читаемыми после отката:
новые поля (`verification_revision`, `critical_fields`, `sheet_register`,
`provenance.legible_sources`) прежний код не читает и не требует.

## Что не проверено

- Раздел «Отчёт ИТ» и карточки V3 в `presentation.py` состояние публикации
  карточки не показывают: статусы видны в итоговых карточках сведения, в их
  окне на портале и в Excel-отчёте сведения.
- Разрез стороны OLD на порции только обнаруживается (`provenance.toc_integrity`);
  защита от потери листов — реестр, передаваемый в каждый вызов.
- Страницы без текстового слоя получают фрагменты в расчёте на шрифт 7 pt:
  для сканов с более мелким текстом масштаб может оказаться недостаточным.
- Выкатка, поведение под нагрузкой нескольких одновременных пар и расход
  подписки на полном объекте не измерялись.
