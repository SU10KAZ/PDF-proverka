import {createRequire} from 'node:module';
import {readFileSync} from 'node:fs';
import {describe, expect, it} from 'vitest';

const require = createRequire(import.meta.url);
const review = require('../static/js/stage-comparison-review.js');
const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');
const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');

function matchState({confidence = 'high', links = [], unmatched = false} = {}) {
  return {
    suggestions: {
      left_sheet_index: [{pdf_page: 1}, {pdf_page: 2}],
      right_sheet_index: [{pdf_page: 11}, {pdf_page: 12}],
      suggestions: [
        {
          left_page: 1,
          primary_right_page: 11,
          primary_right_pages: [11],
          confidence,
          reason: ['same_sheet_number'],
        },
        {
          left_page: 2,
          primary_right_page: unmatched ? null : 12,
          primary_right_pages: unmatched ? [] : [12],
          confidence: unmatched ? 'unmatched' : confidence,
          reason: [],
        },
      ],
    },
    links: {links, unlinked_left_pages: []},
  };
}

describe('единая кнопка запуска сравнения', () => {
  it('открывает выбор режимов, включая V2 — гибридный', () => {
    expect(html).toContain('@click="scOpenComparisonLaunchDialog(row)">{{ scPairLaunchLabel(row) }}</button>');
    expect(html).not.toContain('Сопоставить листы');
    expect(html).toContain('v-for="mode in scComparisonLaunchModes"');
    const launchModes = app.slice(app.indexOf('const scComparisonLaunchModes = ['),
        app.indexOf('];', app.indexOf('const scComparisonLaunchModes = [')));
    expect(launchModes).not.toContain("'FAST'");  // «Быстро» в V3 = «Стандартно», кнопки нет
    expect(app).toContain("{code: 'STANDARD', label: 'Стандартно'}");
    expect(launchModes).not.toContain("'SUBJECTS'");  // «По инженерным предметам» снят 10.12.2026
    expect(html).not.toContain('<legend>Метод сравнения</legend>');
    expect(html).toContain('<span v-if="mode.note">{{ mode.note }}</span>');
    expect(app).toContain("{code: 'HYBRID', label: 'V2 — гибридный'");
    expect(app).toContain("const SC_LAUNCH_COMPARISON_MODES = {HYBRID: 'hybrid'}");
    expect(app).toContain("const scComparisonModesAvailable = ref(['standard']);");
    expect(app).toContain("return {aiMode: comparisonMode === 'standard' ? code : 'STANDARD', comparisonMode}");
    expect(app).toContain('const aiMode = scLaunchModeParams(code).aiMode');
    // Гибрид виден, только если установка его разрешает (comparison_modes из /production/ai-modes).
    expect(html).toContain('v-show="scComparisonLaunchModeVisible(mode.code)"');
    expect(app).toContain('scComparisonModesAvailable.value = comparisonModes;');
    // …и только для очередей моделей из comparison_modes.items[].lanes (гибрид — только Claude).
    expect(app).toContain('const lanes = scComparisonModeLanes.value[comparisonMode];');
    expect(app).toContain('return Boolean(model && lanes.includes(model.lane));');
    expect(html).not.toContain('Production-расхождения П ↔ РД');
    expect(html).not.toContain('Сравнение редакций: слева → справа');
    expect(html).not.toContain('Атомарные изменения: одна строка');
  });

  it('учитывает разрешённые алгоритмы конкретного профиля внутри очереди Codex', () => {
    const source = app.slice(app.indexOf('function scLaunchModeParams('),
        app.indexOf('const scComparisonLaunchDialogOpen'));
    const selected = {value: 'mixed63'};
    const options = {value: [{code: 'mixed63', lane: 'codex', comparison_modes: ['standard']},
      {code: 'sol62', lane: 'codex'}]};
    const visible = new Function('SC_LAUNCH_COMPARISON_MODES', 'scComparisonModesAvailable',
        'scComparisonModeLanes', 'scV3ModelOptions', 'scV3Model', source + 'return scComparisonLaunchModeVisible;')(
        {HYBRID: 'hybrid'}, {value: ['standard', 'hybrid']}, {value: {hybrid: ['codex']}}, options, selected);
    expect(visible('STANDARD')).toBe(true);
    expect(visible('HYBRID')).toBe(false);
    selected.value = 'sol62';
    expect(visible('HYBRID')).toBe(true);
  });

  it('передаёт выбранный ai_mode и запускает production pipeline', () => {
    const start = app.slice(
      app.indexOf('async function scStartComparisonLaunch(aiMode)'),
      app.indexOf('async function scProcessCurrentSelection()'),
    );
    const resume = app.slice(
      app.indexOf('async function scResumeComparisonLaunch(options)'),
      app.indexOf('async function scConfirmComparisonSheetMap()'),
    );
    expect(start).toContain('scProductionAiMode.value = selectedAiMode');
    expect(start).toContain('const {aiMode: selectedAiMode, comparisonMode: selectedComparisonMode} = scLaunchModeParams(mode)');
    expect(start).toContain('comparisonMode: selectedComparisonMode');
    expect(start).toContain('await scResumeComparisonLaunch');
    expect(resume).toContain('await scRunProductionComparison');
  });

  it('при однозначном auto-match сохраняет карту и продолжает автоматически', () => {
    const plan = review.comparisonLaunchPlan(matchState());
    expect(plan.action).toBe('AUTO_ACCEPT');
    expect(plan.links).toHaveLength(2);
    expect(plan.links.every(link => link.source === 'auto')).toBe(true);
    expect(app).toContain("if (plan.action === 'AUTO_ACCEPT')");
    expect(app).toContain('await scResumeComparisonLaunch({force: true, matchState: saved})');
  });

  it('при неоднозначном сопоставлении останавливается для выбора пользователя', () => {
    expect(review.comparisonLaunchPlan(matchState({confidence: 'medium'})).action)
      .toBe('REVIEW_REQUIRED');
    expect(review.comparisonLaunchPlan(matchState({unmatched: true})).action)
      .toBe('REVIEW_REQUIRED');
    expect(html).toContain('Нужно уточнить соответствие листов');
  });

  it('после ручного выбора продолжает тот же pipeline', () => {
    const state = matchState({confidence: 'medium', links: [
      {left_pages: [1], right_pages: [11], source: 'manual'},
      {left_pages: [2], right_pages: [12], source: 'manual'},
    ]});
    expect(review.comparisonLaunchDecisionsComplete(state)).toBe(true);
    expect(app).toContain('SC_PRODUCTION_REVIEW.comparisonLaunchDecisionsComplete(data)');
    expect(html).toContain('@click="scConfirmComparisonSheetMap()"');
  });

  it('переиспользует сохранённое сопоставление без повторного вопроса', () => {
    const state = matchState({links: [
      {left_pages: [1], right_pages: [11], source: 'manual'},
    ]});
    expect(review.comparisonLaunchPlan(state).action).toBe('USE_SAVED');
    expect(app).toContain("if (plan.action !== 'USE_SAVED')");
    expect(app).toContain("if (plan.action === 'USE_SAVED')");
  });
});
