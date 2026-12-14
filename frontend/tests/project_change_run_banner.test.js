import {describe, expect, it} from 'vitest';
import {createRequire} from 'node:module';
import {readFileSync} from 'node:fs';
const require = createRequire(import.meta.url);
const V = require('../static/js/project-change-view.js');

// Live acceptance 2026-09-20: a V3 run publishes ProjectChanges only at the end, the legacy run panel is
// hidden in the ProjectChange shell — a running or FAILED V3 run looked exactly like "no changes found".
const T0 = Date.parse('2026-09-20T20:46:45Z');
const state = extra => ({engine: 'projectchange_v3', status: 'RUNNING', run_id: 'r1', started_at: '2026-09-20T20:46:45Z',
    message: 'V3: поиск изменений, регион 3 из 12 (Miner)', model_calls: 3, orphaned_run: false, ...extra});

describe('ProjectChange run banner (V3 run state above the change list)', () => {
    it('shows a saved capacity pause with manual continuation', () => {
        const paused = state({status: 'PAUSED', reason_code: 'v3_capacity_paused',
            message: 'Модель перегружена; прогресс сохранён', resume_available: true});
        expect(V.runBanner(paused, T0)).toMatchObject({cancellable: false, resumable: true,
            title: 'Анализ на паузе · прогресс сохранён', runId: 'r1'});
        const pipeline = V.comparisonPipeline({...paused, pipeline_current: 'MINING',
            pipeline_stages: {MINING: {status: 'PAUSED', processed: 17, total: 18, unit: 'region'}}});
        expect(pipeline.title).toBe('Анализ на паузе · прогресс сохранён');
        expect(pipeline.stages.find(s => s.id === 'MINING')).toMatchObject({label: 'На паузе'});
    });
    it('shows a running V3 analysis with stage, elapsed time, model calls and a stop control', () => {
        const b = V.runBanner(state(), T0 + 17 * 60000 + 5000);
        expect(b).toMatchObject({tone: 'running', cancellable: true, title: 'Идёт анализ изменений'});
        expect(b.text).toBe('V3: поиск изменений, регион 3 из 12 (Miner) · идёт 17 мин · обращений к модели: 3');
    });
    it('never invents elapsed time or calls it does not know', () => {
        expect(V.runBanner(state({started_at: null, model_calls: 0, message: ''}), T0).text).toBe('Анализ выполняется');
        expect(V.runBanner(state(), T0 - 5000).text).not.toContain('мин');
    });
    it('makes a failed run visible with its reason instead of an empty list', () => {
        const b = V.runBanner(state({status: 'FAILED', reason_code: 'source_preparation_failed',
            message: 'V3: подготовка источников не удалась: OLD markdown missing'}), T0);
        expect(b).toMatchObject({tone: 'failed', cancellable: false, title: 'Анализ не выполнен'});
        expect(b.text).toBe('V3: подготовка источников не удалась: OLD markdown missing (source_preparation_failed)');
        expect(V.runBanner(state({status: 'FAILED', message: '', reason_code: ''}), T0).text).toBe('Причина не указана.');
    });
    it('offers to finish a failed run from its saved Miner answers only when the server says so', () => {
        const failed = {status: 'FAILED', reason_code: 'dedupe_failed', message: 'V3 Dedupe failed'};
        expect(V.runBanner(state({...failed, resume_available: true}), T0))
            .toMatchObject({tone: 'failed', resumable: true, runId: 'r1'});
        expect(V.runBanner(state(failed), T0).resumable).toBe(false);
        const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');
        expect(html).toContain('@click="scResumeProductionRun(pcRunBanner.runId)">Досчитать из сохранённого</button>');
        const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');
        expect(app).toContain('runBody.resume_from_run_id = settings.resumeFromRunId;');
        expect(app).toContain('delete runBody.model_profile;');
    });
    it('offers to redo only the failed review batches of a completed run (3.26.0, object 256)', () => {
        const done = {status: 'REVIEW', reason_code: 'v3_completed', message: 'V3 comparison finished'};
        const b = V.runBanner(state({...done, resume_available: true,
            resume_options: {mode: 'gaps', gaps: {unmatched_batches_failed: 19, verification_batches_failed: 1}}}), T0);
        expect(b).toMatchObject({tone: 'warning', resumable: true, runId: 'r1', title: 'Анализ завершён с пробелами'});
        expect(b.text).toContain('пакетов разбора страниц без пары: 19, пакетов проверки параметров: 1');
        expect(V.runBanner(state(done), T0)?.resumable).toBeFalsy();
    });
    it('reports a run whose process is gone as interrupted, not as running', () => {
        const b = V.runBanner(state({orphaned_run: true}), T0);
        expect(b).toMatchObject({tone: 'failed', cancellable: false, title: 'Анализ прерван'});
    });
    it('warns when ProjectChanges are published but Human Mapping is not', () => {
        const b = V.runBanner(state({status: 'REVIEW', human_mapping_published: false,
            human_mapping_error: 'ScopeUnresolved: no owner'}), T0);
        expect(b).toMatchObject({tone: 'warning', cancellable: false, text: 'ScopeUnresolved: no owner'});
    });
    it('stays silent for a published run, for legacy runs and without a run', () => {
        expect(V.runBanner(state({status: 'COMPLETED', human_mapping_published: true}), T0)).toBeNull();
        expect(V.runBanner(state({status: 'REVIEW', human_mapping_published: true}), T0)).toBeNull();
        expect(V.runBanner({status: 'RUNNING'}, T0)).toBeNull();          // legacy engine: its own panel
        expect(V.runBanner({engine: 'legacy', status: 'FAILED'}, T0)).toBeNull();
        expect(V.runBanner(null, T0)).toBeNull();
    });
    it('separates page accounting from content analysis and parameter verification', () => {
        expect(V.qualityBanner({projectchange_count: 4, coverage: {pages_pending: 3, content_unmatched: 2},
            quality: {independently_verified: 0}})).toEqual({tone: 'warning', title: 'Анализ охватил не все содержание',
            text: 'не завершена обработка страниц: 3 · содержательных листов вне парных регионов: 2'});
        expect(V.qualityBanner({projectchange_count: 4, coverage: {pages_pending: 0, content_unmatched: 0},
            quality: {independently_verified: 0}}).title).toBe('Параметры требуют инженерной проверки');
        expect(V.qualityBanner({projectchange_count: 4, coverage: {pages_pending: 0, content_unmatched_pending: 0},
            quality: {source_verification_corrected: 2, source_verification_conflicts: 1,
                source_verification_unreadable: 0, source_verification_pending: 3}})).toBeNull(); // not shown
        expect(V.qualityBanner({projectchange_count: 4})).toBeNull(); // historical result
    });
    it('is wired into the ProjectChange tab with the stop control', () => {
        const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');
        const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');
        const banner = html.slice(html.lastIndexOf('<div', html.indexOf('id="pc-run-banner"')), html.indexOf('<project-change-list'));
        expect(banner).toContain("scTab === 'diffs' && pcRunBanner");
        expect(banner).toContain('@click="scCancelProductionRun()"');
        expect(html.indexOf('id="pc-run-banner"')).toBeLessThan(html.indexOf('<project-change-list'));
        expect(app).toContain('PC.runBanner(scProductionState.value, scProductionClock.value)');
        expect(app).toMatch(/pcOpenEvidence, pcRunBanner, pcQualityBanner,/);
        expect(html).toContain('id="pc-quality-banner"');
    });
    // Последний этап прогона «Сведение дублей»: идёт после завершения V3, его ход и сбой не прячутся.
    it('shows the run-final consolidation stage while it runs and offers a retry when it did not finish', () => {
        const done = extra => state({status: 'REVIEW', reason_code: 'v3_completed', consolidation: extra});
        const running = V.runBanner(done({status: 'RUNNING', live: true, message: 'Модель сводит дубли изменений',
            calls_total: 9, calls_done: 3, started_at: '2026-09-20T20:46:45Z'}), T0 + 4 * 60000);
        expect(running).toMatchObject({tone: 'running', cancellable: true, title: 'Последний этап: сведение дублей'});
        expect(running.text).toBe('Модель сводит дубли изменений · обращений выполнено: 3 из 9 · идёт 4 мин');
        const failed = V.runBanner(done({status: 'INTERRUPTED', reason_code: '', message: 'Сведение дублей прервано перезапуском портала.'}), T0);
        expect(failed).toMatchObject({tone: 'warning', consolidationRetry: true, title: 'Сведение дублей прервано'});
        expect(V.runBanner(done({status: 'SKIPPED', reason_code: 'call_plan_exceeded', message: 'Нужно 50 вызовов'}), T0).text)
            .toBe('Нужно 50 вызовов (call_plan_exceeded)');
        expect(V.runBanner(done({status: 'COMPLETED'}), T0)).toMatchObject({consolidationRetry: true, cancellable: false});
        expect(V.runBanner(done({status: 'COMPLETED', stats: {calls: {PROVIDER_FAILED: 48}}}), T0))
            .toMatchObject({consolidationRetry: true, tone: 'warning', title: 'Сведение дублей не удалось'});
        expect(V.runBanner(done(null), T0)).toBeNull();
        const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');
        expect(html).toContain('@click="pcRetryConsolidation()"');
        expect(html).toContain(':key="(scProductionState && scProductionState.consolidation && scProductionState.consolidation.consolidator_run_id) || \'\'"');
    });
});

it.each([[0, 'FAILED'], [2, 'PARTIAL']])('exposes historical consolidation failures despite verification gaps (%s accepted)', (accepted, status) => {
    const saved = {engine: 'projectchange_v3', status: 'REVIEW', run_id: 'r',
        resume_available: true, resume_options: {mode: 'gaps', gaps: {verification_batches_failed: 4}},
        consolidation: {status: 'COMPLETED', stats: {calls: {ACCEPTED: accepted, PROVIDER_FAILED: 3}}}};
    const original = JSON.stringify(saved);
    const banner = V.runBanner(saved, T0);
    expect(banner.consolidationRetry).toBe(true);
    expect(banner.text).toContain('Ошибок модели: 3');
    const result = V.comparisonPipeline(saved).stages.find(s => s.id === 'RESULT');
    expect(result.status).toBe(status);
    expect(result.message).not.toContain('сведение дублей завершено');
    expect(JSON.stringify(saved)).toBe(original);
});
