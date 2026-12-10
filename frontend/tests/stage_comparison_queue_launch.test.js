import {describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import B from '../static/js/stage-comparison-batch.js';

const app = readFileSync(new URL('../static/js/app.js', import.meta.url), 'utf8');
const html = readFileSync(new URL('../index.html', import.meta.url), 'utf8');

function slice(from, to) {
    const start = app.indexOf(from);
    const end = app.indexOf(to, start);
    expect(start).toBeGreaterThan(-1);
    expect(end).toBeGreaterThan(start);
    return app.slice(start, end);
}

function harness() {
    const ref = value => ({value});
    const c = {SC_BATCH: B, scBatchBusy: ref(false), scComparisonLaunchBusy: ref(false),
        scComparisonLaunchPending: ref(null), scProductionRunActive: ref(true),
        scComparisonLaunchBatch: ref(null), scComparisonLaunchDialogOpen: ref(false),
        scBatchSelectedRows: ref([]), scBatchBusyLanes: ref(new Set()),
        scPairRowBusy: () => false, scBatchRowBusy: () => false,
        scLoadProductionAiModes: vi.fn(async () => {}), scBlockStore: ref(null)};
    vm.createContext(c);
    vm.runInContext(slice('        function scV3ModelLaneBusy(', '        async function scStartBatchLaunch(')
        + slice('        // Со строкой — пара встаёт', '        function scCloseComparisonLaunchDialog('), c);
    return c;
}

const row = (l, r) => ({left: {pdf_path: '/o/' + l, filename: l}, right: {pdf_path: '/n/' + r, filename: r}});

describe('запуск пары из строки идёт через очередь подписки', () => {
    it('открывает выбор режима для очереди, даже пока идёт анализ открытой пары', async () => {
        const c = harness();
        c.scOpenComparisonLaunchDialog(row('A.pdf', 'B.pdf'));
        await Promise.resolve();
        expect(c.scComparisonLaunchDialogOpen.value).toBe(true);
        expect(c.scComparisonLaunchBatch.value).toEqual([
            {left_pdf: '/o/A.pdf', right_pdf: '/n/B.pdf', label: 'A.pdf → B.pdf'}]);
    });

    it('не ставит неполную пару и пару, которая уже стоит в очереди', async () => {
        const c = harness();
        c.scOpenComparisonLaunchDialog({left: {pdf_path: '/o/A.pdf'}, right: null});
        c.scBatchRowBusy = () => true;
        c.scOpenComparisonLaunchDialog(row('A.pdf', 'B.pdf'));
        await Promise.resolve();
        expect(c.scComparisonLaunchDialogOpen.value).toBe(false);
        expect(c.scComparisonLaunchBatch.value).toBeNull();
    });

    it('прямой запуск открытой пары по-прежнему ждёт конца её анализа', () => {
        const c = harness();
        c.scOpenComparisonLaunchDialog();
        expect(c.scComparisonLaunchDialogOpen.value).toBe(false);
        c.scProductionRunActive.value = false;
        c.scOpenComparisonLaunchDialog();
        expect(c.scComparisonLaunchDialogOpen.value).toBe(true);
        expect(c.scComparisonLaunchBatch.value).toBeNull();
    });

    it('занятая дорожка модели не блокирует выбор, а говорит, что пары встанут в конец', () => {
        const c = harness();
        c.scComparisonLaunchBatch.value = [{left_pdf: 'a', right_pdf: 'b'}];
        c.scBatchBusyLanes.value = new Set(['claude']);
        expect(c.scV3ModelLaneBusy({code: 'opus55', lane: 'claude'})).toBe(true);
        expect(c.scV3ModelLaneBusy({code: 'sol62', lane: 'codex'})).toBe(false);
        expect(html).toContain('идёт, встанет в конец');
        expect(html).toContain(':checked="scV3Model === option.code" :disabled="scComparisonLaunchBusy"');
        expect(html).toContain("scBatchRunning ? 'Добавить в очередь' : 'Запустить анализ выбранных'");
        expect(html).not.toContain('scBatchCanQueue');
    });
});
