import {describe, expect, it} from 'vitest';
import B from '../static/js/stage-comparison-batch.js';

const row = (l, r, extra = {}) => ({left: {pdf_path: '/o/' + l, filename: l}, right: {pdf_path: '/n/' + r, filename: r}, ...extra});

describe('очередь анализа выбранных пар', () => {
    it('берёт только полные пары, без повторов, и подписывает сборки', () => {
        const group = row('ИОС2.1.pdf', 'assembly.pdf', {group: {}, members: [1, 2, 3]});
        const rows = [row('A.pdf', 'B.pdf'), {left: {pdf_path: '/o/x'}}, row('A.pdf', 'B.pdf'), group];
        expect(B.payload(rows)).toEqual([
            {left_pdf: '/o/A.pdf', right_pdf: '/n/B.pdf', label: 'A.pdf → B.pdf'},
            {left_pdf: '/o/ИОС2.1.pdf', right_pdf: '/n/assembly.pdf', label: 'ИОС2.1.pdf → сборка из 3'},
        ]);
    });

    it('показывает место в очереди и статус строки', () => {
        const batch = {status: 'RUNNING', items: [
            {left_pdf: '/o/A.pdf', right_pdf: '/n/B.pdf', status: 'RUNNING', label: 'A → B'},
            {left_pdf: '/o/C.pdf', right_pdf: '/n/D.pdf', status: 'QUEUED'},
            {left_pdf: '/o/E.pdf', right_pdf: '/n/F.pdf', status: 'FAILED', message: 'boom'}]};
        expect(B.badge(B.itemFor(batch, row('C.pdf', 'D.pdf')))).toMatchObject({label: 'В очереди · №2', tone: 'muted'});
        expect(B.badge(B.itemFor(batch, row('E.pdf', 'F.pdf')))).toMatchObject({tone: 'error', title: 'boom'});
        expect(B.itemFor(batch, row('X.pdf', 'Y.pdf'))).toBeNull();
        const s = B.summary(batch);
        expect(s.running).toBe(true);
        expect(s.text).toContain('1 из 3 готово');
        expect(s.text).toContain('сейчас: A → B');
        expect(s.text).toContain('с ошибкой: 1');
    });

    it('итог завершённой очереди', () => {
        const s = B.summary({status: 'DONE', items: [{status: 'COMPLETED'}, {status: 'REVIEW'}]});
        expect(s.running).toBe(false);
        expect(s.text).toBe('Очередь анализа выполнена: 2 из 2');
        expect(B.summary(null)).toBeNull();
    });
});

it('показывает дату нового завершённого анализа, а не старой очереди', () => {
    expect(B.badge({status: 'REVIEW', completed_at: '2026-10-14T06:33:12Z',
        finished_at: '2026-10-13T12:00:00Z'}).label).toBe('Анализ выполнен · 14.10.2026');
    expect(B.badge({status: 'COMPLETED', finished_at: '2026-10-13T12:00:00Z'}).label)
        .toBe('Анализ выполнен · 13.10.2026');
    expect(B.badge({status: 'REVIEW'}).label).toBe('Анализ выполнен');
    expect(B.badge({status: 'REVIEW', finished_at: 'invalid'}).label).toBe('Анализ выполнен');
});


it('отличает сохранённую паузу от завершённого анализа', () => {
    expect(B.badge({status: 'PAUSED', message: 'capacity'})).toMatchObject({
        label: 'На паузе · прогресс сохранён', title: 'capacity'});
    const summary = B.summary({status: 'DONE', items: [{status: 'PAUSED'}]});
    expect(summary.done).toBe(1);
    expect(summary.failed).toBe(0);
});

it('две очереди: Codex и Claude идут параллельно, пара в очереди недоступна для новой', () => {
    const batches = [
        {lane: 'codex', status: 'RUNNING', created_at: '2026-11-19T08:00:00Z', items: [
            {left_pdf: '/o/A.pdf', right_pdf: '/n/B.pdf', status: 'RUNNING', label: 'A → B'},
            {left_pdf: '/o/C.pdf', right_pdf: '/n/D.pdf', status: 'QUEUED'}]},
        {lane: 'claude', status: 'DONE', created_at: '2026-11-19T07:00:00Z', items: [
            {left_pdf: '/o/E.pdf', right_pdf: '/n/F.pdf', status: 'COMPLETED'}]},
    ];
    expect(B.running(batches)).toBe(true);
    expect([...B.busyLanes(batches)]).toEqual(['codex']);
    expect([...B.busyKeys(batches)]).toEqual(['/o/A.pdf\n/n/B.pdf', '/o/C.pdf\n/n/D.pdf']);
    expect(B.badge(B.itemFor(batches, row('C.pdf', 'D.pdf'))).label).toBe('В очереди Codex · №2');
    expect(B.badge(B.itemFor(batches, row('A.pdf', 'B.pdf'))).label).toBe('Идёт анализ · Codex');
    expect(B.summaries(batches).map(s => s.text)).toEqual([
        'Очередь анализа Codex: 0 из 2 готово · сейчас: A → B',
        'Очередь анализа Claude выполнена: 1 из 1',
    ]);
    expect(B.running([])).toBe(false);
    expect(B.summaries(null)).toEqual([]);
});

it('очередь, ждущая отдельного анализа той же подписки, говорит об этом', () => {
    const batch = {lane: 'claude', status: 'RUNNING', waiting: 'ждёт: подписка Claude занята анализом, запущенным отдельно',
        items: [{left_pdf: '/o/A.pdf', right_pdf: '/n/B.pdf', status: 'QUEUED'}]};
    expect(B.summary(batch).text).toBe(
        'Очередь анализа Claude: 0 из 1 готово · ждёт: подписка Claude занята анализом, запущенным отдельно');
    const running = {...batch, items: [{status: 'RUNNING', label: 'A → B'}]};
    expect(B.summary(running).text).toBe('Очередь анализа Claude: 0 из 1 готово · сейчас: A → B');
});

it('показывает состав очереди по порядку и разрешает убрать только ожидающие пары', () => {
    const batch = {status: 'RUNNING', items: [
        {status: 'REVIEW', label: 'А'},
        {status: 'RUNNING', label: 'Б'},
        {status: 'QUEUED', left_pdf: '/old/В.pdf', right_pdf: '/new/Г.pdf'},
    ]};
    const {rows} = B.summary(batch);
    expect(rows.map(row => row.name)).toEqual(['А', 'Б', 'В.pdf → Г.pdf']);
    expect(rows.map(row => row.removable)).toEqual([false, false, true]);
    expect(rows[2].badge.label).toContain('№3');
    expect(B.summary({...batch, stop_requested: true}).rows[2].removable).toBe(false);
});

it('показывает ожидание ответов и паузу, сохраняя место проектов', () => {
    const batch = {status: 'RUNNING', pause_requested: true, in_flight: 2, items: [
        {left_pdf: '/o/A', right_pdf: '/n/B', status: 'RUNNING'}, {status: 'QUEUED'}]};
    expect(B.summary(batch).text).toContain('Ждём ответы · осталось 2');
    batch.in_flight = 0;
    expect(B.summary(batch)).toMatchObject({running: true, paused: true, done: 0, total: 2});
    expect(B.badge(B.itemFor(batch, row('A', 'B'))).label).toBe('Анализ на паузе');
    expect(B.summary(batch).rows[1].removable).toBe(true);
    batch.pause_requested = false;
    expect(B.summary(batch).text).not.toContain('на паузе');
});
