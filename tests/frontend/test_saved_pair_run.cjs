const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname, '../../frontend/static/js/app.js'), 'utf8');
function extract(from, to) { const start = source.indexOf(from); return source.slice(start, source.indexOf(to, start)); }
test('opening saved work installs its original session and never creates a fresh pair', async () => {
    const calls = [];
    const pair = {id: 'original'};
    const h = vm.createContext({scPairRowBusy: () => false, scSelectedObject: {value: {id: 'object'}},
        scPairs: {value: [pair]}, scSessionError: {value: ''},
        pcEnsureResultSession: async (...args) => calls.push(['session', ...args]),
        scOpenPair: async value => { calls.push(['open', value.id]); return {pair: value}; },
        scBeginPairOpen: () => { throw Error('must not create a new pair'); }});
    vm.runInContext(extract('        async function scOpenPairRow(row)', '        async function scOpenPairRowResult('), h);
    const opened = await h.scOpenPairRow({left: {}, right: {}, comparisonRun: {session_id: 'previous', pair_id: 'original'}});
    assert.equal(opened.pair.id, 'original');
    assert.deepEqual(calls, [['session', 'previous', 'object'], ['open', 'original']]);
});
test('catalog reports analysis state independently of sheet matching and board actions', () => {
    const h = vm.createContext({scGroupStatus: () => null, scQueuePauseLabel: () => '',
        SC_BATCH: require('../../frontend/static/js/stage-comparison-batch.js'), scBatch: {value: null},
        scBatchRowBusy: () => true});
    vm.runInContext(extract('        function scPairRowStatus(row)', '        function scPairRowBusy('), h);
    vm.runInContext(extract('        function scCatalogPairStatus(', '        function scStartCatalogPair('), h);
    const row = {comparisonRun: {state: {status: 'RUNNING', saved_mapping_portions: 110,
        current_stage: 'MINING', processed: 7, total: 155}}};
    assert.equal(h.scPairRowStatus(row).label, 'Поиск изменений 7/155');
    assert.equal(h.scCatalogPairStatus(row), 'Анализ выполняется');
    h.scQueuePauseLabel = () => 'Анализ на паузе';
    assert.equal(h.scCatalogPairStatus(row), 'Анализ на паузе');
    h.scQueuePauseLabel = () => '';
    row.comparisonRun.state.status = 'REVIEW';
    assert.equal(h.scCatalogPairStatus(row), 'Анализ завершён');
    const pair = {left: {pdf_path: 'a'}, right: {pdf_path: 'b'}, pair: {sheet_matching_ready: true}};
    assert.equal(h.scCatalogPairStatus(pair), 'Не запускалось');
    assert.equal(h.scCatalogPairStatus(pair, null, true), 'Анализ завершён');
    assert.equal(h.scCatalogPairStatus(pair, {status: 'REVIEW'}), 'Анализ завершён');
    assert.equal(h.scCatalogPairStatus(pair, {status: 'FAILED', reason_code: 'TIMEOUT'}), 'Ошибка анализа');
    assert.equal(h.scCatalogPairStatus(pair, {status: 'FAILED', reason_code: 'v3_cancelled'}), 'Анализ остановлен');
    assert.equal(h.scCatalogPairStatus(pair, {status: 'REVIEW', consolidation: {status: 'RUNNING'}}), 'Сведение дублей');
    assert.equal(h.scCatalogPairStatus(pair, {status: 'REVIEW', consolidation: {status: 'FAILED'}}), 'Ошибка сведения дублей');
    h.scBatch.value = [{status: 'RUNNING', lane: 'codex', items: [{left_pdf: 'a', right_pdf: 'b', status: 'QUEUED'}]}];
    assert.match(h.scCatalogPairStatus(pair, {status: 'REVIEW'}), /В очереди Codex/);
});
test('empty block view omits saved portions', () => {
    const script = fs.readFileSync(path.join(__dirname, '../../frontend/static/js/stage-block-mapping.js'), 'utf8');
    const start = script.indexOf('                const progressMessage = computed(');
    const end = script.indexOf('                const viewport', start);
    const props = {runState: {status: 'RUNNING', provenance: {mapper_plan: {complete: true,
        accepted_portions: Array.from({length: 110}, (_, i) => i + 1)}}, message: 'Поиск изменений 7/155.'}};
    const h = vm.createContext({props, computed: fn => ({get value() { return fn(); }})});
    vm.runInContext(script.slice(start, end), h);
    const message = vm.runInContext('progressMessage.value', h);
    assert.doesNotMatch(message, /Сопоставление сохранено|порций/);
    assert.match(message, /Поиск изменений 7\/155/);
    props.runState = null;
    assert.equal(vm.runInContext('progressMessage.value', h), '');
});
