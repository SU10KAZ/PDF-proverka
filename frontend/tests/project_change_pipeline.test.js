import {describe, expect, it} from 'vitest';
import {createRequire} from 'node:module';
const require = createRequire(import.meta.url);
const {comparisonPipeline} = require('../static/js/project-change-view.js');

const running = extra => ({engine: 'projectchange_v3', run_id: 'run-1', status: 'RUNNING',
    current_stage: 'MINING', pipeline_current: 'MINING', pipeline_stages: {
        SOURCE_PREPARATION: {status: 'COMPLETED'}, MAPPING: {status: 'COMPLETED'},
        MINING: {status: 'RUNNING', processed: 2, total: 12, unit: 'region'},
    }, ...extra});
const stage = (state, id) => comparisonPipeline(state).stages.find(s => s.id === id);

describe('shared seven-stage comparison pipeline', () => {
    it('appears before the server accepts a launch and excludes legacy/empty state', () => {
        expect(comparisonPipeline(null)).toBeNull();
        expect(comparisonPipeline({engine: 'legacy', status: 'RUNNING'})).toBeNull();
        const pending = comparisonPipeline({pipeline_pending: true, status: 'RUNNING'});
        expect(pending.stages).toHaveLength(7);
        expect(pending.stages.map(s => s.status)).toEqual(['RUNNING', ...Array(6).fill('WAITING')]);
    });
    it('restores progress from a serialized server snapshot without inventing percentages', () => {
        const state = JSON.parse(JSON.stringify(running()));
        const panel = comparisonPipeline(state);
        expect(panel.stages[2]).toMatchObject({status: 'RUNNING', counter: '2 из 12 областей'});
        expect(panel.stages.slice(3).every(s => s.status === 'WAITING')).toBe(true);
        expect(panel).toEqual(comparisonPipeline(JSON.parse(JSON.stringify(state))));
        expect(stage(running({pipeline_stages: {MINING: {status: 'RUNNING'}}}), 'MINING').counter).toBe('');
    });
    it('shows subject catalog totals and labels the denominator as the current substage', () => {
        const result = stage(running({pipeline_current: 'MAPPING', current_stage: 'MAPPING',
            provenance: {comparison_mode: 'subjects'}, pipeline_stages: {MAPPING: {
                status: 'RUNNING', processed: 23, total: 148, unit: 'batch',
                message: 'Каталог: готово 23 из 148 пакетов. Страницы: 306 из 2082.',
            }}}), 'MAPPING');
        expect(result.counter).toBe('23 из 148 пакетов');
        expect(result.message).toContain('306 из 2082');
        expect(result.description).toContain('текущий подэтап');
    });
    it('switches the subject counter to completed groups during detailed matching', () => {
        const result = stage(running({pipeline_current: 'MAPPING', pipeline_stages: {MAPPING: {
            status: 'RUNNING', processed: 2, total: 10, unit: 'group',
            message: 'Группы предметов: готово 2 из 10. Подробное сопоставление: готово 1 из 3 пакетов.',
        }}}), 'MAPPING');
        expect(result.counter).toBe('2 из 10 групп');
        expect(result.message).toContain('1 из 3 пакетов');
    });
    it.each([
        [{status: 'FAILED', reason_code: 'miner_failed'}, 'FAILED'],
        [{status: 'FAILED', reason_code: 'v3_cancelled'}, 'CANCELLED'],
        [{orphaned_run: true}, 'INTERRUPTED'],
    ])('keeps finished work and marks only the interrupted stage: %j', (extra, expected) => {
        const result = comparisonPipeline(running(extra));
        expect(result.stages.map(s => s.status)).toEqual(['COMPLETED', 'COMPLETED', expected,
            'WAITING', 'WAITING', 'WAITING', 'WAITING']);
    });
    it('distinguishes skipped work, partial verification and reused answers', () => {
        const result = comparisonPipeline(running({status: 'REVIEW', pipeline_stages: {
            MAPPING: {status: 'REUSED'}, MINING: {status: 'REUSED'},
            UNMATCHED_REVIEW: {status: 'SKIPPED'}, SOURCE_VERIFICATION: {status: 'PARTIAL'},
            RESULT: {status: 'COMPLETED'},
        }}));
        expect(result.stages[1].label).toBe('Из сохранённого');
        expect(result.stages[3].label).toBe('Пропущено');
        expect(result.stages[5].label).toBe('Требует внимания');
        expect(result.title).toContain('требуется проверка');
    });
    it('separates unfinished verification from parameters needing engineering review', () => {
        const result = stage(running({status: 'REVIEW', pipeline_stages: {SOURCE_VERIFICATION: {
            status: 'PARTIAL', processed: 32, total: 69, unit: 'parameter',
            verification: {completed: 32, pending: 37, confirmed: 26, corrected: 1,
                conflicts: 0, unreadable: 5, failed: 0},
        }}}), 'SOURCE_VERIFICATION');
        expect(result).toMatchObject({label: 'Не проверено: 37', counter: '32 из 69 параметров',
            attention: 'Требуют разбора: 6', css: 'step-partial'});
        expect(result.detail).toContain('Подтверждено по источникам: 26.');
        expect(result.detail).toContain('Предложены поправки: 1.');
        expect(result.detail).toContain('Не удалось прочитать источник: 5.');
    });
    it('does not label finished checks with proposed corrections as unfinished or successful', () => {
        const result = stage(running({pipeline_stages: {SOURCE_VERIFICATION: {
            status: 'PARTIAL', verification: {pending: 0, confirmed: 7, corrected: 1, conflicts: 1, unreadable: 1},
        }}}), 'SOURCE_VERIFICATION');
        expect(result).toMatchObject({label: 'Проверено всё · требуют разбора: 3', attention: '', css: 'step-partial'});
        expect(result.detail).toContain('Противоречия с источником: 1.');
    });
    it('counts failed checks within the pending total, not as engineering disputes', () => {
        const result = stage(running({pipeline_stages: {SOURCE_VERIFICATION: {
            status: 'PARTIAL', verification: {pending: 8, failed: 8, corrected: 0, conflicts: 0, unreadable: 0},
        }}}), 'SOURCE_VERIFICATION');
        expect(result).toMatchObject({label: 'Не проверено: 8', attention: ''});
        expect(result.detail).toContain('из них с ошибкой проверки: 8');
    });
    it('uses old parameter counters without inventing review or confirmed totals', () => {
        const result = stage(running({pipeline_stages: {SOURCE_VERIFICATION: {
            status: 'PARTIAL', processed: 32, total: 69, unit: 'parameter',
        }}}), 'SOURCE_VERIFICATION');
        expect(result).toMatchObject({label: 'Не проверено: 37', attention: ''});
        expect(result.detail).not.toContain('Подтверждено');
        expect(result.detail).not.toContain('проверки инженером');
    });
    it.each(['RUNNING', 'FAILED', 'CANCELLED', 'INTERRUPTED', 'SKIPPED'])
    ('preserves the operational status %s instead of reporting completion', status => {
        const result = stage(running({pipeline_stages: {SOURCE_VERIFICATION: {
            status, verification: {pending: 0, corrected: 1, conflicts: 0, unreadable: 0},
        }}}), 'SOURCE_VERIFICATION');
        expect(result.status).toBe(status);
        expect(result.label).not.toContain('Проверено всё');
        expect(result.detail).toBe('');
    });
    it.each(['RUNNING', 'REVIEW', 'COMPLETED'])('shows live consolidation over saved result for %s', status => {
        const state = running({status, pipeline_current: 'RESULT', pipeline_stages: {RESULT: {status: 'COMPLETED'}},
            consolidation: {status: 'RUNNING', live: true, calls_done: 3, calls_total: 7}});
        expect(comparisonPipeline(state).active).toMatchObject({id: 'RESULT', title: 'Сведение дублей',
            status: 'RUNNING', counter: '3 из 7 обращений', meter: {step: '07/7', done: 3, total: 7}});
        state.consolidation.calls_total = null;
        expect(comparisonPipeline(state).active.meter).toBeNull();
        state.consolidation.live = false;
        expect(comparisonPipeline(state).active).toBeUndefined();
    });
    it('does not mark the result ready in the gap before consolidation starts', () => {
        const state = running({status: 'COMPLETED', consolidation_expected: true});
        expect(stage(state, 'RESULT').status).toBe('WAITING');
        expect(comparisonPipeline(state).title).toBe('Ожидает итогового сведения');
    });
    it.each(['RUNNING', 'FAILED', 'CANCELLED', 'INTERRUPTED', 'COMPLETED', 'SKIPPED'])
    ('includes the final consolidation status %s', status => {
        const state = running({status: 'REVIEW', consolidation_expected: true,
            consolidation: {status, live: status === 'RUNNING', calls_done: 3, calls_total: 9}});
        expect(stage(state, 'RESULT')).toMatchObject({status: status === 'SKIPPED' ? 'PARTIAL' : status,
            counter: '3 из 9 обращений'});
    });
    it('keeps publication failure visible and never fabricates history for an old result', () => {
        const historical = comparisonPipeline({engine: 'projectchange_v3', status: 'COMPLETED'});
        expect(historical.historical).toBe(true);
        expect(historical.stages.every(s => s.status === 'UNKNOWN')).toBe(true);
        expect(stage(running({status: 'REVIEW', human_mapping_published: false}), 'RESULT').status).toBe('PARTIAL');
    });
    it('shows reconstructed completion, preserves partial work and leaves missing evidence unknown', () => {
        const state = {engine: 'projectchange_v3', status: 'REVIEW', pipeline_history_source: 'saved_result',
            pipeline_stages: {MAPPING: {status: 'REUSED'}, MINING: {status: 'COMPLETED'},
                SOURCE_VERIFICATION: {status: 'PARTIAL', message: 'Осталось: 100.'}, RESULT: {status: 'COMPLETED'}}};
        const panel = comparisonPipeline(state);
        expect(panel.restored).toBe(true);
        expect(panel.historical).toBe(false);
        expect(panel.stages[0].status).toBe('UNKNOWN');
        expect(panel.stages[1].css).toBe('step-done');
        expect(panel.stages[5]).toMatchObject({status: 'PARTIAL', message: 'Осталось: 100.', duration: ''});
        expect(panel.stages[6].status).toBe('COMPLETED');
        expect(stage({...state, consolidation: {status: 'FAILED'}}, 'RESULT').status).toBe('FAILED');
    });
    it('shows per-stage LLM call counts from row.model_calls, consolidation and transport_calls fallback', () => {
        const panel = comparisonPipeline(running({
            pipeline_stages: {
                SOURCE_PREPARATION: {status: 'COMPLETED', model_calls: 0},
                MAPPING: {status: 'COMPLETED', model_calls: 6},
                MINING: {status: 'COMPLETED', model_calls: 19},
                UNMATCHED_REVIEW: {status: 'RUNNING'},
                DEDUPE: {status: 'WAITING'},
                SOURCE_VERIFICATION: {status: 'WAITING'},
                RESULT: {status: 'COMPLETED', model_calls: 0},
            },
            provenance: {
                transport_calls: [
                    {stage: 'UNMATCHED_REVIEW', call_id: 'u1'},
                    {stage: 'UNMATCHED_REVIEW', call_id: 'u2'},
                ],
            },
            consolidation: {status: 'COMPLETED', calls_done: 3, calls_total: 3},
        }));
        expect(panel.stages.find(s => s.id === 'SOURCE_PREPARATION')).toMatchObject({modelCalls: 0, callsLabel: 'Обращений к ИИ: 0'});
        expect(panel.stages.find(s => s.id === 'MAPPING')).toMatchObject({modelCalls: 6, callsLabel: 'Обращений к ИИ: 6'});
        expect(panel.stages.find(s => s.id === 'MINING')).toMatchObject({modelCalls: 19, callsLabel: 'Обращений к ИИ: 19'});
        expect(panel.stages.find(s => s.id === 'UNMATCHED_REVIEW')).toMatchObject({modelCalls: 2, callsLabel: 'Обращений к ИИ: 2'});
        expect(panel.stages.find(s => s.id === 'DEDUPE')).toMatchObject({modelCalls: null, callsLabel: ''});
        expect(panel.stages.find(s => s.id === 'RESULT')).toMatchObject({modelCalls: 3, callsLabel: 'Обращений к ИИ: 3'});
    });
});
