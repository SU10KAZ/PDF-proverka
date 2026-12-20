import {describe, expect, it} from 'vitest';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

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
    const computed = fn => ({get value() { return fn(); }});
    const storage = {};
    const c = {
        ref,
        computed,
        localStorage: {
            getItem: k => (k in storage ? storage[k] : null),
            setItem: (k, v) => { storage[k] = String(v); },
        },
    };
    vm.createContext(c);
    const exports = vm.runInContext(
        slice('        const scV3ModelOptions = ref([]);', '        const scComparisonLaunchDialogOpen = ref(false);')
        + slice('        function scSelectV3Model(code)', '        async function scLoadProductionAiModes()')
        + '; ({scV3ModelOptions, scV3Model, scV3ModelChoices, scV3ThinkingOptions, scSelectV3Model, scComparisonLaunchModeVisible, scComparisonModesAvailable, scComparisonModeLanes})',
        c,
    );
    exports.scComparisonModesAvailable.value = ['standard', 'hybrid'];
    exports.scComparisonModeLanes.value = {hybrid: ['claude', 'gemini']};
    return exports;
}

const ALL_MODELS = [
    {code: 'sol62', label: 'Sol 6.2 (gpt-6.2-sol)', model: 'gpt-6.2-sol', lane: 'codex'},
    {code: 'opus55', label: 'Opus 5.5 (claude-opus-5-5)', model: 'claude-opus-5-5', lane: 'claude'},
    {
        code: 'agy_neon', label: 'Gemini 4 Neon XHigh (Antigravity)', model: 'gemini-4-neon-xhigh',
        lane: 'gemini', group: 'agy_neon', group_label: 'Gemini 4 Neon (Antigravity)', thinking_level: 'XHigh',
    },
    {
        code: 'agy_neon_m', label: 'Gemini 4 Neon Medium (Antigravity)', model: 'gemini-4-neon-medium',
        lane: 'gemini', group: 'agy_neon', group_label: 'Gemini 4 Neon (Antigravity)', thinking_level: 'Medium',
    },
];

it('Codex объединяет два режима и запоминает быстрый при переключении модели', () => {
    const c = harness();
    const codex = {lane: 'codex', group: 'codex', group_label: 'Codex', comparison_modes: ['standard']};
    c.scV3ModelOptions.value = [
        {...codex, code: 'mixed63', mode_label: 'Стандартный'},
        {...codex, code: 'mixed63_eco', mode_label: 'Быстрый'},
        ...ALL_MODELS.slice(1),
    ];
    c.scSelectV3Model('mixed63');
    expect(c.scV3ModelChoices.value.map(x => x.label)).toEqual(['Codex', ALL_MODELS[1].label, ALL_MODELS[2].group_label]);
    expect(c.scV3ThinkingOptions.value.map(x => x.mode_label)).toEqual(['Стандартный', 'Быстрый']);
    c.scSelectV3Model('mixed63_eco');
    expect(c.scComparisonLaunchModeVisible('HYBRID')).toBe(false);
    c.scSelectV3Model('opus55');
    expect(c.scV3ModelChoices.value[0].code).toBe('mixed63_eco');
    expect(html).toContain('Режим Codex');
});

describe('выбор уровня мышления XHigh / Medium для Gemini 4 Neon', () => {
    it('сворачивает варианты Neon в одну строку модели и показывает переключатель уровня только при выборе Neon', () => {
        const c = harness();
        c.scV3ModelOptions.value = ALL_MODELS;
        c.scV3Model.value = 'sol62';

        expect(c.scV3ModelChoices.value.map(item => item.label)).toEqual([
            'Sol 6.2 (gpt-6.2-sol)',
            'Opus 5.5 (claude-opus-5-5)',
            'Gemini 4 Neon (Antigravity)',
        ]);
        expect(c.scV3ThinkingOptions.value).toEqual([]);

        c.scSelectV3Model('opus55');
        expect(c.scV3ThinkingOptions.value).toEqual([]);

        c.scSelectV3Model('agy_neon');
        expect(c.scV3ThinkingOptions.value.map(item => item.thinking_level)).toEqual(['XHigh', 'Medium']);
        expect(c.scComparisonLaunchModeVisible('HYBRID')).toBe(true);

        c.scSelectV3Model('agy_neon_m');
        expect(c.scV3Model.value).toBe('agy_neon_m');
        const neonChoice = c.scV3ModelChoices.value.find(item => item.group === 'agy_neon');
        expect(neonChoice.code).toBe('agy_neon_m');
        expect(c.scComparisonLaunchModeVisible('HYBRID')).toBe(true);

        c.scSelectV3Model('opus55');
        expect(c.scV3ThinkingOptions.value).toEqual([]);
        const rememberedNeon = c.scV3ModelChoices.value.find(item => item.group === 'agy_neon');
        expect(rememberedNeon.code).toBe('agy_neon_m');
        c.scSelectV3Model(rememberedNeon.code);
        expect(c.scV3Model.value).toBe('agy_neon_m');
    });

    it('не показывает переключатель, если в списке только один профиль Neon', () => {
        const c = harness();
        c.scV3ModelOptions.value = ALL_MODELS.filter(item => item.code !== 'agy_neon_m');
        c.scSelectV3Model('agy_neon');
        expect(c.scV3ModelChoices.value.map(item => item.label)).toEqual([
            'Sol 6.2 (gpt-6.2-sol)',
            'Opus 5.5 (claude-opus-5-5)',
            'Gemini 4 Neon XHigh (Antigravity)',
        ]);
        expect(c.scV3ThinkingOptions.value).toHaveLength(1);
    });

    it('рендерит блок «Уровень мышления» в окне запуска сравнения', () => {
        expect(html).toContain('v-for="option in scV3ModelChoices" :key="option.group || option.code"');
        expect(html).toContain('v-if="scV3ThinkingOptions.length > 1"');
        expect(html).toContain('<legend v-else>Уровень мышления</legend>');
        expect(html).toContain('<span>{{ effort.mode_label || effort.thinking_level }}</span>');
    });
});
