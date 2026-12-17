import {describe, expect, it, vi} from 'vitest';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('../static/js/weekly-limits.js', import.meta.url), 'utf8');

function mountWidget({fetchImpl} = {}) {
    const mounted = [];
    const unmounted = [];
    const listeners = {};
    const ref = value => ({value});
    const computed = getter => ({get value() { return getter(); }});
    const Vue = {
        ref,
        computed,
        onMounted: fn => mounted.push(fn),
        onUnmounted: fn => unmounted.push(fn),
    };
    const document = {
        hidden: false,
        addEventListener: (name, fn) => {
            (listeners[name] = listeners[name] || []).push(fn);
        },
        removeEventListener: (name, fn) => {
            listeners[name] = (listeners[name] || []).filter(item => item !== fn);
        },
    };
    const window = {};
    const fetch = vi.fn(fetchImpl || (async () => ({
        ok: true,
        json: async () => ({
            gemini: {remaining: 100, observed_at: Date.now() / 1000, resets_at: Date.now() / 1000 + 3600},
        }),
    })));
    const ctx = {
        Vue,
        window,
        document,
        fetch,
        AbortController,
        setInterval: vi.fn(() => 1),
        clearInterval: vi.fn(),
        setTimeout: vi.fn(() => 2),
        clearTimeout: vi.fn(),
        Date,
    };
    vm.runInNewContext(source, ctx);
    const setupResult = window.WeeklyLimits.setup();
    return {setupResult, template: window.WeeklyLimits.template, mounted, unmounted, listeners, fetch};
}

const flushMicrotasks = async () => {
    for (let i = 0; i < 6; i += 1) await Promise.resolve();
};

describe('WeeklyLimits widget', () => {
    it('loads cached limits on mount and ignores visibilitychange event arg + 55s throttle', async () => {
        const {mounted, listeners, fetch} = mountWidget();
        expect(mounted).toHaveLength(1);
        mounted[0]();
        await flushMicrotasks();
        expect(fetch).toHaveBeenCalledTimes(1);
        expect(fetch.mock.calls[0][0]).toBe('/api/usage/weekly-limits');

        // visibilitychange passes an Event object; poll wrapper must not treat it as force=true
        for (const fn of listeners.visibilitychange || []) {
            fn({type: 'visibilitychange'});
        }
        await flushMicrotasks();
        expect(fetch).toHaveBeenCalledTimes(1);
    });

    it('refresh() bypasses throttle, passes refresh=1, toggles loading, ignores concurrent clicks, and updates rows', async () => {
        let resolveRefresh;
        let call = 0;
        const future = Date.now() / 1000 + 7200;
        const fetchImpl = async () => {
            call += 1;
            if (call === 1) {
                return {
                    ok: true,
                    json: async () => ({gemini: {remaining: 1, observed_at: Date.now() / 1000, resets_at: future}}),
                };
            }
            return new Promise(resolve => {
                resolveRefresh = () => resolve({
                    ok: true,
                    json: async () => ({
                        gemini: {remaining: 100, observed_at: Date.now() / 1000, resets_at: future},
                        claude_gpt: {remaining: 50, observed_at: Date.now() / 1000, resets_at: future},
                    }),
                });
            });
        };
        const {setupResult, mounted, fetch, template} = mountWidget({fetchImpl});
        mounted[0]();
        await flushMicrotasks();
        expect(setupResult.rows.value.find(r => r.id === 'gemini').text).toBe('1%');

        const pending = setupResult.refresh();
        expect(setupResult.loading.value).toBe(true);
        // Concurrent refresh while loading must be ignored
        await setupResult.refresh();
        expect(fetch).toHaveBeenCalledTimes(2);
        expect(fetch.mock.calls[1][0]).toBe('/api/usage/weekly-limits?refresh=1');

        resolveRefresh();
        await pending;
        expect(setupResult.loading.value).toBe(false);
        expect(setupResult.rows.value.find(r => r.id === 'gemini').text).toBe('100%');
        expect(setupResult.rows.value.find(r => r.id === 'claude_gpt').text).toBe('50%');

        expect(template).toContain('@click="refresh"');
        expect(template).toContain(':disabled="loading"');
        expect(template).toContain('Обновить');
    });
});
