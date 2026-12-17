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
    for (let i = 0; i < 16; i += 1) await Promise.resolve();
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

    it('supports Antigravity OAuth account switching in dropdown', async () => {
        const future = Date.now() / 1000 + 7200;
        const calls = [];
        const fetchImpl = async (url, options = {}) => {
            calls.push({url, options});
            if (url === '/api/usage/weekly-limits') {
                return {
                    ok: true,
                    json: async () => ({gemini: {remaining: 1, observed_at: Date.now() / 1000, resets_at: future}}),
                };
            }
            if (url === '/api/usage/antigravity/auth') {
                return {
                    ok: true,
                    json: async () => ({signed_in: true, email: 'old@gmail.com', pending: false}),
                };
            }
            if (url === '/api/usage/antigravity/auth/start') {
                return {
                    ok: true,
                    json: async () => ({session_id: 'sess-1', auth_url: 'https://accounts.google.com/o/oauth2/auth?x=1'}),
                };
            }
            if (url === '/api/usage/antigravity/auth/complete') {
                return {
                    ok: true,
                    json: async () => ({
                        status: 'ok',
                        signed_in: true,
                        email: 'z7488030@gmail.com',
                        limits: {gemini: {remaining: 100, observed_at: Date.now() / 1000, resets_at: future}},
                    }),
                };
            }
            if (url === '/api/usage/antigravity/auth/cancel') {
                return {ok: true, json: async () => ({status: 'cancelled'})};
            }
            throw new Error('Unexpected URL ' + url);
        };

        const {setupResult, mounted, template} = mountWidget({fetchImpl});
        mounted[0]();
        await flushMicrotasks();

        setupResult.panel.value = {open: true, contains: () => false};
        await setupResult.onToggle();
        await flushMicrotasks();
        expect(setupResult.agyLoaded.value).toBe(true);
        expect(setupResult.agyEmail.value).toBe('old@gmail.com');

        await setupResult.startAgySwitch();
        expect(setupResult.agyAuthUrl.value).toBe('https://accounts.google.com/o/oauth2/auth?x=1');
        expect(setupResult.agySessionId.value).toBe('sess-1');
        const startCall = calls.find(c => c.url === '/api/usage/antigravity/auth/start');
        expect(startCall.options.method).toBe('POST');
        expect(startCall.options.headers['X-Requested-With']).toBe('AuditManager');

        setupResult.agyCode.value = '4/0A-new-code';
        await setupResult.completeAgySwitch();
        const completeCall = calls.find(c => c.url === '/api/usage/antigravity/auth/complete');
        expect(completeCall.options.method).toBe('POST');
        expect(completeCall.options.headers['X-Requested-With']).toBe('AuditManager');
        expect(JSON.parse(completeCall.options.body)).toEqual({session_id: 'sess-1', code: '4/0A-new-code'});
        expect(setupResult.agyEmail.value).toBe('z7488030@gmail.com');
        expect(setupResult.agyAuthUrl.value).toBe('');
        expect(setupResult.rows.value.find(r => r.id === 'gemini').text).toBe('100%');

        await setupResult.startAgySwitch();
        await setupResult.cancelAgySwitch();
        const cancelCall = calls.find(c => c.url === '/api/usage/antigravity/auth/cancel');
        expect(cancelCall.options.method).toBe('POST');
        expect(setupResult.agyAuthUrl.value).toBe('');
        expect(setupResult.agySessionId.value).toBe('');

        expect(template).toContain('@toggle="onToggle"');
        expect(template).toContain('@click="startAgySwitch"');
        expect(template).toContain('@click="completeAgySwitch"');
        expect(template).toContain('@click="cancelAgySwitch"');
    });
});
