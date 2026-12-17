(function () {
    const plans = [
        ['claude', 'Claude'], ['codex', 'Codex'],
        ['gemini', 'Antigravity'], ['claude_gpt', 'Antigravity · Claude/GPT'],
    ];
    const postHeaders = {'Content-Type': 'application/json', 'X-Requested-With': 'AuditManager'};
    async function requestJson(url, options = {}, timeoutMs = 20000) {
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), timeoutMs);
        try {
            const response = await fetch(url, {...options, signal: controller.signal, cache: 'no-store'});
            const body = await response.json().catch(() => null);
            if (!response.ok) {
                const detail = body && typeof body.detail === 'string' ? body.detail : 'Ошибка запроса';
                throw new Error(detail);
            }
            return body;
        } finally {
            clearTimeout(timeout);
        }
    }
    window.WeeklyLimits = {
        setup() {
            const values = Vue.ref({});
            const panel = Vue.ref(null);
            const failed = Vue.ref(false);
            const loading = Vue.ref(false);
            const now = Vue.ref(Date.now() / 1000);
            const agyEmail = Vue.ref(null);
            const agySignedIn = Vue.ref(false);
            const agySessionId = Vue.ref('');
            const agyAuthUrl = Vue.ref('');
            const agyCode = Vue.ref('');
            const agyBusy = Vue.ref(false);
            const agyError = Vue.ref('');
            const agyNotice = Vue.ref('');
            const agyCopied = Vue.ref(false);
            const agyLoaded = Vue.ref(false);
            let timer, copyTimer, last = 0;
            const time = seconds => new Date(seconds * 1000).toLocaleString('ru-RU', {
                month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
            });
            const rows = Vue.computed(() => plans.map(([id, label]) => {
                const data = values.value[id];
                const valid = data?.resets_at > now.value && Number.isFinite(data.remaining);
                const stale = valid && (failed.value || now.value - data.observed_at > 1800);
                return {id, label, stale, low: valid && data.remaining <= 10,
                    text: valid ? data.remaining.toLocaleString('ru-RU') + '%' : '—',
                    info: valid ? 'Замер ' + time(data.observed_at) + ' · сброс ' + time(data.resets_at) : 'Нет данных'};
            }));
            async function loadAgyAuth() {
                try {
                    const data = await requestJson('/api/usage/antigravity/auth', {}, 15000);
                    agySignedIn.value = Boolean(data.signed_in);
                    agyEmail.value = data.email || null;
                    agyLoaded.value = true;
                    if (data.pending && data.auth_url) {
                        agySessionId.value = data.session_id || '';
                        agyAuthUrl.value = data.auth_url;
                    } else if (!agyBusy.value) {
                        agySessionId.value = '';
                        agyAuthUrl.value = '';
                    }
                } catch (_) {
                    // Keep prior UI state when status endpoint is temporarily unreachable.
                }
            }
            async function update(force = false) {
                now.value = Date.now() / 1000;
                if (loading.value) return;
                if (!force && (document.hidden || now.value - last < 55)) return;
                loading.value = true;
                last = now.value;
                try {
                    const url = force ? '/api/usage/weekly-limits?refresh=1' : '/api/usage/weekly-limits';
                    values.value = await requestJson(url, {}, 20000);
                    now.value = Date.now() / 1000;
                    failed.value = false;
                    if (force && panel.value?.open) await loadAgyAuth();
                } catch (_) {
                    failed.value = true;
                } finally {
                    loading.value = false;
                }
            }
            const poll = () => update(false);
            const refresh = () => update(true);
            function onToggle() {
                if (panel.value?.open) loadAgyAuth();
            }
            async function startAgySwitch() {
                if (agyBusy.value) return;
                agyError.value = '';
                agyNotice.value = '';
                agyCode.value = '';
                agyCopied.value = false;
                agyBusy.value = true;
                try {
                    const data = await requestJson('/api/usage/antigravity/auth/start', {
                        method: 'POST',
                        headers: postHeaders,
                        body: '{}',
                    }, 20000);
                    agySessionId.value = data.session_id || '';
                    agyAuthUrl.value = data.auth_url || '';
                } catch (err) {
                    agyError.value = err?.message || 'Не удалось получить ссылку авторизации.';
                } finally {
                    agyBusy.value = false;
                }
            }
            async function copyAgyUrl() {
                if (!agyAuthUrl.value || !navigator?.clipboard?.writeText) return;
                try {
                    await navigator.clipboard.writeText(agyAuthUrl.value);
                    agyCopied.value = true;
                    clearTimeout(copyTimer);
                    copyTimer = setTimeout(() => { agyCopied.value = false; }, 2000);
                } catch (_) {
                    agyCopied.value = false;
                }
            }
            async function completeAgySwitch() {
                const code = (agyCode.value || '').trim();
                if (agyBusy.value || !code) return;
                agyError.value = '';
                agyNotice.value = '';
                agyBusy.value = true;
                try {
                    const data = await requestJson('/api/usage/antigravity/auth/complete', {
                        method: 'POST',
                        headers: postHeaders,
                        body: JSON.stringify({session_id: agySessionId.value, code}),
                    }, 30000);
                    agySignedIn.value = true;
                    agyEmail.value = data.email || agyEmail.value;
                    agyLoaded.value = true;
                    if (data.limits) values.value = data.limits;
                    now.value = Date.now() / 1000;
                    failed.value = false;
                    agySessionId.value = '';
                    agyAuthUrl.value = '';
                    agyCode.value = '';
                    agyCopied.value = false;
                    agyNotice.value = data.email ? 'Аккаунт переключён: ' + data.email : 'Аккаунт переключён';
                } catch (err) {
                    agyError.value = err?.message || 'Не удалось завершить вход.';
                } finally {
                    agyBusy.value = false;
                }
            }
            async function cancelAgySwitch() {
                if (agyBusy.value) return;
                agyBusy.value = true;
                try {
                    await requestJson('/api/usage/antigravity/auth/cancel', {
                        method: 'POST',
                        headers: postHeaders,
                        body: '{}',
                    }, 10000);
                } catch (_) {
                    // Best-effort cancellation on the server.
                } finally {
                    agySessionId.value = '';
                    agyAuthUrl.value = '';
                    agyCode.value = '';
                    agyError.value = '';
                    agyCopied.value = false;
                    agyBusy.value = false;
                }
            }
            function outside(event) {
                if (panel.value && !panel.value.contains(event.target)) panel.value.open = false;
            }
            Vue.onMounted(() => {
                poll();
                timer = setInterval(poll, 60000);
                document.addEventListener('visibilitychange', poll);
                document.addEventListener('pointerdown', outside);
            });
            Vue.onUnmounted(() => {
                clearInterval(timer);
                clearTimeout(copyTimer);
                document.removeEventListener('visibilitychange', poll);
                document.removeEventListener('pointerdown', outside);
            });
            return {
                rows, panel, failed, loading, refresh, onToggle,
                agyEmail, agySignedIn, agySessionId, agyAuthUrl, agyCode,
                agyBusy, agyError, agyNotice, agyCopied, agyLoaded,
                loadAgyAuth, startAgySwitch, copyAgyUrl, completeAgySwitch, cancelAgySwitch,
            };
        },
        template: `
        <details class="weekly-limits" ref="panel" @toggle="onToggle" @keydown.esc="panel.open = false">
          <summary>
            <span>Остаток на неделю</span>
            <span v-for="row of rows.slice(0, 3)" :key="row.id" :title="row.info">
              {{ row.label }} <b :class="{'weekly-low':row.low}">{{ row.text }}<sup v-if="row.stale">*</sup></b>
            </span>
          </summary>
          <div class="weekly-details">
            <header class="weekly-details-head">
              <strong>Остаток недельного лимита</strong>
              <button type="button" class="weekly-refresh-btn" :disabled="loading" @click="refresh">
                {{ loading ? 'Обновляю…' : 'Обновить' }}
              </button>
            </header>
            <div v-for="row of rows" :key="row.id">
              {{ row.label }} <b :class="{'weekly-low':row.low}">{{ row.text }}</b>
              <small>{{ row.info }}</small>
            </div>
            <section class="weekly-agy-auth">
              <header class="weekly-agy-row">
                <span class="weekly-agy-email" :title="agyEmail || ''">
                  Аккаунт Antigravity: <strong>{{ agyLoaded ? (agySignedIn ? agyEmail : 'не выполнен вход') : '…' }}</strong>
                </span>
                <button v-if="!agyAuthUrl" type="button" class="weekly-refresh-btn" :disabled="agyBusy" @click="startAgySwitch">
                  {{ agyBusy ? 'Готовлю…' : 'Сменить' }}
                </button>
              </header>
              <div v-if="agyAuthUrl" class="weekly-agy-steps">
                <small>1. Откройте ссылку в нужном аккаунте Google:</small>
                <div class="weekly-agy-actions">
                  <a class="weekly-agy-link" :href="agyAuthUrl" target="_blank" rel="noopener noreferrer">Открыть вход Google ↗</a>
                  <button type="button" class="weekly-refresh-btn" :disabled="agyBusy" @click="copyAgyUrl">
                    {{ agyCopied ? 'Скопировано' : 'Копировать' }}
                  </button>
                </div>
                <small>2. Вставьте код авторизации (или URL):</small>
                <input type="text" class="weekly-agy-input" v-model.trim="agyCode"
                       placeholder="Код или callback URL" :disabled="agyBusy" @keydown.enter.prevent="completeAgySwitch">
                <footer class="weekly-agy-actions">
                  <button type="button" class="weekly-refresh-btn" :disabled="agyBusy || !agyCode" @click="completeAgySwitch">
                    {{ agyBusy ? 'Проверяю…' : 'Подтвердить' }}
                  </button>
                  <button type="button" class="weekly-refresh-btn" :disabled="agyBusy" @click="cancelAgySwitch">
                    Отмена
                  </button>
                </footer>
              </div>
              <small v-if="agyError" class="weekly-agy-error">{{ agyError }}</small>
              <small v-else-if="agyNotice" class="weekly-agy-notice">{{ agyNotice }}</small>
            </section>
            <small v-if="failed">Обновить показания не удалось.</small>
            <small v-else-if="rows.some(row => row.stale)">* Последний замер более 30 минут назад.</small>
          </div>
        </details>`,
    };
})();
