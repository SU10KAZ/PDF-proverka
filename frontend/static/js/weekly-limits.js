(function () {
    const plans = [
        ['claude', 'Claude'], ['codex', 'Codex'],
        ['gemini', 'Antigravity'], ['claude_gpt', 'Antigravity · Claude/GPT'],
    ];
    window.WeeklyLimits = {
        setup() {
            const values = Vue.ref({});
            const panel = Vue.ref(null);
            const failed = Vue.ref(false);
            const loading = Vue.ref(false);
            const now = Vue.ref(Date.now() / 1000);
            let timer, last = 0;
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
            async function update(force = false) {
                now.value = Date.now() / 1000;
                if (loading.value) return;
                if (!force && (document.hidden || now.value - last < 55)) return;
                loading.value = true;
                last = now.value;
                const controller = new AbortController();
                const timeout = setTimeout(() => controller.abort(), 20000);
                try {
                    const url = force ? '/api/usage/weekly-limits?refresh=1' : '/api/usage/weekly-limits';
                    const response = await fetch(url, {signal: controller.signal, cache: 'no-store'});
                    if (!response.ok) throw new Error();
                    values.value = await response.json();
                    now.value = Date.now() / 1000;
                    failed.value = false;
                } catch (_) {
                    failed.value = true;
                } finally {
                    clearTimeout(timeout);
                    loading.value = false;
                }
            }
            const poll = () => update(false);
            const refresh = () => update(true);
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
                document.removeEventListener('visibilitychange', poll);
                document.removeEventListener('pointerdown', outside);
            });
            return {rows, panel, failed, loading, refresh};
        },
        template: `
        <details class="weekly-limits" ref="panel" @keydown.esc="panel.open = false">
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
            <small v-if="failed">Обновить показания не удалось.</small>
            <small v-else-if="rows.some(row => row.stale)">* Последний замер более 30 минут назад.</small>
          </div>
        </details>`,
    };
})();
