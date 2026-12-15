window.ComparisonStorage = {
    setup() {
        const {ref} = Vue;
        const modal = ref(null), catalog = ref(null), project = ref(''), plan = ref(null);
        const error = ref(''), notice = ref(''), busy = ref(false), confirming = ref(false);
        const base = '/api/usage/comparison-storage';
        const size = bytes => bytes === 0 ? '0 Б' : new Intl.NumberFormat('ru-RU', {
            style: 'unit', unit: 'byte'
        }).format(bytes);
        const volume = bytes => {
            if (bytes < 1024) return size(bytes);
            const power = Math.min(3, Math.floor(Math.log2(bytes) / 10));
            return (bytes / 1024 ** power).toLocaleString('ru-RU', {maximumFractionDigits: 2})
                + [' Б', ' КиБ', ' МиБ', ' ГиБ'][power];
        };
        async function request(path, options) {
            const response = await fetch(base + path, {cache: 'no-store', ...options});
            if (!response.ok) throw new Error('HTTP ' + response.status);
            return response.json();
        }
        async function load(apply = false) {
            if (busy.value) return;
            busy.value = true;
            error.value = notice.value = '';
            confirming.value = false;
            const tokens = plan.value?.tokens;
            plan.value = null;
            const path = '/' + encodeURIComponent(project.value);
            try {
                if (apply) {
                    const done = await request(path + '/cleanup', {method: 'POST',
                        headers: {'Content-Type': 'application/json'}, body: JSON.stringify({tokens})});
                    notice.value = 'Удалено файлов — ' + done.files + '. Освобождено ' + volume(done.bytes)
                        + '. Пропущено после пересчёта — ' + done.changed + '. Ошибок — ' + done.errors + '.';
                }
                catalog.value = await request('');
                if (project.value) plan.value = await request(path);
            } catch (e) {
                error.value = (apply ? 'Проверьте результат повторным расчётом. ' : 'Не удалось получить данные. ') + e.message;
            } finally {
                busy.value = false;
            }
        }
        function open() {
            modal.value.showModal();
            if (!busy.value) load();
        }
        return {modal, catalog, project, plan, error, notice, busy, confirming, volume, load, open};
    },
    template: `
    <button class="nav-item storage-open" @click="open">
      <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4">
        <ellipse cx="8" cy="4" rx="6" ry="2.5"/><path d="M2 4v8c0 3 12 3 12 0V4M2 8c0 3 12 3 12 0"/>
      </svg>Хранилище</button>
    <teleport to="body"><dialog class="storage-panel" ref="modal" aria-labelledby="storage-title">
      <header><strong id="storage-title">Хранилище сравнений</strong>
        <button @click="modal.close()" aria-label="Закрыть">×</button></header>
      <p v-if="catalog">Свободно на сервере <b>{{ volume(catalog.free) }}</b> из {{ volume(catalog.total) }}</p>
      <select aria-label="Проект" v-model="project" @change="load()" :disabled="busy">
        <option value="">Выберите проект</option>
        <option v-for="p in catalog?.projects" :key="p.id" :value="p.id">{{ p.name }}</option>
      </select>
      <p v-if="busy" role="status">Обрабатываем файлы проекта…</p>
      <p v-if="notice" role="status">{{ notice }}</p>
      <p v-if="error" role="alert">{{ error }}</p>
      <template v-if="plan">
        <dl>
          <dt>Документы, резервные копии и сборки</dt><dd>{{ volume(plan.documents.bytes) }}</dd>
          <dt>Сессии сравнения ({{ plan.sessions }})</dt><dd>{{ volume(plan.runs.bytes) }}</dd>
          <dt>Экономия от общих файлов</dt><dd>{{ volume(plan.documents.shared + plan.runs.shared) }}</dd>
          <dt><b>Можно освободить</b></dt><dd><b>{{ volume(plan.bytes) }}</b></dd>
        </dl>
        <p>Фрагменты для ИИ — {{ plan.tiles }}. Устаревшие неудачные запуски — {{ plan.failed }}.</p>
        <p>Автоочистка выполняется после успешного сведения дублей. Исходники, результаты и изображения для просмотра сохраняются.</p>
        <p v-if="plan.busy || plan.errors">Занятых пар — {{ plan.busy }}. Ошибок проверки — {{ plan.errors }}. Эти пары пропущены.</p>
        <p v-if="confirming" role="alert">Удалить без возможности восстановления {{ plan.files }} файлов ({{ volume(plan.bytes) }})?</p>
      </template>
      <footer v-if="!busy">
        <button v-if="confirming" @click="confirming=false">Отмена</button>
        <button v-else @click="load()">Обновить</button>
        <button v-if="plan?.files" class="storage-action" @click="confirming ? load(true) : confirming=true">
          {{ confirming ? 'Подтвердить удаление' : 'Очистить' }}
        </button>
      </footer>
    </dialog></teleport>`
};
