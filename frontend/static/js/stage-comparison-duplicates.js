(function (root, factory) {
    const api = factory();
    if (typeof module === 'object' && module.exports) module.exports = api;
    root.StageComparisonDuplicates = api;
}(typeof globalThis !== 'undefined' ? globalThis : this, function () {
    'use strict';
    // Одинаковые листы в сборке группы (22.11.2026). Перед склейкой сервер
    // находит копии листов, инженер пролистывает пары в окне, отмечает
    // «Вернуть» те, что не устраивают, остальные копии удаляются из сборки.
    // Здесь — чистые функции окна; состояние и запросы живут в app.js.

    function plural(count, one, few, many) {
        const n = Math.abs(Number(count) || 0) % 100;
        const last = n % 10;
        if (n > 10 && n < 20) return many;
        if (last === 1) return one;
        if (last >= 2 && last <= 4) return few;
        return many;
    }

    function pairsText(count) {
        const n = Number(count) || 0;
        return n + ' ' + plural(n, 'пара', 'пары', 'пар');
    }

    function pagesText(count) {
        const n = Number(count) || 0;
        return n + ' ' + plural(n, 'лист', 'листа', 'листов');
    }

    // Подпись листа пары: «ЭМ-02 · Sheet 4 — Узлы · стр. 55». Подпись «Page N»
    // распознавание ставит листам без штампа — она повторяет номер страницы.
    function sideLabel(ref) {
        if (!ref) return '';
        const sheet = String(ref.sheet || '').trim();
        return [
            ref.document_code,
            sheet && !/^page\s+\d+$/i.test(sheet) ? sheet : '',
            'стр. ' + ref.source_page,
        ].filter(Boolean).join(' · ');
    }

    function reviewSides(group) {
        return ['left', 'right'].filter(side => {
            const view = group?.[side];
            return view?.status === 'REVIEW' && !view.stale;
        });
    }

    function sheetCount(row, side) {
        const view = row.group?.[side];
        const valid = n => Number.isInteger(n) && n > 0;
        const count = row[side]?.page_count;
        if (!view?.assembled) return valid(count) ? count : '—';
        // Ready assemblies already exclude removed pages. Never subtract copies twice.
        if (view.status === 'READY' && !view.stale) {
            return valid(view.page_count) ? view.page_count : valid(count) ? count : '—';
        }
        const members = side === 'left' ? row.leftMembers : row.members;
        const pages = (members || []).map(member => member.document?.page_count);
        if (!pages.length || !pages.every(valid)) return '—';
        return pages.reduce((sum, n) => sum + n, 0) + ' до сборки';
    }

    // Пары, которые инженер уже вернул раньше (решение запомнено) — отмечены сразу.
    function initialKeep(pairs) {
        return (pairs || []).filter(pair => pair.decision === 'keep').map(pair => pair.pair_id);
    }

    function counts(pairs, keepIds) {
        const keep = new Set(keepIds || []);
        const total = (pairs || []).length;
        const kept = (pairs || []).filter(pair => keep.has(pair.pair_id)).length;
        return {total, keep: kept, remove: total - kept};
    }

    function clampIndex(index, total) {
        if (!total) return 0;
        return Math.max(0, Math.min(total - 1, Number(index) || 0));
    }

    // Зона, которая при сравнении не учитывалась (доли страницы) → CSS поверх картинки.
    function zoneStyle(zone) {
        const [x0, y0, x1, y1] = (zone || []).map(Number);
        const pct = value => (Math.max(0, Math.min(1, value)) * 100).toFixed(3) + '%';
        return {left: pct(x0), top: pct(y0), width: pct(x1 - x0), height: pct(y1 - y0)};
    }

    // Картинка листа: base — адрес «…/document-groups/<id>/duplicates».
    function pageUrl(base, side, ref, width) {
        const params = new URLSearchParams({
            side: side || 'right',
            source_index: String(ref.source_index),
            page: String(ref.source_page),
            width: String(width || 1400),
        });
        return base + '/page?' + params.toString();
    }

    // Клавиши окна: ← → (или ↑ ↓) — пары, пробел — «Вернуть», Esc — закрыть.
    function keyAction(key) {
        if (key === 'ArrowRight' || key === 'ArrowDown' || key === 'PageDown') return 'next';
        if (key === 'ArrowLeft' || key === 'ArrowUp' || key === 'PageUp') return 'prev';
        if (key === ' ' || key === 'Spacebar') return 'toggle';
        if (key === 'Escape') return 'close';
        return null;
    }

    return {pairsText, pagesText, sideLabel, reviewSides, sheetCount, initialKeep, counts, clampIndex, zoneStyle, pageUrl, keyAction};
}));
