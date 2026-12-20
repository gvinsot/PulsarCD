/* Pipeline run history (Stacks view > History).
 *
 * Self-contained: it wires its own listeners on [data-run-history] elements
 * instead of going through app.js's UI_HANDLERS, and only borrows apiGet()
 * (core/api.js) and escapeHtml() (core/utils.js) at call time. Log content is only ever inserted
 * as text, never as markup.
 *
 * Charts (build phases of a run, build duration per stack) are SVG built as
 * markup with presentation attributes and CSS classes only: the CSP forbids
 * inline style attributes. The pure renderers are exposed on
 * globalThis.RunHistoryCharts for the Node tests.
 */
(function () {
    'use strict';

    const PAGE_SIZE = 25;
    const LOG_TAIL = 2000;
    const state = { page: 1, total: 0, filters: {}, reposLoaded: false };

    const modal = () => document.getElementById('run-history-modal');
    const q = (sel) => modal().querySelector(sel);

    function show(el, visible) {
        el.classList.remove('start-hidden');
        el.style.display = visible ? '' : 'none';
    }

    function fmtTime(iso) {
        if (!iso) return '-';
        const d = new Date(iso);
        return isNaN(d) ? '-' : d.toLocaleString();
    }

    function fmtDuration(seconds) {
        if (seconds === null || seconds === undefined) return '-';
        const s = Math.round(seconds);
        if (s < 60) return `${s}s`;
        const m = Math.floor(s / 60);
        if (m < 60) return `${m}m ${s % 60}s`;
        return `${Math.floor(m / 60)}h ${m % 60}m`;
    }

    // ── Pure renderers (no DOM access) ──

    const esc = (value) => (typeof escapeHtml === 'function'
        ? escapeHtml(String(value))
        : String(value).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])));

    /* One row per build phase: name, a bar proportional to the longest phase,
     * the duration and its share of the phases' total. */
    function phasesHtml(phases) {
        const list = (Array.isArray(phases) ? phases : [])
            .filter(p => p && typeof p.name === 'string');
        if (!list.length) return '';
        const total = list.reduce((sum, p) => sum + (Number(p.duration_seconds) || 0), 0);
        const longest = Math.max(...list.map(p => Number(p.duration_seconds) || 0), 0.001);
        const rows = list.map(p => {
            const seconds = Number(p.duration_seconds) || 0;
            const width = Math.max(0.5, (seconds / longest) * 100).toFixed(2);
            const share = total > 0 ? Math.round((seconds / total) * 100) : 0;
            const cls = p.incomplete ? 'rh-bar rh-bar-incomplete' : 'rh-bar';
            const note = p.incomplete ? ' (unfinished)' : '';
            return `<div class="rh-phase-row">
                <span class="rh-phase-name" title="${esc(p.name)}">${esc(p.name)}</span>
                <svg class="rh-phase-bar" viewBox="0 0 100 10" preserveAspectRatio="none" role="img" aria-label="${esc(`${p.name}: ${fmtDuration(seconds)}${note}`)}"><rect class="${cls}" x="0" y="0" width="${width}" height="10" rx="2"/></svg>
                <span class="rh-phase-value">${esc(fmtDuration(seconds))} · ${share}%${esc(note)}</span>
            </div>`;
        }).join('');
        return `<h3>Phases <span class="text-muted">(${esc(fmtDuration(total))} measured)</span></h3>${rows}`;
    }

    function fmtDay(iso) {
        const d = new Date(iso);
        return isNaN(d) ? '' : d.toISOString().slice(0, 10);
    }

    /* Median (solid) and p90 (dashed) build duration of one stack over time.
     * x spans [fromMs, toMs] so the charts of every stack line up. */
    function durationChartSvg(serie, fromMs, toMs) {
        const W = 340, H = 140, L = 46, R = 8, T = 8, B = 20;
        const points = (serie && Array.isArray(serie.points) ? serie.points : [])
            .map(p => ({ ...p, t: Date.parse(p.bucket) }))
            .filter(p => !isNaN(p.t) && p.median !== null && p.median !== undefined);
        if (!points.length) return '<p class="text-muted">No successful build in this period.</p>';
        const lo = Math.min(fromMs ?? points[0].t, points[0].t);
        const hi = Math.max(toMs ?? points[points.length - 1].t, points[points.length - 1].t, lo + 1);
        const top = Math.max(...points.map(p => Number(p.p90 ?? p.median) || 0), 1) * 1.1;
        const x = t => L + ((t - lo) / (hi - lo)) * (W - L - R);
        const y = v => T + (1 - (Number(v) || 0) / top) * (H - T - B);
        const path = key => points.map((p, i) => `${i ? 'L' : 'M'}${x(p.t).toFixed(1)},${y(p[key] ?? p.median).toFixed(1)}`).join(' ');
        const ticks = [0, top / 2, top].map(v => `
            <line class="rh-grid" x1="${L}" x2="${W - R}" y1="${y(v).toFixed(1)}" y2="${y(v).toFixed(1)}"/>
            <text x="${L - 4}" y="${(y(v) + 3).toFixed(1)}" text-anchor="end">${esc(fmtDuration(v))}</text>`).join('');
        const dots = points.map(p => {
            const label = `${fmtDay(p.bucket)}: median ${fmtDuration(p.median)}, p90 ${fmtDuration(p.p90)}, ${p.count} build${p.count === 1 ? '' : 's'}`;
            return `<g><circle class="rh-hit" cx="${x(p.t).toFixed(1)}" cy="${y(p.median).toFixed(1)}" r="10" tabindex="0" aria-label="${esc(label)}"><title>${esc(label)}</title></circle>`
                + `<circle class="rh-point" cx="${x(p.t).toFixed(1)}" cy="${y(p.median).toFixed(1)}" r="4"/></g>`;
        }).join('');
        return `<svg class="rh-chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(`${serie.repo}: build duration over time`)}">
            ${ticks}
            <text x="${L}" y="${H - 5}">${esc(fmtDay(new Date(lo).toISOString()))}</text>
            <text x="${W - R}" y="${H - 5}" text-anchor="end">${esc(fmtDay(new Date(hi).toISOString()))}</text>
            <path class="rh-line-p90" d="${path('p90')}"/>
            <path class="rh-line-median" d="${path('median')}"/>
            ${dots}
        </svg>`;
    }

    function statsHtml(data, nowMs) {
        const series = (data && Array.isArray(data.series)) ? data.series : [];
        if (!series.length) return '<p class="text-muted">No successful build recorded in this period.</p>';
        const now = nowMs ?? Date.now();
        const from = now - (Number(data.days) || 30) * 86400000;
        const cards = series.map(serie => `
            <div class="rh-stats-card">
                <h3>${esc(serie.repo)}</h3>
                <div class="rh-stats-summary">${serie.count} build${serie.count === 1 ? '' : 's'} · median ${esc(fmtDuration(serie.median))} · p90 ${esc(fmtDuration(serie.p90))}</div>
                ${durationChartSvg(serie, from, now)}
            </div>`).join('');
        const note = data.capped ? `<p class="text-muted">Only the ${data.sampled} most recent builds were used.</p>` : '';
        return cards + note;
    }

    globalThis.RunHistoryCharts = { phasesHtml, durationChartSvg, statsHtml, fmtDuration };

    function statusBadge(status) {
        const known = ['running', 'success', 'failed', 'gate_rejected', 'cancelled', 'interrupted'];
        const cls = known.includes(status) ? status : 'unknown';
        return `<span class="run-status run-status-${cls}">${escapeHtml((status || '?').replace('_', ' '))}</span>`;
    }

    function queryString(params) {
        const qs = new URLSearchParams();
        for (const [k, v] of Object.entries(params)) {
            if (v !== '' && v !== null && v !== undefined) qs.set(k, v);
        }
        return qs.toString();
    }

    async function loadRepos() {
        if (state.reposLoaded) return;
        const data = await apiGet('/pipeline/runs/repos');
        if (!data || !Array.isArray(data.repos)) return;
        const select = q('#rh-repo');
        for (const repo of data.repos) {
            const opt = document.createElement('option');
            opt.value = repo;
            opt.textContent = repo;
            select.appendChild(opt);
        }
        state.reposLoaded = true;
    }

    async function loadRuns() {
        const tbody = q('[data-rh-rows]');
        tbody.innerHTML = '<tr><td colspan="8" class="text-muted">Loading…</td></tr>';
        const data = await apiGet(`/pipeline/runs?${queryString({
            ...state.filters, page: state.page, page_size: PAGE_SIZE,
        })}`);
        if (!data) {
            tbody.innerHTML = '<tr><td colspan="8" class="text-muted">Run history is unavailable.</td></tr>';
            q('[data-rh-page]').textContent = '';
            return;
        }
        state.total = data.total || 0;
        const runs = data.runs || [];
        tbody.innerHTML = runs.length ? runs.map(run => `
            <tr class="run-history-row" data-rh-run="${escapeHtml(run.run_id || '')}" tabindex="0">
                <td>${escapeHtml(fmtTime(run.started_at))}</td>
                <td>${escapeHtml(run.repo || '')}</td>
                <td>${escapeHtml(run.stage || '')}</td>
                <td class="mono">${escapeHtml(run.version || '-')}</td>
                <td class="mono">${escapeHtml((run.commit || '-').slice(0, 10))}</td>
                <td>${escapeHtml(run.trigger || '')}${run.actor ? ` <span class="text-muted">(${escapeHtml(run.actor)})</span>` : ''}</td>
                <td>${escapeHtml(fmtDuration(run.duration_seconds))}</td>
                <td>${statusBadge(run.status)}</td>
            </tr>`).join('')
            : '<tr><td colspan="8" class="text-muted">No runs recorded for these filters.</td></tr>';
        const pages = Math.max(1, Math.ceil(state.total / PAGE_SIZE));
        q('[data-rh-page]').textContent = `Page ${state.page} / ${pages} · ${state.total} runs`;
        q('[data-run-history="prev"]').disabled = state.page <= 1;
        q('[data-run-history="next"]').disabled = state.page >= pages;
    }

    function showPane(name) {
        for (const pane of ['list', 'detail', 'stats']) {
            show(q(`[data-rh-pane="${pane}"]`), pane === name);
        }
    }

    async function loadStats() {
        showPane('stats');
        const box = q('[data-rh-stats]');
        box.innerHTML = '<p class="text-muted">Loading…</p>';
        const days = Number(q('#rh-stats-days').value) || 30;
        const data = await apiGet(`/pipeline/runs/stats?${queryString({
            stage: 'build', repo: state.filters.repo || '', days, bucket: days > 90 ? 'week' : 'day',
        })}`);
        box.innerHTML = data ? statsHtml(data) : '<p class="text-muted">Run history is unavailable.</p>';
    }

    async function openRun(runId) {
        showPane('detail');
        const meta = q('[data-rh-meta]');
        const logEl = q('[data-rh-log]');
        const errEl = q('[data-rh-error]');
        meta.textContent = 'Loading…';
        logEl.textContent = '';
        show(errEl, false);
        const data = await apiGet(`/pipeline/runs/${encodeURIComponent(runId)}?log_offset=-${LOG_TAIL}&log_limit=${LOG_TAIL}`);
        if (!data || !data.run) {
            meta.textContent = 'Run not found.';
            return;
        }
        const run = data.run;
        meta.innerHTML = `
            <strong>${escapeHtml(run.repo || '')}</strong> · ${escapeHtml(run.stage || '')}
            · v${escapeHtml(run.version || '?')} ${statusBadge(run.status)}
            <span class="text-muted">· ${escapeHtml(fmtTime(run.started_at))} · ${escapeHtml(fmtDuration(run.duration_seconds))}
            · ${escapeHtml(run.trigger || '')}${run.actor ? ` by ${escapeHtml(run.actor)}` : ''}
            ${run.commit ? ` · commit <span class="mono">${escapeHtml(run.commit)}</span>` : ''}
            ${run.action_id ? ` · action ${escapeHtml(run.action_id)}` : ''}</span>`;
        const phasesEl = q('[data-rh-phases]');
        const phases = phasesHtml(run.phases);
        phasesEl.innerHTML = phases;
        show(phasesEl, Boolean(phases));
        if (run.error_excerpt) {
            errEl.textContent = run.error_excerpt;
            show(errEl, true);
        }
        const logs = data.logs || { lines: [], total: 0, offset: 0 };
        const shownFrom = logs.offset + 1;
        const shownTo = logs.offset + logs.lines.length;
        q('[data-rh-lognote]').textContent = logs.total
            ? `Showing lines ${shownFrom}–${shownTo} of ${logs.total}${logs.truncated ? ' (oldest lines were not stored)' : ''}.`
            : 'No log stored for this run.';
        const frag = document.createDocumentFragment();
        for (const line of logs.lines) {
            const div = document.createElement('div');
            div.className = 'log-line';
            if (/\b(error|failed|fatal)\b/i.test(line)) div.classList.add('log-error');
            div.textContent = line;
            frag.appendChild(div);
        }
        logEl.appendChild(frag);
        logEl.scrollTop = logEl.scrollHeight;
    }

    function backToList() {
        showPane('list');
    }

    async function open() {
        backToList();
        modal().classList.add('active');
        loadRepos();
        await loadRuns();
    }

    function close() {
        modal().classList.remove('active');
    }

    function readFilters(form) {
        const data = new FormData(form);
        state.filters = {
            repo: data.get('repo') || '',
            stage: data.get('stage') || '',
            status: data.get('status') || '',
            q: (data.get('q') || '').trim(),
        };
        state.page = 1;
    }

    const ACTIONS = {
        open,
        close,
        back: backToList,
        stats: loadStats,
        prev() { if (state.page > 1) { state.page -= 1; loadRuns(); } },
        next() { state.page += 1; loadRuns(); },
    };

    document.addEventListener('click', (event) => {
        const target = event.target instanceof Element ? event.target : null;
        if (!target) return;
        const action = target.closest('[data-run-history]');
        if (action && Object.hasOwn(ACTIONS, action.dataset.runHistory)) {
            event.preventDefault();
            ACTIONS[action.dataset.runHistory]();
            return;
        }
        const row = target.closest('#run-history-modal [data-rh-run]');
        if (row && row.dataset.rhRun) openRun(row.dataset.rhRun);
    });

    document.addEventListener('keydown', (event) => {
        const target = event.target instanceof Element ? event.target : null;
        if (event.key === 'Enter' && target && target.matches('#run-history-modal [data-rh-run]')) {
            openRun(target.dataset.rhRun);
        } else if (event.key === 'Escape' && modal()?.classList.contains('active')) {
            close();
        }
    });

    document.addEventListener('change', (event) => {
        const target = event.target instanceof Element ? event.target : null;
        if (target && target.matches('#run-history-modal [data-rh-stats-form] select')) loadStats();
    });

    document.addEventListener('submit', (event) => {
        if (event.target instanceof HTMLFormElement && event.target.hasAttribute('data-rh-stats-form')) {
            event.preventDefault();
            return;
        }
        const form = event.target;
        if (!(form instanceof HTMLFormElement) || !form.hasAttribute('data-rh-filters')) return;
        event.preventDefault();
        readFilters(form);
        loadRuns();
    });
})();
