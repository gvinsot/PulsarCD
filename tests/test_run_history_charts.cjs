const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

// Run history charts: build phases of a run and build duration per stack.
const source = fs.readFileSync(path.join(__dirname, '../frontend/static/js/run-history.js'), 'utf8');

function load() {
    const context = vm.createContext({
        console, URLSearchParams, Date,
        document: { addEventListener() {}, getElementById: () => null },
    });
    vm.runInContext(source, context);
    return context.RunHistoryCharts;
}

test('phases render one bar per phase, scaled to the longest', () => {
    const { phasesHtml } = load();
    const html = phasesHtml([
        { name: 'git-checkout', duration_seconds: 30 },
        { name: 'bake:web', duration_seconds: 120 },
        { name: 'push-tags', duration_seconds: 10, incomplete: true },
    ]);
    assert.equal((html.match(/class="rh-phase-row"/g) || []).length, 3);
    assert.match(html, /width="100\.00"/);           // longest phase = full bar
    assert.match(html, /width="25\.00"/);            // 30 / 120
    assert.match(html, /2m 0s · 75%/);               // share of the 160 s measured
    assert.match(html, /rh-bar-incomplete/);
    assert.match(html, /unfinished/);
    assert.doesNotMatch(html, /style=/);             // CSP: no inline styles
});

test('no phases render nothing (older runs)', () => {
    const { phasesHtml } = load();
    assert.equal(phasesHtml(undefined), '');
    assert.equal(phasesHtml([]), '');
});

test('phase names are escaped', () => {
    const { phasesHtml } = load();
    const html = phasesHtml([{ name: '<img src=x>', duration_seconds: 1 }]);
    assert.doesNotMatch(html, /<img/);
    assert.match(html, /&lt;img/);
});

test('duration chart draws median and p90 with a tooltip per point', () => {
    const { statsHtml } = load();
    const now = Date.parse('2026-12-20T00:00:00Z');
    const html = statsHtml({
        days: 30,
        series: [{
            repo: 'app', count: 3, median: 60, p90: 3300,
            points: [
                { bucket: '2026-12-01T00:00:00+00:00', count: 2, median: 58, p90: 3000 },
                { bucket: '2026-12-10T00:00:00+00:00', count: 1, median: 3360, p90: 3360 },
            ],
        }],
    }, now);
    assert.match(html, /class="rh-line-median" d="M[\d.]+,[\d.]+ L[\d.]+,[\d.]+"/);
    assert.match(html, /class="rh-line-p90" d="M/);
    assert.equal((html.match(/<title>/g) || []).length, 2);
    assert.match(html, /2026-12-01: median 58s, p90 50m 0s, 2 builds/);
    assert.match(html, /median 1m 0s · p90 55m 0s/);
    assert.doesNotMatch(html, /NaN/);
    assert.doesNotMatch(html, /style=/);
});

test('empty statistics say so', () => {
    const { statsHtml } = load();
    assert.match(statsHtml({ series: [] }), /No successful build/);
});
