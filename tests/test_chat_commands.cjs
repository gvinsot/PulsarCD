const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '../frontend/static/js/views/settings.js'), 'utf8');

function element() {
    return {
        children: [], dataset: {}, textContent: '',
        appendChild(el) { this.children.push(el); el.parent = this; },
        insertBefore(el, before) {
            this.children.splice(this.children.indexOf(before), 0, el);
            el.parent = this;
        },
        remove() { this.parent.children = this.parent.children.filter(el => el !== this); },
        querySelectorAll() { return this.children; },
        focus() {},
    };
}

for (const approve of [true, false]) {
    test(`chat waits for a decision, then polls without replaying it (approved=${approve})`, async () => {
        const input = element(), messages = element(), send = element();
        input.value = 'Run uptime on worker';
        const elements = { 'llm-test-input': input, 'llm-test-messages': messages, 'llm-test-send': send };
        const proposal = { node: 'worker', destination: 'container stack_agent.1', command: 'uptime' };
        const result = approve ? { node: 'worker', container_id: 'a1b2', exit_code: 0, output: '<img src=x>' }
            : { node: 'worker', error: 'Nothing ran.' };
        const replies = [
            { status: 'thinking' }, { status: 'approval', proposal },
            { status: approve ? 'running' : 'thinking' },
            { status: 'thinking', command_result: result },
            { status: 'completed', response: 'Done', command_result: result },
        ];
        const calls = [];
        const context = vm.createContext({
            API_BASE: '/api', authHeaders: () => ({}), simpleMarkdown: s => s,
            document: { createElement: element, getElementById: id => elements[id] },
            fetch: async (url, opts) => {
                calls.push([opts.method, url, opts.body && JSON.parse(opts.body)]);
                return { ok: true, json: async () => ({ id: 'abc', ...replies.shift() }) };
            },
            setTimeout(resolve) {
                const card = messages.children.find(el => el.children.length);
                if (card) {
                    assert.match(card.textContent, /container stack_agent.1.*\nuptime/);
                    for (const button of [card.children[approve ? 0 : 1], ...card.children]) {
                        context[button.dataset.click](...JSON.parse(button.dataset.args));
                    }
                }
                resolve();
            },
        });
        vm.runInContext(source, context);
        await context.sendLLMTest();
        assert.deepEqual(calls.filter(([method]) => method === 'POST'), [
            ['POST', '/api/admin/llm-test', { message: 'Run uptime on worker', background: true }],
            ['POST', '/api/admin/llm-test/abc/decision', { approved: approve }],
        ]);
        assert.equal(calls.length, 5);
        assert.equal(messages.children.length, 3);
        assert.equal(messages.children[1].innerHTML, undefined);
        if (approve) assert.match(messages.children[1].textContent, /worker \/ a1b2/);
        assert.ok(messages.children[1].textContent.includes(approve ? result.output : result.error));
        assert.equal(messages.children[2].innerHTML, 'Done');
        assert.equal(send.disabled, false);
    });
}
