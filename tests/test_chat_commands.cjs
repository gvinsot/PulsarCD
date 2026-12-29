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
        const elements = { 'chat-command-notice': element(), 'llm-test-input': input, 'llm-test-messages': messages, 'llm-test-send': send };
        const proposal = { node: 'worker', destination: 'container stack_agent.1', command: 'uptime',
            warning: 'Review this command' };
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
                    assert.match(card.textContent, /Review this command/);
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

test('chat shows the backend notice independently of the model response', async () => {
    const notice = element();
    const context = vm.createContext({ document: { getElementById: () => notice } });
    vm.runInContext(source, context);
    const data = { status: 'completed', response: 'Answer', command_notice: 'No node agent is online.' };
    assert.equal(await context.followChat(data), 'Answer');
    assert.equal(notice.textContent, data.command_notice);
    assert.equal(notice.hidden, false);
    await context.followChat({ status: 'completed' });
    assert.equal(notice.hidden, true);
});

test('enabling chat commands preserves existing MCP permissions and other tools', async () => {
    const agentSource = fs.readFileSync(path.join(__dirname, '../frontend/static/js/views/agent.js'), 'utf8');
    for (const allowed of [[], ['list_containers']]) {
        const fields = {};
        const getElementById = id => fields[id] ||= element();
        let config = { error_handling: { allowed_tools: allowed, allow_dangerous_tools: false } };
        const context = vm.createContext({
            API_BASE: '/api', authHeaders: () => ({}), document: { getElementById },
            apiGet: async () => structuredClone(config),
            showNotification: type => assert.equal(type, 'success'),
            fetch: async (url, opts) => {
                assert.equal(url, '/api/admin/config');
                config = JSON.parse(opts.body);
                return { ok: true };
            },
        });
        vm.runInContext(agentSource, context);
        await context.loadInstructionsTab();
        const checkbox = getElementById('settings-chat-node-commands');
        assert.equal(checkbox.checked, false);
        checkbox.checked = true;
        await context.saveSettingsFromAgent();
        assert.equal(config.error_handling.allow_chat_node_commands, true);
        assert.equal(config.error_handling.allow_dangerous_tools, false);
        assert.deepEqual(config.error_handling.allowed_tools, allowed.length ? [...allowed, 'run_node_command'] : []);
        await context.loadInstructionsTab();
        assert.equal(checkbox.checked, true);
        checkbox.checked = false;
        await context.saveSettingsFromAgent();
        assert.equal(config.error_handling.allow_chat_node_commands, false);
    }
});

test('follow-ups use only the last completed chat ID and Clear starts fresh', async () => {
    const input = element(), messages = element(), calls = [];
    const elements = { 'llm-test-input': input, 'llm-test-messages': messages,
        'llm-test-send': element(), 'chat-command-notice': element() };
    const context = vm.createContext({
        API_BASE: '/api', authHeaders: () => ({}), simpleMarkdown: s => s,
        document: { createElement: element, getElementById: id => elements[id] },
        fetch: async (url, opts) => {
            calls.push(JSON.parse(opts.body));
            return { ok: true, json: async () => ({ id: 'turn-' + calls.length,
                status: 'completed', response: 'OK' }) };
        },
    });
    vm.runInContext(source, context);
    for (const text of ['Check server-d', 'And now?', 'Try again', 'Fresh start']) {
        if (text === 'Fresh start') context.clearLLMChat();
        input.value = text;
        await context.sendLLMTest();
    }
    assert.deepEqual(calls.map(c => c.previous_chat_id), [undefined, 'turn-1', 'turn-2', undefined]);
    assert.deepEqual(calls[1], { message: 'And now?', background: true, previous_chat_id: 'turn-1' });
});

test('expired context clears the reference without resubmitting the command', async () => {
    const input = element(), messages = element(), calls = [];
    const elements = { 'llm-test-input': input, 'llm-test-messages': messages,
        'llm-test-send': element(), 'chat-command-notice': element() };
    const context = vm.createContext({
        API_BASE: '/api', authHeaders: () => ({}), simpleMarkdown: s => s,
        document: { createElement: element, getElementById: id => elements[id] },
        fetch: async (url, opts) => {
            calls.push(JSON.parse(opts.body));
            if (calls.length === 2) return { ok: false, status: 404, json: async () => ({}) };
            return { ok: true, json: async () => ({ id: 'one', status: 'completed', response: 'OK' }) };
        },
    });
    vm.runInContext(source, context);
    input.value = 'Check server-d';
    await context.sendLLMTest();
    input.value = 'Try again';
    await context.sendLLMTest();
    assert.equal(calls.length, 2);
    assert.match(messages.children.at(-1).textContent, /expired/);
    input.value = 'New question';
    await context.sendLLMTest();
    assert.equal(calls[2].previous_chat_id, undefined);
});
