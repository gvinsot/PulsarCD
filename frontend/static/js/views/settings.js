/**
 * PulsarCD frontend: Settings modal: LLM provider, test chat and allowed Google accounts.
 * Classic script sharing the page's globals; index.html sets the load order.
 */

// ============== Settings Modal ==============

let _settingsConfig = null;

function switchSettingsTab(tabName) {
    document.querySelectorAll('.settings-tab').forEach(t => t.classList.remove('active'));
    document.querySelectorAll('.settings-panel').forEach(p => p.classList.remove('active'));
    document.querySelector(`.settings-tab[data-tab="${tabName}"]`).classList.add('active');
    document.getElementById(`settings-panel-${tabName}`).classList.add('active');

    if (tabName === 'users') loadUsersList();
}

async function openSettingsModal() {
    const modal = document.getElementById('settings-modal');
    const status = document.getElementById('settings-status');
    status.textContent = '';
    status.className = 'settings-status';

    // Load config
    const config = await apiGet('/admin/config');
    if (!config) {
        status.textContent = 'Failed to load configuration';
        status.className = 'settings-status error';
        modal.classList.add('active');
        return;
    }
    _settingsConfig = config;

    // Populate LLM fields
    const llm = config.llm || {};
    document.getElementById('settings-llm-url').value = llm.url || '';
    document.getElementById('settings-llm-model').value = llm.model || '';
    document.getElementById('settings-llm-apikey').value = llm.api_key || '';
    document.getElementById('settings-llm-context-tokens').value = llm.context_tokens || 128000;
    document.getElementById('settings-llm-max-output-tokens').value = llm.max_output_tokens || 16384;

    // Populate MCP servers
    renderMCPServers(config.mcp_servers || []);

    // Reset to LLM tab
    switchSettingsTab('llm');
    modal.classList.add('active');
}

function closeSettingsModal() {
    document.getElementById('settings-modal').classList.remove('active');
}

// ============== LLM Provider Presets ==============

const LLM_PRESETS = {
    openai:     { url: 'https://api.openai.com',        model: 'gpt-5.4' },
    anthropic:  { url: 'https://api.anthropic.com',      model: 'claude-sonnet-4-20250514' },
    gemini:     { url: 'https://generativelanguage.googleapis.com/v1beta/openai', model: 'gemini-2.5-flash' },
    mistral:    { url: 'https://api.mistral.ai',         model: 'mistral-small-latest' },
    ollama:     { url: 'http://localhost:11434',          model: 'qwen3:8b' },
    vllm:       { url: 'http://vllm-dev-service:8000',   model: '' },
};

function applyLLMPreset() {
    const preset = LLM_PRESETS[document.getElementById('settings-llm-preset').value];
    if (!preset) return;
    document.getElementById('settings-llm-url').value = preset.url;
    document.getElementById('settings-llm-model').value = preset.model;
}

async function testLLMConnection() {
    const result = document.getElementById('settings-llm-test-result');
    result.textContent = 'Testing...';
    result.className = 'settings-status';

    try {
        const resp = await fetch(`${API_BASE}/admin/llm-connection-test`, {
            method: 'POST',
            headers: { ...authHeaders(), 'Content-Type': 'application/json' },
            body: JSON.stringify({
                url: document.getElementById('settings-llm-url').value,
                model: document.getElementById('settings-llm-model').value,
                api_key: document.getElementById('settings-llm-apikey').value,
            }),
        });
        const data = await resp.json();
        if (data.ok) {
            result.textContent = `Connected — model: ${data.model}`;
            result.className = 'settings-status success';
        } else {
            result.textContent = data.error || 'Connection failed';
            result.className = 'settings-status error';
        }
    } catch (e) {
        result.textContent = 'Network error: ' + e.message;
        result.className = 'settings-status error';
    }
}

// ============== LLM Test Chat ==============

let _llmTestBusy = false;
let _chatDecision = null;
let _previousChatId = null;

function clearLLMChat() {
    if (_llmTestBusy) return;
    _previousChatId = null;
    document.getElementById('llm-test-messages').innerHTML = '';
    const notice = document.getElementById('chat-command-notice');
    if (notice) {
        notice.hidden = true;
        notice.textContent = '';
    }
}

function decideNodeCommand(id, approved) {
    if (_chatDecision && _chatDecision.id === id && _chatDecision.approved === null) {
        _chatDecision.approved = approved;
        _chatDecision.card.querySelectorAll('button').forEach(button => button.disabled = true);
    }
}

async function chatRequest(path, body) {
    const response = await fetch(`${API_BASE}/admin/llm-test${path}`, {
        method: body ? 'POST' : 'GET',
        headers: { ...authHeaders(), 'Content-Type': 'application/json' },
        body: body ? JSON.stringify(body) : undefined,
        cache: 'no-store'
    });
    const data = await response.json();
    if (!response.ok) {
        if (response.status === 404 && body?.previous_chat_id) {
            _previousChatId = null;
            throw new Error('Chat context expired. Nothing ran. Send a new request with the node and operation.');
        }
        throw new Error(data.detail || `HTTP ${response.status}`);
    }
    return data;
}

async function followChat(data, messages, thinking) {
    const path = '/' + encodeURIComponent(data.id);
    let shownResult = false;
    let failures = 0;
    const notice = document.getElementById('chat-command-notice');
    while (true) {
        if (notice && notice.textContent !== (data.command_notice || '')) {
            notice.hidden = !data.command_notice;
            notice.textContent = data.command_notice || '';
        }
        if (data.status === 'approval' && !_chatDecision) {
            const { node, destination, command, warning } = data.proposal;
            const card = document.createElement('div');
            card.className = 'llm-test-msg tool-call';
            card.textContent = `Run on ${node} (${destination})?\n${command}\nOutput will be sent to the configured AI model.\n`;
            if (warning) card.textContent += warning + '\n';
            for (const [label, approved] of [['Run command', true], ['Decline', false]]) {
                const button = document.createElement('button');
                button.className = 'btn btn-sm ' + (approved ? 'btn-primary' : 'btn-secondary');
                button.textContent = label;
                button.dataset.click = 'decideNodeCommand';
                button.dataset.args = JSON.stringify([data.id, approved]);
                card.appendChild(button);
            }
            messages.insertBefore(card, thinking);
            _chatDecision = { id: data.id, card, approved: null };
            messages.scrollTop = messages.scrollHeight;
        }
        if (data.status !== 'approval' && _chatDecision) {
            _chatDecision.card.remove();
            _chatDecision = null;
        }
        if (data.command_result && !shownResult) {
            const { node, container_id, error, exit_code, output, truncated } = data.command_result;
            const result = document.createElement('div');
            result.className = 'llm-test-msg tool-call';
            result.textContent = `${node}${container_id ? " / " + container_id : ""} · ` + (error ||
                `exit ${exit_code ?? 'unknown'}\n${output}${truncated ? '\n[output truncated]' : ''}`);
            messages.insertBefore(result, thinking);
            messages.scrollTop = messages.scrollHeight;
            shownResult = true;
        }
        if (data.status === 'failed') throw new Error('Chat failed or timed out.');
        if (!data.status || data.status === 'completed') return data.response;
        thinking.textContent = data.status === 'approval' ? 'Waiting for your approval'
            : data.status === 'running' ? 'Waiting for the node agent' : 'Thinking';
        await new Promise(resolve => setTimeout(resolve, 1000));
        if (_chatDecision && _chatDecision.approved !== null) {
            const approved = _chatDecision.approved;
            _chatDecision.card.remove();
            _chatDecision = null;
            // Do not automatically replay a decision if the response was lost.
            data = await chatRequest(path + '/decision', { approved });
        } else {
            try {
                data = await chatRequest(path);
                failures = 0;
            } catch (error) {
                if (++failures >= 3) throw error;
            }
        }
    }
}

async function sendLLMTest() {
    if (_llmTestBusy) return;
    const input = document.getElementById('llm-test-input');
    const messages = document.getElementById('llm-test-messages');
    const sendBtn = document.getElementById('llm-test-send');
    const text = input.value.trim();
    if (!text) return;

    // Add user message
    const userMsg = document.createElement('div');
    userMsg.className = 'llm-test-msg user';
    userMsg.textContent = text;
    messages.appendChild(userMsg);
    input.value = '';

    // Add thinking indicator
    const thinking = document.createElement('div');
    thinking.className = 'llm-test-msg thinking';
    thinking.textContent = 'Thinking';
    messages.appendChild(thinking);
    messages.scrollTop = messages.scrollHeight;

    _llmTestBusy = true;
    sendBtn.disabled = true;
    input.disabled = true;

    try {
        const body = { message: text, background: true };
        if (_previousChatId) body.previous_chat_id = _previousChatId;
        const data = await chatRequest('', body);
        const response = await followChat(data, messages, thinking);
        _previousChatId = data.id || null;
        const reply = document.createElement('div');
        reply.className = 'llm-test-msg assistant';
        reply.innerHTML = simpleMarkdown(response || '(empty response)');
        messages.appendChild(reply);
    } catch (e) {
        const errMsg = document.createElement('div');
        errMsg.className = 'llm-test-msg error';
        errMsg.textContent = e.message;
        messages.appendChild(errMsg);
    }

    _chatDecision?.card.remove();
    _chatDecision = null;
    thinking.remove();
    _llmTestBusy = false;
    sendBtn.disabled = false;
    input.disabled = false;
    input.focus();
    messages.scrollTop = messages.scrollHeight;
}

// ============== Allowed Google Accounts (Settings) ==============
//
// "Users" are Google addresses: there is no local account to create and no
// password to set. An address listed here may sign in with Google; removing it
// ends its open sessions. Addresses marked `managed` come from
// PULSARCD_AUTH__GOOGLE_ADMINS/VIEWERS and can only be changed by redeploying,
// so the UI shows them as locked rather than offering an edit that would be
// undone on the next restart.

async function loadUsersList() {
    const container = document.getElementById('users-list');
    container.innerHTML = '<div class="loading-placeholder">Loading...</div>';

    const data = await apiGet('/admin/users');
    if (!data || !data.users) {
        container.innerHTML = '<div class="empty-state">Failed to load allowed accounts</div>';
        return;
    }

    const rows = data.users.map(u => {
        const email = escapeHtml(u.email);
        const other = u.role === 'admin' ? 'viewer' : 'admin';
        const actions = u.managed
            ? '<span class="user-row-managed" title="Set through PULSARCD_AUTH__GOOGLE_ADMINS / _VIEWERS">from environment</span>'
            : `<button class="btn btn-xs btn-secondary" data-click="setUserRole" data-args="${uiArgs(u.email, other)}">Make ${other}</button>
               <button class="btn btn-xs btn-secondary" data-click="deleteUser" data-args="${uiArgs(u.email)}">Remove</button>`;
        return `
        <div class="user-row">
            <div class="user-row-info">
                <span class="user-row-name">${email}</span>
                <span class="user-row-role">${escapeHtml(u.role)}</span>
            </div>
            <div class="user-row-actions">${actions}</div>
        </div>`;
    }).join('');

    const notices = [];
    if (!data.google_enabled) {
        notices.push('Google sign-in is not configured (PULSARCD_AUTH__GOOGLE_CLIENT_ID), so none of these addresses can sign in yet.');
    }
    if (data.local_admin) {
        notices.push(`Break-glass administrator "${escapeHtml(data.local_admin.username)}" is enabled; its password comes from PULSARCD_AUTH__PASSWORD.`);
    }

    container.innerHTML =
        (rows || '<div class="empty-state">No address is allowed to sign in yet</div>') +
        notices.map(n => `<p class="settings-hint">${n}</p>`).join('');
}

async function createUser() {
    const emailEl = document.getElementById('new-user-email');
    const email = emailEl.value.trim();
    const role = document.getElementById('new-user-role').value;
    if (!email) return;

    const result = await apiPost('/admin/users', { email, role });
    if (result) {
        emailEl.value = '';
        loadUsersList();
    }
}

async function setUserRole(email, role) {
    if (!confirm(`Make "${email}" a ${role}? This ends their current session.`)) return;
    await _userRequest(`/admin/users/${encodeURIComponent(email)}`, 'PUT', { role });
}

async function deleteUser(email) {
    if (!confirm(`Revoke access for "${email}"?`)) return;
    await _userRequest(`/admin/users/${encodeURIComponent(email)}`, 'DELETE');
}

/** Send one allowlist change and refresh the list, reporting what went wrong. */
async function _userRequest(path, method, body) {
    try {
        const resp = await fetch(`${API_BASE}${path}`, {
            method,
            headers: body
                ? { ...authHeaders(), 'Content-Type': 'application/json' }
                : authHeaders(),
            body: body ? JSON.stringify(body) : undefined,
        });
        if (resp.ok) loadUsersList();
        else {
            const err = await resp.json().catch(() => ({}));
            alert(err.detail || `Request failed (HTTP ${resp.status})`);
        }
    } catch { alert('Connection error'); }
}
