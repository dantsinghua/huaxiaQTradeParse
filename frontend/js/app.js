/**
 * 华夏理财（现券 + 资金 + ES模糊匹配 + 数据库台账与接入监控）前后端彻底分离主应用模块 (ES Module)
 * 100% 直连纯后端 msg_receiver `/v1/*` 标准 REST 接口，零有状态 BFF 依赖。
 */
import { BackendApiClient } from './api.js';
import { MqRealtimeConsumer } from './mq_ws.js';
import { projectMoneyInquiry } from './money_inquiry.js';
import {
  ES_QUERY_PRESETS,
  ES_TYPE_NAMES_CN,
  FIELD_LABELS_CN,
  MONEY_PASTE_SAMPLE,
  SPOT_PASTE_SAMPLE,
  escapeHtml,
  fmtNum,
  formatSendTimeMs,
  syntaxHighlight,
} from './utils.js';

const api = new BackendApiClient();

const BROKER_COMP_NAMES = {
  '1': '国利货币 (TPSC)',
  '2': '国际货币 (CNEX)',
  '3': '中诚宝捷思 (CCTB)',
  '4': '平安利顺 (PTCN)',
  '5': '信唐货币 (CTTJ)',
  '6': '上田八木 (UEDA)',
};

let currentDomain = 'spot_bond';
let lastParserDomain = 'spot_bond';
let composerRole = 'sent';
let sessionTurns = [];
let selectedTurnIdx = -1;
let focusedBondKey = '';
let focusedQuoteId = '';
let selectedMqEventId = '';
let deliveryTab = 'mq_ws';
let moneyMqTopicTab = 'ALL';
let cachedOutboxByRoute = { inquiry: [], deal: [], batch_quote: [], money_result: [] };
let presetCatalog = [];
let loadedSessionKey = '';
let loadSeq = 0;
let isBusy = false;
let wsAutoReloadTimer = null;
const incomingBySession = new Map();

const mqConsumer = new MqRealtimeConsumer(api, {
  onStatusChange: handleMqWsStatusChange,
  onEventsUpdated: handleMqWsEventsUpdated,
});

let esSelectedTypes = [];
let esActiveQuery = null;
let esRequestedQuery = null;
let esStatusCache = null;
let esPreviewType = 'bond';
let esBottomTab = 'json';
let esInitialQueryPending = true;
let inquiryLoadSeq = 0;
let outboxLoadSeq = 0;
let detailLoadSeq = 0;

const domainPartyState = {
  spot_bond: { our: '我方交易员', peer: '平安信用债', sid: '我方交易员-平安信用债' },
  money_market: { our: '华夏资金交易员', peer: '股份行资金台', sid: '华夏资金交易员-股份行资金台' },
};

const playback = {
  running: false,
  paused: false,
  aborted: false,
  stepDelayMs: Number(window.HUAXIA_FRONTEND_CONFIG?.demoStepDelayMs ?? 2000),
};

function setPlaybackDelay(value) {
  const select = document.getElementById('step-delay-select');
  const delay = Number.isFinite(value) ? Math.min(10000, Math.max(0, value)) : 2000;
  select.querySelector('option[data-custom]')?.remove();
  if (![...select.options].some(o => o.value === String(delay))) {
    const opt = new Option(`间隔 ${delay / 1000}s`, String(delay));
    opt.dataset.custom = '1';
    select.add(opt);
  }
  select.value = String(delay);
  playback.stepDelayMs = delay;
}

function syncDownloadLinks() {
  const xlsxLinks = document.querySelectorAll('.js-dl-xlsx');
  xlsxLinks.forEach((a) => { a.href = api.buildDownloadUrl('/v1/templates/import.xlsx?layout=terminal'); });
  const csvLinks = document.querySelectorAll('.js-dl-csv');
  csvLinks.forEach((a) => { a.href = api.buildDownloadUrl('/v1/templates/import.csv?layout=terminal'); });
  for (const ext of ['xlsx', 'csv']) {
    document.getElementById('legacy-' + ext).href = api.buildDownloadUrl('/v1/templates/import.' + ext);
  }
  ['bond', 'org', 'plan', 'prod'].forEach((kind) => {
    const el = document.getElementById(`es-dl-${kind}`);
    if (el) el.href = api.buildDownloadUrl(`/v1/entities/es-samples/${kind}`);
  });
}

function setBusy(flag, hintText = '') {
  isBusy = flag;
  document.querySelectorAll('.js-action-btn, #btn-reset, .preset-pill, .domain-btn, .role-option, #our-party, #peer-party, #session-id, [data-message-field], #msg-input, .topbar-actions button').forEach((b) => {
    b.disabled = flag;
  });
  if (hintText) {
    document.getElementById('send-hint').textContent = hintText;
  }
  if (!flag) scheduleHistoryRefresh();
}

function messageMetadata(source) {
  // 只允许原始消息字段进入下一轮，不透传导入标注、历史结果或消息编号。
  const meta = {};
  for (const input of document.querySelectorAll('#chat-workspace [data-message-field]')) {
    const key = input.dataset.messageField;
    if (source) {
      input.value = source[key] ?? '';
      if (source[key] != null) meta[key] = source[key];
    } else if (input.value.trim()) meta[key] = input.value.trim();
  }
  if (source?.source_sequence != null) meta.source_sequence = source.source_sequence;
  if (source?.our_institution) meta.our_institution = source.our_institution;
  if (source?.preceding_private_messages) meta.preceding_private_messages = source.preceding_private_messages;
  if (source?.terminal_import) meta.terminal_import = true;
  return meta;
}

function saveCurrentPartyInputs() {
  if (currentDomain !== 'spot_bond' && currentDomain !== 'money_market') return;
  Object.assign(domainPartyState[currentDomain], {
    our: document.getElementById('our-party').value.trim() || (currentDomain === 'spot_bond' ? '我方交易员' : '华夏资金交易员'),
    peer: document.getElementById('peer-party').value.trim() || (currentDomain === 'spot_bond' ? '平安信用债' : '股份行资金台'),
    sid: document.getElementById('session-id').value.trim(),
    metadata: messageMetadata(),
  });
}

const TERMINAL_SESSION_ID_MAX_LEN = 110;
const TERMINAL_SESSION_ID_HASH_LEN = 20;
const TERMINAL_SESSION_ID_PREFIX_LEN = TERMINAL_SESSION_ID_MAX_LEN - 1 - TERMINAL_SESSION_ID_HASH_LEN;

const _SHA256_K = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

function _utf8Bytes(text) {
  if (typeof TextEncoder === 'function') return new TextEncoder().encode(text);
  const out = [];
  for (let i = 0; i < text.length; i++) {
    let cp = text.codePointAt(i);
    if (cp > 0xffff) i++;
    if (cp < 0x80) out.push(cp);
    else if (cp < 0x800) out.push(0xc0 | (cp >> 6), 0x80 | (cp & 0x3f));
    else if (cp < 0x10000) out.push(0xe0 | (cp >> 12), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    else out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
  }
  return Uint8Array.from(out);
}

function sha256HexSync(text) {
  const src = _utf8Bytes(String(text || ''));
  const bitLen = src.length * 8;
  const paddedLen = Math.ceil((src.length + 9) / 64) * 64;
  const buf = new Uint8Array(paddedLen);
  buf.set(src);
  buf[src.length] = 0x80;
  const view = new DataView(buf.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
  view.setUint32(paddedLen - 4, bitLen >>> 0, false);

  let h0 = 0x6a09e667, h1 = 0xbb67ae85, h2 = 0x3c6ef372, h3 = 0xa54ff53a;
  let h4 = 0x510e527f, h5 = 0x9b05688c, h6 = 0x1f83d9ab, h7 = 0x5be0cd19;
  const w = new Int32Array(64);

  for (let off = 0; off < paddedLen; off += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getInt32(off + i * 4, false);
    for (let i = 16; i < 64; i++) {
      const s0 = ((w[i - 15] >>> 7) | (w[i - 15] << 25)) ^ ((w[i - 15] >>> 18) | (w[i - 15] << 14)) ^ (w[i - 15] >>> 3);
      const s1 = ((w[i - 2] >>> 17) | (w[i - 2] << 15)) ^ ((w[i - 2] >>> 19) | (w[i - 2] << 13)) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
    }
    let a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7;
    for (let i = 0; i < 64; i++) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const t1 = (h + S1 + ch + _SHA256_K[i] + w[i]) | 0;
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (S0 + maj) | 0;
      h = g; g = f; f = e; e = (d + t1) | 0;
      d = c; c = b; b = a; a = (t1 + t2) | 0;
    }
    h0 = (h0 + a) | 0; h1 = (h1 + b) | 0; h2 = (h2 + c) | 0; h3 = (h3 + d) | 0;
    h4 = (h4 + e) | 0; h5 = (h5 + f) | 0; h6 = (h6 + g) | 0; h7 = (h7 + h) | 0;
  }
  return [h0, h1, h2, h3, h4, h5, h6, h7].map(v => (v >>> 0).toString(16).padStart(8, '0')).join('');
}

function buildTerminalSessionId(our, peer, org = '', peerType = '') {
  const parts = org || peerType ? [our, peer, org, peerType] : [our, peer];
  const label = parts.map(value => String(value || '').replace(/[~-]/g, c => '~' + c)).join('-');
  const chars = Array.from(label);
  if (chars.length <= TERMINAL_SESSION_ID_MAX_LEN && !/[/#?%]/.test(label)) {
    return label;
  }
  const key = JSON.stringify(parts);
  const suffix = sha256HexSync(key).slice(0, TERMINAL_SESSION_ID_HASH_LEN);
  const prefix = chars.slice(0, TERMINAL_SESSION_ID_PREFIX_LEN).join('').replace(/[/#?%]/g, '_');
  return `${prefix}~${suffix}`;
}

function capSessionId(raw) {
  const text = String(raw || '').trim();
  if (!text) return '';
  const chars = Array.from(text);
  if (chars.length <= TERMINAL_SESSION_ID_MAX_LEN && !/[/#?%]/.test(text)) {
    return text;
  }
  const suffix = sha256HexSync(JSON.stringify([text])).slice(0, TERMINAL_SESSION_ID_HASH_LEN);
  const prefix = chars.slice(0, TERMINAL_SESSION_ID_PREFIX_LEN).join('').replace(/[/#?%]/g, '_');
  return `${prefix}~${suffix}`;
}

function previewSessionId() {
  const our = document.getElementById('our-party').value.trim() || '我方';
  const peer = document.getElementById('peer-party').value.trim() || '对手方';
  const org = document.getElementById('peer-org').value.trim();
  const type = document.getElementById('peer-type').value.trim();
  // 同名联系人按机构和类型区分，备注及每条消息的时间不参与会话标识；超 110 字符或含 URL 保留字符时与后端一致哈希截断。
  document.getElementById('session-id').value = buildTerminalSessionId(our, peer, org, type);
  saveCurrentPartyInputs();
}

function commitPartyChange() {
  previewSessionId();
  loadSessionHistory();
}

function onManualSessionIdChange() {
  const input = document.getElementById('session-id');
  const val = input.value.trim();
  if (!val) {
    previewSessionId();
  } else {
    input.value = capSessionId(val);
  }
  saveCurrentPartyInputs();
  loadSessionHistory();
}

function applyDomainUI(dom) {
  const isSpot = dom === 'spot_bond';
  const isMoney = dom === 'money_market';
  const isEs = dom === 'es_fuzzy';
  const isDb = dom === 'db_ops';

  document.getElementById('tab-spot').classList.toggle('active', isSpot);
  const moneyBtn = document.getElementById('tab-money');
  moneyBtn.classList.toggle('active', isMoney);
  moneyBtn.classList.toggle('money-active', isMoney);
  const esBtn = document.getElementById('tab-es');
  esBtn.classList.toggle('active', isEs);
  esBtn.classList.toggle('es-active', isEs);
  const dbBtn = document.getElementById('tab-db');
  if (dbBtn) {
    dbBtn.classList.toggle('active', isDb);
    dbBtn.classList.toggle('db-active', isDb);
  }

  document.getElementById('chat-workspace').style.display = (isSpot || isMoney) ? 'grid' : 'none';
  document.getElementById('es-workspace').style.display = isEs ? 'grid' : 'none';
  document.getElementById('db-workspace').style.display = isDb ? 'grid' : 'none';

  if (isEs || isDb) return;
  lastParserDomain = dom;

  document.getElementById('spot-inspector-group').style.display = isSpot ? 'flex' : 'none';
  document.getElementById('money-inspector-group').style.display = isMoney ? 'flex' : 'none';
  document.getElementById('msg-input').placeholder = isSpot
    ? '输入现券对话、非标数字报价（如 985 / 2575 / 57给我吧）、批量私域行情或成交回执单...'
    : '输入资金回购询价、市场行情、改利率改量、押券清单或逐券折扣验券回复（如：青禾稳健19号借7D 6200万 1.57%）...';

  const state = domainPartyState[dom];
  messageMetadata(state.metadata || {});
  document.getElementById('our-party').value = state.our;
  document.getElementById('peer-party').value = state.peer;
  document.getElementById('session-id').value = state.sid || buildTerminalSessionId(
    state.our, state.peer, document.getElementById('peer-org')?.value.trim() || '', document.getElementById('peer-type')?.value.trim() || '',
  );
  document.getElementById('msg-input').value = state.draft || '';
  document.getElementById('import-paste-text').value = state.paste ?? (isSpot ? SPOT_PASTE_SAMPLE : MONEY_PASTE_SAMPLE);
  selectComposerRole(state.role || 'sent');
  renderPresetStrip();
}

function switchDomain(dom) {
  if (isBusy || playback.running || currentDomain === dom) return;
  saveCurrentPartyInputs();
  if (domainPartyState[currentDomain]) {
    Object.assign(domainPartyState[currentDomain], {
      draft: document.getElementById('msg-input').value,
      paste: document.getElementById('import-paste-text').value,
      role: composerRole,
    });
  }
  ++loadSeq;
  currentDomain = dom;
  if (dom === 'es_fuzzy') {
    applyDomainUI(dom);
    loadEsStatus().then(() => {
      if (esInitialQueryPending) runEsFuzzyQuery();
    });
    return;
  }
  if (dom === 'db_ops') {
    applyDomainUI(dom);
    refreshDbOpsWorkspace();
    return;
  }
  applyDomainUI(dom);
  loadSessionHistory();
}

function selectComposerRole(role) {
  composerRole = role;
  document.getElementById('radio-our').classList.toggle('active', role === 'sent');
  document.getElementById('radio-peer').classList.toggle('active', role === 'received');
  document.querySelectorAll('.role-option').forEach(btn => btn.setAttribute('aria-pressed', String(btn.dataset.role === role)));
  const sendBtn = document.getElementById('btn-primary-send');
  const lbl = document.getElementById('send-btn-label');
  if (role === 'sent') {
    sendBtn.classList.remove('peer-mode');
    lbl.textContent = '以【我方】发送并解析';
  } else {
    sendBtn.classList.add('peer-mode');
    lbl.textContent = '以【对手方】接收并解析';
  }
}

async function loadPresets() {
  try {
    const { ok, data } = await api.getPresets();
    if (ok) {
      presetCatalog = data.presets || [];
      renderPresetStrip();
    }
  } catch (err) {
    console.error('Failed to load presets:', err);
  }
}

function renderPresetStrip() {
  const strip = document.getElementById('preset-strip');
  const isSpot = currentDomain === 'spot_bond';
  const filtered = presetCatalog.filter((p) => p.domain === currentDomain).slice(0, 3);
  let html = `<span class="preset-label">${isSpot ? '现券演示流：' : '资金演示流：'}</span>`;
  filtered.forEach((p) => {
    const fullTitle = p.label || '';
    html += `<button class="preset-pill${isSpot ? '' : ' money-pill'}" title="${escapeHtml(fullTitle)}" data-preset="${escapeHtml(p.preset_id)}" onclick="window.hxApp.runPresetSequential(this.dataset.preset)">${escapeHtml(fullTitle)}</button>`;
  });
  strip.innerHTML = html;
}

async function checkBackendHealth() {
  try {
    const { ok, status, data } = await api.getHealth();
    const pill = document.getElementById('status-pill');
    if (status === 404 && data && data.error === 'NOT_FOUND') {
      pill.classList.add('offline');
      document.getElementById('backend-status-text').textContent =
        '此地址仅支持上传，请连接专用测试后端';
      return null;
    }
    const isOnline = ok && data && data.status === 'ok';
    pill.classList.toggle('offline', !isOnline);
    if (isOnline) {
      const drv = currentDomain === 'money_market' ? data.money_active_driver : data.spot_active_driver;
      const dbTag = data.database && data.database.enabled ? `DB:${data.database.dialect}` : 'RAM';
      document.getElementById('backend-status-text').textContent =
        `直连在线 · ${drv || data.engine_mode} · ${dbTag} · ${data.total_messages_parsed}条`;
      const counts = (data.downstream && data.downstream.counts) || {};
      const sumRoute = (r) => Object.entries(counts)
        .filter(([k]) => k.startsWith(r + ':'))
        .reduce((acc, [, v]) => acc + Number(v || 0), 0);
      document.getElementById('cnt-inquiry').textContent = sumRoute('inquiry');
      document.getElementById('cnt-deal').textContent = sumRoute('deal');
      document.getElementById('cnt-batch_quote').textContent = sumRoute('batch_quote');
    } else {
      document.getElementById('backend-status-text').textContent = `后端离线 (${api.baseUrl || '同源'})`;
    }
    return isOnline ? data : null;
  } catch (_err) {
    document.getElementById('status-pill').classList.add('offline');
    document.getElementById('backend-status-text').textContent = `无法连接后端 (${api.baseUrl || '同源'})`;
    return null;
  }
}

function displaySession(turns) {
  sessionTurns = turns;
  focusedBondKey = '';
  focusedQuoteId = '';
  selectedMqEventId = '';
  selectedTurnIdx = turns.length - 1;
  renderChatList({ scrollToBottom: true });
  if (selectedTurnIdx >= 0) renderTurnResult(turns[selectedTurnIdx]);
  else clearResultPane();
}

function fetchEarlierTurns(first) {
  return api.getSessionDetail(first.domain, first.session_id, first.turn_no, first.session_epoch);
}

function validHistoryPage(data, first) {
  const rows = data?.turns;
  const epoch = first.session_epoch || '';
  if (data?.domain !== first.domain || data.session_id !== first.session_id ||
      data.session_epoch !== epoch || !Array.isArray(rows) || !rows.length || rows.length > 100) return false;
  const seen = new Set();
  for (const [i, row] of rows.entries()) {
    const id = row?.message?.message_id;
    if (!id || seen.has(id) || row.domain !== first.domain || row.session_id !== first.session_id ||
        (row.session_epoch || '') !== epoch || row.turn_no !== first.turn_no - rows.length + i) return false;
    seen.add(id);
  }
  return rows[0].turn_no >= 1 && data.has_earlier === (rows[0].turn_no > 1);
}

async function loadEarlierTurns() {
  const button = document.getElementById('history-earlier');
  const first = sessionTurns[0];
  if (!first || button.disabled || button.hidden || isBusy) return;
  const key = loadedSessionKey;
  const sequence = loadSeq;
  const current = () => sequence === loadSeq && key === loadedSessionKey && sessionTurns[0] === first &&
    currentDomain === first.domain && document.getElementById('session-id').value.trim() === first.session_id;
  if (!key || !current()) return;
  button.disabled = true;
  try {
    const {ok, data} = await fetchEarlierTurns(first);
    if (!current()) return;
    if (!ok || !validHistoryPage(data, first)) throw Error('HISTORY_PAGE_CHANGED');
    const existing = new Set(sessionTurns.map(t => t.message?.message_id));
    if (data.turns.some(t => existing.has(t.message.message_id))) throw Error('HISTORY_OVERLAP');
    const box = document.getElementById('chat-list');
    const top = box.scrollTop;
    const height = box.scrollHeight;
    sessionTurns.unshift(...data.turns);
    if (selectedTurnIdx >= 0) selectedTurnIdx += data.turns.length;
    renderChatList();
    box.scrollTop = top + box.scrollHeight - height;
    button.hidden = !data.has_earlier;
    document.getElementById('send-hint').textContent = '已加载更早的 ' + data.turns.length + ' 条消息';
  } catch {
    if (current()) document.getElementById('send-hint').textContent = '历史读取失败或会话已更新，请刷新该会话后重试。';
  } finally {
    button.disabled = false;
  }
}

async function loadSessionHistory() {
  if (currentDomain !== 'spot_bond' && currentDomain !== 'money_market') return;
  const sid = document.getElementById('session-id').value.trim();
  if (!sid) return;
  const targetKey = `${currentDomain}::${sid}`;
  const mySeq = ++loadSeq;
  const earlier = document.getElementById('history-earlier');
  if (earlier) earlier.hidden = true;
  if (targetKey !== loadedSessionKey) {
    loadedSessionKey = '';
    displaySession([]);
  }
  try {
    const { ok, status, data } = await api.getSessionDetail(currentDomain, sid);
    if (mySeq !== loadSeq) return false;
    if (!ok && !(status === 404 && data.error === 'SESSION_NOT_FOUND')) {
      loadedSessionKey = '';
      document.getElementById('send-hint').textContent = '读取会话失败，请核对连接后重试';
      return false;
    }
    loadedSessionKey = targetKey;
    const turns = (data.turns || []).slice().sort((a, b) => {
      if (Number.isInteger(a.turn_no) && Number.isInteger(b.turn_no)) return a.turn_no - b.turn_no;
      const sa = Number((a.ui_view && a.ui_view.send_time_ms) || 0);
      const sb = Number((b.ui_view && b.ui_view.send_time_ms) || 0);
      if (sa && sb && sa !== sb) return sa - sb;
      return Number(a.turn_no || 0) - Number(b.turn_no || 0);
    });
    if (earlier) earlier.hidden = !data.has_earlier;
    displaySession(turns);
    return true;
  } catch (e) {
    loadedSessionKey = '';
    console.error('读取会话失败', e.name);
    return false;
  }
}

async function fadeOutExistingChatBubbles() {
  const box = document.getElementById('chat-list');
  const rows = box.querySelectorAll('.msg-row');
  if (!rows.length) return;
  rows.forEach((r) => {
    r.classList.remove('fade-in');
    r.classList.add('fade-out');
  });
  await new Promise((r) => setTimeout(r, 380));
}

function appendPendingBubble(direction, senderName, rawText, stepIdx, totalSteps) {
  const box = document.getElementById('chat-list');
  const empty = box.querySelector('.empty-state');
  if (empty) empty.remove();
  const isSent = direction !== 'received';
  const row = document.createElement('div');
  row.id = 'pending-msg-row';
  row.className = `msg-row ${isSent ? 'sent' : 'received'} pending selected fade-in`;
  box.querySelectorAll('.msg-row').forEach((el) => el.classList.remove('selected'));
  row.innerHTML = `
    <div class="msg-header">
      <span class="role-badge">${isSent ? '我方发送' : '对手接收'}</span>
      <span>${escapeHtml(senderName)}</span>
      <span class="mono">⏳ 正在调用后端 Dify 流程解析并写入数据库${totalSteps > 1 ? ` (${stepIdx}/${totalSteps})` : ''}...</span>
    </div>
    <div class="msg-bubble">${escapeHtml(rawText)}</div>
  `;
  box.appendChild(row);
  box.scrollTop = box.scrollHeight;
}

async function sendChatMessage(forceDirection) {
  if (isBusy || playback.running) return;
  const input = document.getElementById('msg-input');
  const text = input.value;
  if (!text.trim()) return;
  selectComposerRole(forceDirection);
  const our = document.getElementById('our-party').value.trim() || (currentDomain === 'spot_bond' ? '我方交易员' : '华夏资金交易员');
  const peer = document.getElementById('peer-party').value.trim() || (currentDomain === 'spot_bond' ? '平安信用债' : '股份行资金台');
  const sid = capSessionId(document.getElementById('session-id').value.trim()) || buildTerminalSessionId(
    our, peer, document.getElementById('peer-org')?.value.trim() || '', document.getElementById('peer-type')?.value.trim() || '',
  );
  document.getElementById('session-id').value = sid;
  const targetKey = `${currentDomain}::${sid}`;

  setBusy(true, '正在直连 /v1/messages/parse 实时解析...');
  try {
    if (loadedSessionKey !== targetKey && !await loadSessionHistory()) return;
    ++loadSeq;
    input.value = '';
    appendPendingBubble(forceDirection, forceDirection === 'sent' ? our : peer, text, 1, 1);

    const { ok, status, data } = await api.parseMessage({
      domain: currentDomain,
      session_id: sid,
      our_party: our,
      counterparty: peer,
      message_direction: forceDirection,
      raw_text: text, ...messageMetadata(),
    });
    if (!ok) {
      renderChatList();
      input.value = text;
      document.getElementById('send-hint').textContent = '解析未完成，请核对回执';
      alert('解析失败: ' + (data.error || status));
      return;
    }
    if (!await showAcceptedTurn(data)) return;
    document.getElementById('message-time').value = '';
    document.getElementById('send-hint').textContent =
      `第 #${data.turn_no} 轮实时解析落库完成 · ${data.ui_view.elapsed_ms}ms · ${data.execution_engine}`;

    if (document.getElementById('auto-flip-role').checked) {
      selectComposerRole(forceDirection === 'sent' ? 'received' : 'sent');
    }
    if (data.delivery_unconfirmed) document.getElementById('send-hint').textContent = '已保存，待核对下游回执，请勿重发';
    checkBackendHealth();
    if (currentDomain === 'spot_bond') {
      refreshDeliveries(false);
    }
  } catch (err) {
    renderChatList();
    document.getElementById('send-hint').textContent = '显示异常，请核对会话后再操作';
    console.error('解析显示异常', err.name);
  } finally {
    setBusy(false);
    input.focus();
  }
}

async function showAcceptedTurn(turn) {
  const last = sessionTurns[sessionTurns.length - 1];
  const mid = turn.message.message_id;
  if ((!last || last.session_epoch === turn.session_epoch) &&
      turn.turn_no === (last?.turn_no ?? 0) + 1 &&
      !sessionTurns.some(item => item.message?.message_id === mid)) {
    sessionTurns.push(turn);
    clearBondFocus();
    selectedTurnIdx = sessionTurns.length - 1;
    settleLatestTurnBubble(turn, selectedTurnIdx);
    renderTurnResult(turn);
    return true;
  }
  // 其他页面可能已重置或推进同会话。只读恢复当前历史，不能混入旧代次或重复提交。
  const loaded = await loadSessionHistory();
  const index = loaded ? sessionTurns.findIndex(item => item.session_epoch === turn.session_epoch &&
    item.turn_no === turn.turn_no && item.message?.message_id === mid) : -1;
  if (index < 0) {
    renderChatList();
    document.getElementById('send-hint').textContent = '消息已解析，请核对当前会话历史，勿重复发送';
    return false;
  }
  if (index !== selectedTurnIdx) selectTurnInPlace(index);
  return true;
}

function onStepDelayChange() {
  playback.stepDelayMs = Number(document.getElementById('step-delay-select').value) || 0;
}

function togglePlaybackPause() {
  if (!playback.running) return;
  playback.paused = !playback.paused;
  document.getElementById('btn-pause-play').textContent = playback.paused ? '▶ 继续' : '⏸ 暂停';
}

function stopPlayback() {
  if (!playback.running) return;
  playback.aborted = true;
  playback.paused = false;
}

async function waitPlaybackStep(ms) {
  let elapsed = 0;
  while (!playback.aborted && (playback.paused || elapsed < ms)) {
    await new Promise((r) => setTimeout(r, 60));
    if (!playback.paused) elapsed += 60;
  }
}

async function playMessagesSequentially(rawMessages, { domain, resetBefore = true, label = '逐条实时演示' } = {}) {
  if (isBusy || playback.running || !rawMessages || !rawMessages.length) return;
  const targetDomain = domain || currentDomain;
  if (targetDomain !== currentDomain) {
    switchDomain(targetDomain);
  }

  const first = rawMessages[0];
  const our = first.our_party || document.getElementById('our-party').value.trim() || '我方';
  const peer = first.counterparty || document.getElementById('peer-party').value.trim() || '对手方';

  ++loadSeq;
  playback.running = true;
  playback.paused = false;
  playback.aborted = false;
  document.getElementById('btn-pause-play').textContent = '⏸ 暂停';
  document.getElementById('playback-fill').style.width = '0%';
  document.getElementById('playback-text').textContent = '准备会话…';
  document.getElementById('playback-bar').classList.add('active');
  setBusy(true, `正在启动 ${label}...`);

  try {
    // 跨会话前装载各自历史。只在第一次播放该会话时重置，停止时不影响尚未播放的会话。
    const histories = new Map();
    const importedIds = new Map();
    let completed = 0;
    const total = rawMessages.length;
    for (let i = 0; i < total; i++) {
      if (playback.aborted) break;
      while (playback.paused && !playback.aborted) {
        await new Promise((r) => setTimeout(r, 80));
      }
      if (playback.aborted) break;

      const item = rawMessages[i];
      const mOur = item.our_party || our;
      const mPeer = item.counterparty || peer;
      let mSid = String(item.session_id || '').trim();
      if (!mSid) {
        mSid = buildTerminalSessionId(mOur, mPeer, item.counterparty_institution || '', item.counterparty_type || '');
      } else if (Array.from(mSid).length > 110 || /[/#?%]/.test(mSid)) {
        mSid = capSessionId(mSid);
      }
      const roleStr = String(item.role || item.message_direction || '我方').trim().toLowerCase();
      const dir = ['对方', '对手', '对手方', '接收', '收', '收到', '对方发送', 'received', 'receive', 'peer', 'broker', '中介'].includes(roleStr) ? 'received' : 'sent';
      const key = `${currentDomain}::${mSid}`;
      const firstVisit = !histories.has(key);
      if (firstVisit && resetBefore) {
        if (!await resetSessionChecked(mSid)) return;
        histories.set(key, []);
      }
      const metadata = messageMetadata(item);
      if (item.reply_source_sequence != null) {
        const target = importedIds.get(key)?.get(item.reply_source_sequence);
        if (!target) throw Error('本次播放尚未取得同一会话的被引消息，已停止发送。');
        metadata.reply_to_message_id = target;
        if (item.target_ordinal != null) metadata.target_ordinal = item.target_ordinal;
      }
      if (key !== loadedSessionKey || firstVisit) {
        document.getElementById('our-party').value = mOur;
        document.getElementById('peer-party').value = mPeer;
        document.getElementById('session-id').value = mSid;
        saveCurrentPartyInputs();
        if (histories.has(key)) {
          loadedSessionKey = key;
          displaySession(histories.get(key));
        } else {
          if (!await loadSessionHistory()) return;
          histories.set(key, sessionTurns);
        }
      }
      if (playback.aborted) break;

      document.getElementById('playback-fill').style.width = `${Math.round(((i + 0.4) / total) * 100)}%`;
      document.getElementById('playback-text').textContent = `正在实时解析 ${i + 1}/${total} (${dir === 'sent' ? '我方' : '对手方'})`;
      selectComposerRole(dir);
      appendPendingBubble(dir, dir === 'sent' ? mOur : mPeer, item.raw_text, i + 1, total);

      const { ok, status, data: turnData } = await api.parseMessage({
        domain: currentDomain,
        session_id: mSid,
        our_party: mOur,
        counterparty: mPeer,
        role: item.role || dir,
        raw_text: item.raw_text, ...metadata,
      }, () => playback.aborted);
      if (playback.aborted && !ok) {
        renderChatList();
        break;
      }
      if (!ok) {
        renderChatList();
        document.getElementById('send-hint').textContent = `第 ${i + 1} 条消息解析未完成`;
        alert(`第 ${i + 1} 条消息解析失败: ` + (turnData.error || status));
        break;
      }

      if (!await showAcceptedTurn(turnData)) return;
      if (item.legacy_batch_import) {
        if (!importedIds.has(key)) importedIds.set(key, new Map());
        importedIds.get(key).set(item.source_sequence, turnData.message?.message_id);
      }
      histories.set(key, sessionTurns);
      completed++;

      document.getElementById('playback-fill').style.width = `${Math.round(((i + 1) / total) * 100)}%`;
      document.getElementById('send-hint').textContent =
        `[${i + 1}/${total}] 第 #${turnData.turn_no} 轮解析落库完成 (${turnData.ui_view.elapsed_ms}ms · ${turnData.execution_engine})`;
      if (turnData.delivery_unconfirmed) {
        document.getElementById('send-hint').textContent = `第 ${i + 1} 条已保存，待核对下游回执，已停止`;
        break;
      }

      if (i < total - 1 && !playback.aborted) {
        const secTxt = (playback.stepDelayMs / 1000).toFixed(1).replace(/\.0$/, '');
        document.getElementById('playback-text').textContent = `第 ${i + 1}/${total} 条完成 · ${secTxt}s 后发送下一条...`;
        await waitPlaybackStep(playback.stepDelayMs);
      }
    }

    if (playback.aborted) document.getElementById('send-hint').textContent = `已停止播放，完成 ${completed}/${total} 条`;
    checkBackendHealth();
    if (currentDomain === 'spot_bond') {
      refreshDeliveries(false);
    }
  } catch (err) {
    renderChatList();
    const errMsg = (err && err.message) ? err.message : String(err || '逐条播放异常');
    document.getElementById('send-hint').textContent = errMsg;
    alert(errMsg);
  } finally {
    document.getElementById('message-time').value = '';
    playback.running = false;
    playback.paused = false;
    document.getElementById('playback-bar').classList.remove('active');
    setBusy(false);
  }
}

async function runPresetSequential(presetId) {
  const preset = presetCatalog.find((p) => p.preset_id === presetId);
  if (!preset) return;
  await playMessagesSequentially(preset.messages, {
    domain: preset.domain,
    resetBefore: true,
    label: preset.label,
  });
}

async function simulateQuickRound() {
  const our = document.getElementById('our-party').value.trim() || (currentDomain === 'spot_bond' ? '我方交易员' : '华夏资金交易员');
  const peer = document.getElementById('peer-party').value.trim() || (currentDomain === 'spot_bond' ? '平安信用债' : '股份行资金台');
  const org = document.getElementById('peer-org')?.value.trim() || '';
  const peerType = document.getElementById('peer-type')?.value.trim() || '';
  const sid = capSessionId(document.getElementById('session-id').value.trim()) || buildTerminalSessionId(our, peer, org, peerType);
  // 对方机构与用户类型同属会话身份：逐条随消息传入，播放时 messageMetadata(item) 才不会清空表单并分出另一会话。
  const peerMeta = { counterparty_institution: org, counterparty_type: peerType };
  const pair = (currentDomain === 'spot_bond'
    ? [
        { role: '我方', our_party: our, counterparty: peer, session_id: sid, raw_text: '242580034.IB 25成都银行永续债01 我要收券，实际bid 2.55，询ofr 2.60 2000万' },
        { role: '对方', our_party: our, counterparty: peer, session_id: sid, raw_text: '2.57最低了，2000万可以出' },
      ]
    : [
        { role: '我方', our_party: our, counterparty: peer, session_id: sid, raw_text: '青禾稳健19号借7D，5000万，1.55%，发海岳信托锦程8号。' },
        { role: '对方', our_party: our, counterparty: peer, session_id: sid, raw_text: '上面这笔利率改成1.54%，其他不动。' },
      ]).map((item) => ({ ...item, ...Object.fromEntries(Object.entries(peerMeta).filter(([, v]) => v)) }));
  await playMessagesSequentially(pair, {
    domain: currentDomain,
    resetBefore: false,
    label: '双步实时收发模拟',
  });
}

async function resetSessionChecked(sid) {
  const { ok, data } = await api.resetSession(currentDomain, sid);
  if (ok && data.reset === true && data.session_id === sid && data.domain === currentDomain) return true;
  document.getElementById('send-hint').textContent = '重置失败，请核对会话后重试';
  return false;
}

async function resetCurrentSession() {
  if (isBusy || playback.running) return;
  const sid = document.getElementById('session-id').value.trim();
  if (!sid) return;
  ++loadSeq;
  setBusy(true, `正在重置会话 ${sid}...`);
  try {
    if (!await resetSessionChecked(sid)) return;
    await fadeOutExistingChatBubbles();
    loadedSessionKey = `${currentDomain}::${sid}`;
    displaySession([]);
    selectComposerRole('sent');
    document.getElementById('send-hint').textContent = `会话 ${sid} 已重置并切换新 Epoch`;
  } finally {
    setBusy(false);
  }
}

function getTurnBondContexts(turn) {
  const v = (turn && turn.ui_view) || {};
  if (Array.isArray(v.message_bond_contexts) && v.message_bond_contexts.length) {
    return v.message_bond_contexts;
  }
  const out = [];
  const secId = v.bond_code ? `${v.bond_code}${v.market ? '.' + v.market : ''}` : '';
  const bKey = (secId || v.bond_name || '').trim();
  if (bKey && !bKey.startsWith('[模糊询盘]')) {
    out.push({
      bond_key: bKey,
      security_id: secId,
      bond_code: v.bond_code || '',
      bond_name: v.bond_name || bKey,
      kind: v.is_deal ? 'deal' : 'inquiry',
    });
  }
  return out;
}

function applyChatBondFocusClasses() {
  const box = document.getElementById('chat-list');
  if (!box) return;
  box.querySelectorAll('.msg-row').forEach((row) => {
    const rawKeys = row.getAttribute('data-bond-keys') || '';
    const keys = rawKeys ? rawKeys.split('||').filter(Boolean) : [];
    if (!focusedBondKey || currentDomain !== 'spot_bond') {
      row.classList.remove('bond-dim', 'bond-focused');
    } else if (keys.includes(focusedBondKey)) {
      row.classList.add('bond-focused');
      row.classList.remove('bond-dim');
    } else {
      row.classList.add('bond-dim');
      row.classList.remove('bond-focused');
    }
    row.querySelectorAll('.ctx-bond-pill').forEach((pill) => {
      pill.classList.toggle('active', Boolean(focusedBondKey) && pill.getAttribute('data-bkey') === focusedBondKey);
    });
  });
  const resetBtn = document.getElementById('btn-focus-all-bonds');
  if (resetBtn) {
    resetBtn.classList.toggle('active', !focusedBondKey);
    resetBtn.textContent = focusedBondKey ? `全部在聊（取消聚焦 ${focusedBondKey}）` : '全部在聊';
  }
}

function selectFocusedBond(bondKey, evt, quoteId = '') {
  if (evt && typeof evt.stopPropagation === 'function') {
    evt.stopPropagation();
  }
  const next = String(bondKey || '').trim();
  const same = focusedBondKey === next && (!quoteId || focusedQuoteId === quoteId);
  focusedBondKey = same ? '' : next;
  focusedQuoteId = focusedBondKey ? quoteId : '';
  applyChatBondFocusClasses();
  if (selectedTurnIdx >= 0 && sessionTurns[selectedTurnIdx]) {
    renderTurnResult(sessionTurns[selectedTurnIdx]);
  }
}

function clearBondFocus() {
  if (!focusedBondKey && !focusedQuoteId) return;
  focusedBondKey = '';
  focusedQuoteId = '';
  applyChatBondFocusClasses();
}

function selectTurnInPlace(idx) {
  if (idx < 0 || idx >= sessionTurns.length) return;
  if (selectedTurnIdx !== idx) clearBondFocus();
  selectedTurnIdx = idx;
  const box = document.getElementById('chat-list');
  box.querySelectorAll('.msg-row').forEach((el, i) => {
    el.classList.toggle('selected', i === idx);
  });
  renderTurnResult(sessionTurns[idx]);
}

function getTurnRiskFlags(turn) {
  if (!turn) return [];
  const raw = [
    ...(Array.isArray(turn.risk_flags) ? turn.risk_flags : []),
    ...(Array.isArray(turn.review_flags) ? turn.review_flags : []),
    ...((turn.parser && Array.isArray(turn.parser.risk_flags)) ? turn.parser.risk_flags : []),
  ];
  const seen = new Set();
  const out = [];
  raw.forEach((f) => {
    if (!f || typeof f !== 'object') return;
    const key = `${f.source || ''}|${f.code || ''}|${f.field || ''}|${f.target_ref || ''}`;
    if (!seen.has(key)) {
      seen.add(key);
      out.push(f);
    }
  });
  return out;
}

function isTurnFastPath(turn) {
  if (typeof turn?.used_llm === 'boolean') return !turn.used_llm;
  if (turn && turn.parser && typeof turn.parser.fast_path === 'boolean') {
    return turn.parser.fast_path;
  }
  const eng = String((turn && turn.execution_engine) || '');
  return !eng.startsWith('dify-http:');
}

function renderRiskFlagsCard(turn, cardId, countId, bodyId) {
  const card = document.getElementById(cardId);
  if (!card) return;
  const flags = getTurnRiskFlags(turn);
  if (!flags.length) {
    card.style.display = 'none';
    return;
  }
  card.style.display = 'flex';
  document.getElementById(countId).textContent = `${flags.length} 项冲突风险`;
  document.getElementById(bodyId).innerHTML = flags.map((fl) => {
    const fldLabel = fl.field ? (FIELD_LABELS_CN[fl.field] || fl.field) : '';
    const rv = fl.rule_value !== undefined && fl.rule_value !== null ? JSON.stringify(fl.rule_value) : '—';
    const sv = fl.suspected_value !== undefined && fl.suspected_value !== null ? JSON.stringify(fl.suspected_value) : '—';
    const cmpHtml = (fl.rule_value !== undefined || fl.suspected_value !== undefined)
      ? `<div class="mono" style="margin-top:3px;font-size:11px;color:#FDE68A;">规则保留值: <strong>${escapeHtml(rv)}</strong> ｜ 模型冲突建议值: <strong style="color:#FCA5A5;">${escapeHtml(sv)}</strong></div>`
      : '';
    return `
      <div class="risk-flag-item">
        <div><strong class="mono" style="color:#FCA5A5;">[${escapeHtml(fl.code || 'RISK_FLAG')}]</strong>${fldLabel ? ` · 字段: <strong>${escapeHtml(fldLabel)}</strong>` : ''}${fl.source ? ` <span class="mono" style="font-size:10.5px;color:#CBD5E1;">(${escapeHtml(fl.source)})</span>` : ''}</div>
        ${cmpHtml}
        ${fl.reason ? `<div style="margin-top:2px;font-size:11px;color:#E2E8F0;">原因: ${escapeHtml(fl.reason)}</div>` : ''}
      </div>
    `;
  }).join('');
}

function renderSpotBusinessCard(turn) {
  const card = document.getElementById('spot-biz-card');
  if (!card) return;
  const fast = isTurnFastPath(turn);
  const fpBadge = document.getElementById('spot-fastpath-badge');
  if (fpBadge) {
    fpBadge.className = `mini-badge ${fast ? 'fast-path' : 'llm-path'} mono`;
    fpBadge.textContent = fast ? '⚡ 纯规则直出' : '🤖 大模型辅助';
  }
  const rows = Array.isArray(turn.business_rows) ? turn.business_rows : [];
  if (!rows.length) {
    card.style.display = 'none';
    return;
  }
  card.style.display = 'flex';
  document.getElementById('spot-biz-tbody').innerHTML = rows.map((r) => {
    const ourPx = r.our_price != null ? `${r.our_price}${r.our_price_form && r.our_price_form !== '收益率' ? '(' + r.our_price_form + ')' : '%'}` : '--';
    const cntPx = r.counter_price != null ? `${r.counter_price}${r.counter_price_form && r.counter_price_form !== '收益率' ? '(' + r.counter_price_form + ')' : '%'}` : '--';
    const referenceOnly = r.reference_only === true;
    const marketRow = r.intent_category === '行情' || referenceOnly;
    const market = ['bid', 'ofr'].map(side => {
      const price = marketRow ? r[side + '_price'] : r['counter_market_' + side + '_price'];
      const form = marketRow ? r[side + '_price_form'] : r['counter_market_' + side + '_type'];
      const amount = marketRow ? r[side + '_volume_wan'] : r['counter_market_' + side + '_volume_wan'];
      if (price == null && amount == null) return '';
      const label = side === 'bid' ? '买盘' : '卖盘';
      const cash = form === '净价' || form === '全价';
      const px = price == null ? '—' : (cash ? escapeHtml(form) + ' ' : '') + escapeHtml(price) + (cash ? '元' : '%');
      const qty = amount == null ? '—' : escapeHtml(fmtNum(amount, ' 万'));
      return '<div class="market-cash">' + (referenceOnly ? '参考' : '市场') + label + px + ' / ' + qty + '</div>';
    }).join('');
    const idCol = r.deal_id
      ? `<span style="color:#6EE7B7;font-weight:700;">${escapeHtml(r.deal_id)}</span>${r.inquiry_id ? '<br><span style="font-size:10px;color:var(--text-muted);">源:' + escapeHtml(r.inquiry_id) + '</span>' : ''}`
      : escapeHtml(r.inquiry_id || '—');
    const dealSix = r.intent_category === '成交'
      ? `${escapeHtml(r.deal_price_display || '--')} × ${escapeHtml(fmtNum(r.deal_volume_wan, '万'))} ｜ ${escapeHtml(r.exercise_type || '—')} ｜ ${escapeHtml(r.counterparty_name || '--')} ｜ ${escapeHtml(r.settlement_date || '—')}`
      : '—';
    const riskCell = r.risk_flags_text
      ? `<span class="mini-badge risk mono">${escapeHtml(r.risk_flags_text)}</span>`
      : '<span style="color:var(--text-muted);">无冲突</span>';
    return `
      <tr>
        <td><strong>${escapeHtml(r.intent_category)}</strong><br><span style="font-size:10.5px;color:#93C5FD;">${escapeHtml(r.sub_intent || '')}</span></td>
        <td><strong>${escapeHtml(r.bond_name || '—')}</strong><br><span class="mono" style="font-size:10.5px;color:var(--text-secondary);">${escapeHtml(r.bond_code || '')}</span></td>
        <td class="mono">${escapeHtml(r.our_direction || '—')}</td>
        <td class="mono">${escapeHtml(ourPx)} / ${escapeHtml(r.our_volume_wan != null ? r.our_volume_wan : '--')}</td>
        <td class="mono">${escapeHtml(cntPx)} / ${escapeHtml(r.counter_volume_wan != null ? r.counter_volume_wan : '--')}${market}</td>
        <td class="mono">${idCol}</td>
        <td style="font-size:11px;">${dealSix}</td>
        <td>${riskCell}</td>
      </tr>
    `;
  }).join('');
}

function renderRepoDealsAndBusinessCard(turn, focused = false) {
  const dealCard = document.getElementById('mm-deal-card');
  const deals = (turn.engine_result && Array.isArray(turn.engine_result.deal_results)) ? turn.engine_result.deal_results : [];
  if (dealCard) {
    if (deals.length) {
      dealCard.style.display = 'flex';
      document.getElementById('mm-deal-id-label').textContent = deals.map((d) => d.deal_id).join(', ');
      document.getElementById('mm-deal-tbody').innerHTML = deals.map((d) => {
        const df = d.fields || {};
        const cp = df.counterparty_account_raw || df.counterparty_institution_raw || '—';
        return `
          <tr>
            <td class="mono" style="color:#6EE7B7;font-weight:700;">${escapeHtml(d.deal_id || '')}</td>
            <td class="mono" style="color:var(--text-secondary);">${escapeHtml(d.inquiry_id || '独立口头成交')}</td>
            <td>${escapeHtml(df.huaxia_repo_direction || df.funding_direction || '—')}</td>
            <td class="mono">${escapeHtml(df.tenor || '—')}</td>
            <td class="mono" style="color:#FCD34D;">${df.rate_pct != null ? escapeHtml(df.rate_pct) + '%' : '—'}</td>
            <td class="mono">${df.amount_wan != null ? escapeHtml(df.amount_wan) : '—'}</td>
            <td>${escapeHtml([df.our_account_raw, cp].filter(Boolean).join(' → '))}</td>
            <td class="mono">${escapeHtml(moneySettlement(df) || '—')}</td>
          </tr>
        `;
      }).join('');
    } else {
      dealCard.style.display = 'none';
      document.getElementById('mm-deal-tbody').replaceChildren();
      document.getElementById('mm-deal-id-label').textContent = '';
    }
  }

  const bizCard = document.getElementById('mm-biz-card');
  if (!bizCard) return;
  const fast = isTurnFastPath(turn);
  const fpBadge = document.getElementById('mm-fastpath-badge');
  if (fpBadge) {
    fpBadge.hidden = focused && !turn.sourceTurn;
    fpBadge.className = `mini-badge ${fast ? 'fast-path' : 'llm-path'} mono`;
    fpBadge.textContent = fast ? '⚡ 纯规则直出' : '🤖 大模型辅助';
  }
  const rows = Array.isArray(turn.business_rows) ? turn.business_rows : [];
  const title = focused ? '所选询价业务明细' : '本轮资金业务明细';
  document.getElementById('mm-biz-title').textContent = focused && turn.sourceTurn
    ? `${title} · 来源第 ${turn.sourceTurn} 轮 · ${turn.ui_view.intent_cn}` : title;
  if (!rows.length) {
    bizCard.style.display = focused ? 'flex' : 'none';
    document.getElementById('mm-biz-tbody').innerHTML = focused
      ? '<tr class="mm-empty"><td colspan="7">截至本轮，暂无与该询价版本明确关联的业务明细</td></tr>' : '';
    return;
  }
  bizCard.style.display = 'flex';
  document.getElementById('mm-biz-tbody').innerHTML = rows.map((r) => {
    const idCol = r.deal_id
      ? `<span style="color:#6EE7B7;font-weight:700;">${escapeHtml(r.deal_id)}</span>${r.inquiry_id ? '<br><span style="font-size:10px;color:var(--text-muted);">源 ' + escapeHtml(r.inquiry_id) + '</span>' : ''}`
      : escapeHtml(r.inquiry_id || '—');
    const riskCell = r.risk_flags_text
      ? `<span class="mini-badge risk mono">${escapeHtml(r.risk_flags_text)}</span>`
      : `<span style="color:var(--text-muted);">${focused ? '未记录本笔风险' : '无冲突'}</span>`;
    return `
      <tr data-inquiry-id="${escapeHtml(r.inquiry_id || '')}">
        <td><strong>${escapeHtml(r.intent_category)}</strong><br><span style="font-size:10.5px;color:#6EE7B7;">${escapeHtml(r.sub_intent || '')}</span></td>
        <td class="mono" data-label="方向 / 期限">${escapeHtml(r.repo_direction || r.our_direction || '—')} · ${escapeHtml(r.tenor || '—')}</td>
        <td class="mono" data-label="我方价 / 量(万)">${r.our_rate_pct != null ? escapeHtml(r.our_rate_pct) + '%' : '--'} / ${r.our_amount_wan != null ? escapeHtml(r.our_amount_wan) : '--'}</td>
        <td class="mono" data-label="对手价 / 量(万)">${r.counter_rate_pct != null ? escapeHtml(r.counter_rate_pct) + '%' : '--'} / ${r.counter_amount_wan != null ? escapeHtml(r.counter_amount_wan) : '--'}</td>
        <td class="mono" data-label="成交 ID / 询价单号">${idCol}</td>
        <td data-label="本方户 / 对手 / 清算" style="font-size:11px;">${escapeHtml([r.our_account, r.counterparty_name, moneySettlement(r)].filter(Boolean).join(' ｜ ') || '—')}</td>
        <td data-label="风险标记">${riskCell}</td>
      </tr>
    `;
  }).join('');
}

function buildTurnRowElement(turn, idx, { animateIn = false } = {}) {
  const v = turn.ui_view;
  const isSent = v.message_direction !== 'received';
  const row = document.createElement('div');
  const bondCtxs = turn.domain === 'spot_bond' ? getTurnBondContexts(turn) : [];
  const bondKeys = bondCtxs.map((c) => c.bond_key).filter(Boolean);
  row.setAttribute('data-bond-keys', bondKeys.join('||'));

  let focusCls = '';
  if (turn.domain === 'spot_bond' && focusedBondKey) {
    focusCls = bondKeys.includes(focusedBondKey) ? ' bond-focused' : ' bond-dim';
  }
  row.className = `msg-row ${isSent ? 'sent' : 'received'}${idx === selectedTurnIdx ? ' selected' : ''}${animateIn ? ' fade-in' : ''}${focusCls}`;
  row.onclick = () => selectTurnInPlace(idx);

  let statusTag = '';
  if (turn.domain === 'spot_bond') {
    const dealCnt = (v.deal_list && v.deal_list.length) || (v.is_deal ? 1 : 0);
    if (v.deal_revision_label) statusTag = `<span class="mini-badge deal">${escapeHtml(v.deal_revision_label)}</span>`;
    else if (v.is_deal) statusTag = `<span class="mini-badge deal">✅ 已成交${dealCnt > 1 ? ' ' + dealCnt + '笔' : ''}</span>`;
    else if (v.is_match_pending) statusTag = `<span class="mini-badge quote">拍板待确认</span>`;
    if (v.batch_quotes && v.batch_quotes.length >= 2) {
      statusTag += `<span class="mini-badge quote">多券报价 ${v.batch_quotes.length} 条</span>`;
    }
  } else {
    const repoDeals = (turn.engine_result && Array.isArray(turn.engine_result.deal_results)) ? turn.engine_result.deal_results : [];
    if (repoDeals.length) {
      const label = repoDeals.length > 1 ? `${repoDeals.length} 笔成交记录` :
        (repoDeals[0].confirmation_stage === 'terms_confirmed' ? '要素齐备' : '成交') + ' ' + (repoDeals[0].deal_id || '');
      statusTag = `<span class="mini-badge deal">${escapeHtml(label)}</span>`;
    }
    else if (v.inquiry_status === 'confirmed') statusTag = `<span class="mini-badge deal">要素齐备</span>`;
    else if (v.inquiry_status === 'cancelled') statusTag = `<span class="mini-badge cancel">已撤单</span>`;
    else if (v.inquiry_status === 'needs_clarification') statusTag = `<span class="mini-badge quote">待澄清</span>`;
  }

  const fastFlag = isTurnFastPath(turn);
  const pathBadge = fastFlag
    ? `<span class="mini-badge fast-path" title="无需大模型，纯规则确定性直出">⚡规则直出</span>`
    : `<span class="mini-badge llm-path" title="触发大模型辅助节点与八道门控仲裁">🤖模型辅助</span>`;
  const riskFlags = getTurnRiskFlags(turn);
  const riskBadge = riskFlags.length
    ? `<span class="mini-badge risk" title="大模型输出与规则存在冲突或复核告警">⚠️ 风险标记(${riskFlags.length})</span>`
    : '';

  const bondPillsHtml = bondCtxs.slice(0, 6).map((ctx) => {
    const isAct = focusedBondKey && focusedBondKey === ctx.bond_key;
    const lbl = ctx.bond_name && ctx.security_id && ctx.bond_name !== ctx.security_id
      ? `${ctx.bond_name} (${ctx.security_id})`
      : (ctx.bond_name || ctx.security_id || ctx.bond_key);
    return `<button type="button" class="ctx-bond-pill${isAct ? ' active' : ''}" data-bkey="${escapeHtml(ctx.bond_key)}" title="点击切换聚焦该在聊债券" onclick="window.hxApp.selectFocusedBond(this.dataset.bkey, event)">🏷️ ${escapeHtml(String(lbl).slice(0, 24))}</button>`;
  }).join('');

  const moneyCount = (v.money_inquiries || []).filter(i => i.is_current_turn).length;
  const summaryText = turn.domain === 'spot_bond' ? '' :
    moneyCount > 1 ? `本轮 ${moneyCount} 笔询价` : (v.summary_badge || '');
  const sendTimeTxt = v.message_time || (v.send_time_ms ? formatSendTimeMs(v.send_time_ms) : '');
  row.innerHTML = `
    <div class="msg-header">
      <span class="role-badge">${isSent ? '我方发送' : '对手接收'}</span>
      <span>#${escapeHtml(turn.turn_no)} ${escapeHtml(v.sender_name || '')}</span>
      ${sendTimeTxt ? `<span class="mono" title="sendTime=${escapeHtml(v.send_time_ms)}">🕒 ${escapeHtml(sendTimeTxt)}</span>` : ''}
      <span class="mono">${escapeHtml(v.elapsed_ms)}ms</span>
    </div>
    <div class="msg-bubble">${escapeHtml(v.raw_text)}</div>
    <div class="msg-foot">
      <span class="mini-badge">${escapeHtml(v.primary_intent_cn || v.intent_cn)}</span>
      ${v.inquiry_id && moneyCount <= 1 ? `<span class="mini-badge mono">${escapeHtml(turn.domain === 'money_market' ? v.inquiry_id : String(v.inquiry_id).split(' ')[0].slice(0, 16))}</span>` : ''}
      ${summaryText ? `<span class="mini-badge">${escapeHtml(summaryText.slice(0, 22))}</span>` : ''}
      ${statusTag}
      ${pathBadge}
      ${riskBadge}
      ${bondPillsHtml}
    </div>
  `;
  return row;
}

function settleLatestTurnBubble(turn, idx) {
  const box = document.getElementById('chat-list');
  box.querySelectorAll('.msg-row').forEach((el) => el.classList.remove('selected'));
  const pRow = document.getElementById('pending-msg-row');
  const finalRow = buildTurnRowElement(turn, idx, { animateIn: !pRow });
  if (pRow) {
    pRow.replaceWith(finalRow);
  } else {
    box.querySelector('.empty-state')?.remove();
    box.appendChild(finalRow);
  }
  box.scrollTop = box.scrollHeight;
}

function renderChatList(opts = {}) {
  const scrollToBottom = Boolean(opts.scrollToBottom);
  const box = document.getElementById('chat-list');
  const prevScrollTop = box.scrollTop;
  if (!sessionTurns.length) {
    const earlier = document.getElementById('history-earlier');
    if (earlier) earlier.hidden = true;
    box.innerHTML = `
      <div class="empty-state">
        <div class="empty-icon">💬</div>
        <p>当前会话暂无消息 · 先以【我方】或【对手方】发送语料</p>
        <span>前后端分离架构：前端直连纯后端 <code>/v1/*</code> 接口并将会话状态持久化至关系型数据库</span>
      </div>`;
    return;
  }
  box.innerHTML = '';
  sessionTurns.forEach((turn, idx) => {
    box.appendChild(buildTurnRowElement(turn, idx, { animateIn: false }));
  });
  box.scrollTop = scrollToBottom ? box.scrollHeight : prevScrollTop;
}

function clearResultPane() {
  for (const id of ['spot-conversation-change','mm-conversation-change']) document.getElementById(id)?.remove();
  for (const panel of document.querySelectorAll('#result-pane .turn-workflow, #result-pane .turn-notices')) {
    panel.replaceChildren();
  }
  document.getElementById('spot-active-bonds-card').style.display = 'none';
  document.getElementById('spot-active-bonds-grid').innerHTML = '';
  document.getElementById('spot-turn-indicator').textContent = '';
  document.getElementById('res-inquiry-id').textContent = '—';
  document.getElementById('res-intent-cn').textContent = '等待输入';
  document.getElementById('res-bond-name').textContent = '—';
  document.getElementById('res-our-dir').innerHTML = '—';
  document.getElementById('res-bid-price').textContent = '—';
  document.getElementById('res-bid-vol').textContent = '量 (Bid Vol)：—';
  document.getElementById('res-ofr-price').textContent = '—';
  document.getElementById('res-ofr-vol').textContent = '量 (Ofr Vol)：—';
  document.getElementById('box-bid').classList.remove('highlighted');
  document.getElementById('box-ofr').classList.remove('highlighted');
  document.getElementById('flag-bid').innerHTML = '';
  document.getElementById('flag-ofr').innerHTML = '';
  document.getElementById('res-hl-banner').style.display = 'none';
  document.getElementById('res-quebee-flags').innerHTML = '';
  document.getElementById('res-attr-reason').textContent = '';
  const spotBadge = document.getElementById('deal-status-badge');
  spotBadge.className = 'status-badge';
  spotBadge.textContent = '未成交 / 等待输入';
  document.getElementById('deal-detail-card').style.display = 'none';
  document.getElementById('spot-deals-list').innerHTML = '';
  if (document.getElementById('spot-risk-card')) document.getElementById('spot-risk-card').style.display = 'none';
  if (document.getElementById('spot-biz-card')) document.getElementById('spot-biz-card').style.display = 'none';
  document.getElementById('shorthand-amend-card').style.display = 'none';
  document.getElementById('batch-quotes-card').style.display = 'none';
  document.getElementById('spot-es-entities-card').style.display = 'none';
  document.getElementById('cnt-current').textContent = '0';
  if (deliveryTab === 'current') renderCurrentDeliveries([]);
  else renderSpotMqStreamPanel();

  document.getElementById('mm-turn-indicator').textContent = '';
  const mmBadge = document.getElementById('mm-status-badge');
  mmBadge.className = 'status-badge';
  mmBadge.textContent = '等待输入';
  document.getElementById('mm-inquiry-id').textContent = '—';
  document.getElementById('mm-intent-cn').textContent = '等待输入';
  document.getElementById('mm-repo-dir').textContent = '—';
  document.getElementById('mm-accounts').textContent = '—';
  document.getElementById('mm-tenor').textContent = '—';
  document.getElementById('mm-tenor-sub').textContent = '标准期限归一';
  document.getElementById('mm-rate').textContent = '—';
  document.getElementById('mm-rate-sub').textContent = '协商/匹配利率';
  document.getElementById('mm-amount').textContent = '—';
  document.getElementById('mm-amount-sub').textContent = '折算标准万元';
  document.getElementById('mm-collateral-req').textContent = '—';
  document.getElementById('mm-missing-hint').textContent = '—';
  document.getElementById('mm-inquiries-wrap').style.display = 'none';
  document.getElementById('mm-inquiries-tbody').replaceChildren();
  document.getElementById('btn-focus-all-money').onclick = null;
  document.getElementById('mm-inquiry-source').textContent = '';
  document.getElementById('mm-inquiry-title').textContent = '本轮资金解析';
  document.getElementById('mm-intent-label').textContent = '当前意图';
  document.getElementById('mm-biz-tbody').replaceChildren();
  if (document.getElementById('mm-risk-card')) document.getElementById('mm-risk-card').style.display = 'none';
  if (document.getElementById('mm-deal-card')) document.getElementById('mm-deal-card').style.display = 'none';
  if (document.getElementById('mm-biz-card')) document.getElementById('mm-biz-card').style.display = 'none';
  document.getElementById('mm-repo-deals-card').style.display = 'none';
  document.getElementById('mm-repo-deals-list').innerHTML = '';
  document.getElementById('mm-amend-card').style.display = 'none';
  document.getElementById('mm-collateral-card').style.display = 'none';
  document.getElementById('mm-collateral-party-banner').innerHTML = '';
  document.getElementById('mm-es-entities-card').style.display = 'none';
  document.getElementById('mm-quotes-card').style.display = 'none';
  renderMoneyMqStreamPanel(null);
}

function renderCorpusEsEntitiesCard(esObj, cardId, metaId, tbodyId) {
  const card = document.getElementById(cardId);
  if (!card) return;
  const items = (esObj && esObj.items) || [];
  if (!items.length) {
    card.style.display = 'none';
    return;
  }
  card.style.display = 'flex';
  document.getElementById(metaId).textContent = `${esObj.driver || 'es'} · 识别 ${items.length} 项 (${esObj.elapsed_ms || 0}ms)`;
  document.getElementById(tbodyId).innerHTML = items.map((it) => {
    const isNameHit = it.matched_on === 'name';
    const isAliasHit = it.matched_on === 'alias';
    const isCodeHit = it.matched_on === 'code';
    const stageShort = String(it.match_stage_label || '').replace(/匹配|容错|代码/g, '').trim() || it.match_stage || '';
    const pkSub = it.primary_key && it.primary_key !== it.code
      ? `<br><span style="font-size:10px;color:#93C5FD;">PK: ${escapeHtml(it.primary_key)}</span>`
      : '';
    return `
      <tr>
        <td><span style="color:#E2E8F0;font-weight:600;">${escapeHtml(it.role_label || '实体')}</span><br><span class="mono" style="font-size:10.5px;color:var(--text-muted);">原文: ${escapeHtml(it.raw_mention || '')}</span></td>
        <td style="white-space:nowrap;"><span class="ent-badge ${escapeHtml(it.entity_type)}">${escapeHtml(it.entity_type_label)}</span></td>
        <td style="white-space:nowrap;"><span class="mini-badge">${escapeHtml(it.matched_field_label)}${stageShort ? ' · ' + escapeHtml(stageShort) : ''}</span></td>
        <td><span class="${isNameHit ? 'matched-val-hl' : ''}">${escapeHtml(it.full_name || '—')}</span></td>
        <td><span class="${isAliasHit ? 'matched-val-hl' : ''}">${escapeHtml(it.short_name || '—')}</span></td>
        <td class="mono" style="white-space:nowrap;"><span class="${isCodeHit ? 'matched-val-hl' : ''}">${escapeHtml(it.code || '—')}</span>${pkSub}</td>
      </tr>
    `;
  }).join('');
}

function renderTurnNotices(turn, prefix, root) {
  const box = root.getElementById(prefix + '-notices');
  if (!box) return;
  box.replaceChildren();
  // 只展示所选消息的工作流提示，不跟随下方询价卡片切换历史轮次。
  const result = turn.engine_result;
  const ignored = result?.message_analysis?.ignored_reason || turn.ui_view?.ignored_reason;
  if (ignored) {
    const reasons = {MEDIA_CAPTION:'图片附件文案', WITHDRAWN_COPY:'撤回消息', CD_CALENDAR:'存单到期日历',
      MARKET_REVIEW:'市场资讯', MARKET_SCREEN:'对手制式行情', PUBLIC_OPERATIONS:'公开市场统计', PROMOTION:'推广信息'};
    const copies = result?.message_analysis?.withdrawn_receipt_count;
    if (ignored === 'WITHDRAWN_COPY' && copies) {
      box.textContent = '成交单已撤回 · ' + copies + ' 笔。仅显示原消息意图，未建单、未核量。';
      return;
    }
    box.textContent = '已忽略 · ' + (reasons[ignored] || '非业务信息') + '。原文保留，本轮未生成业务记录。';
    return;
  }
  const question = turn.ui_view?.deal_product_question;
  if (question) {
    const cue = root.createElement ? root.createElement('div') : document.createElement('div');
    cue.textContent = '等待确认' + (question.field === 'counterparty_account_raw' ? '对方产品' : '本方产品') +
      ' · 成交编号 ' + question.deal_id;
    box.appendChild(cue);
  }
  const pending = (result?.processing_status ?? turn.ui_view?.processing_status) === 'needs_clarification';
  const issues = result?.issues ?? turn.ui_view?.issues;
  const labels = {
    AMBIGUOUS_BATCH_TARGET: '批量消息的目标不唯一',
    AMBIGUOUS_INQUIRY_TARGET: '询价目标不唯一',
    COLLATERAL_APPROVAL_WITHOUT_EVIDENCE: '缺少确认押品的依据',
    COLLATERAL_BOND_AMBIGUOUS: '押品券种不明确',
    COLLATERAL_REPLY_TARGET_UNRESOLVED: '未确定押品回复对象',
    DEAL_AMEND_CONFLICT: '成交修改与原单冲突',
    DEAL_AMEND_TARGET_CONFLICT: '成交修改目标有冲突',
    DEAL_VOLUME_CONFLICT: '成交量有冲突',
    IMAGE_ORIGINAL_MISSING: '缺少原图',
    IMAGE_SKIPPED: '已跳过图片',
    OUR_DIRECTION_CONFLICT: '本方方向有冲突',
    TARGET_AMBIGUOUS: '目标不唯一',
    UNASSIGNED_ACCOUNT: '产品户归属未确定',
    UNBOUND_MARKET_RATE: '行情利率未关联',
    UNCONFIRMED_RATE_SHORTHAND: '利率简写待确认',
    UNSUPPORTED_MONEY_TERM: '暂不支持该资金期限',
  };
  const seen = new Set();
  const lines = [];
  const text = value => typeof value === 'string' ? value.trim() : '';
  for (const item of Array.isArray(issues) ? issues : []) {
    const reason = text(item?.reason) || text(item);
    const code = text(item?.code);
    if (!code && !reason) continue;
    const target = text(item?.target_ref) || text(item?.deal_id) || text(item?.inquiry_id) || text(item?.quote_id);
    const field = text(item?.field);
    const key = JSON.stringify([target, field, code, reason]);
    if (seen.has(key)) continue;
    seen.add(key);
    const line = document.createElement('div');
    const description = reason || text(labels[code]);
    line.textContent = [description, target && '关联 ' + target, field && '字段 ' + field, code].filter(Boolean).join(' · ');
    lines.push(line);
  }
  if (!pending && !lines.length) return;
  const title = document.createElement('strong');
  title.textContent = pending ? '本轮待澄清' : '本轮提示';
  box.append(title, ...lines);
}

function renderConversationChange(turn, prefix, root) {
  const anchor = root.getElementById(prefix + '-workflow');
  const id = prefix + '-conversation-change';
  root.getElementById(id)?.remove();
  const delta = turn?.engine_result?.message_analysis?.context_delta;
  if (!anchor?.parentElement || !delta || !Array.isArray(delta.objects)) return;
  const labels = { quote:'行情', inquiry:'询价', deal:'成交', collateral:'验券', reference:'参考资料' };
  const fields = {
    bond_name:'券名', bond_code:'券码', our_direction:'本方方向', volume_wan:'量（万）',
    filled_volume_wan:'已成交量（万）', counter_volume_wan:'对手量（万）',
    yield_pct:'收益率（%）', net_price:'净价', full_price:'全价', counter_yield_pct:'对手收益率（%）',
    our_account_raw:'本方产品', counterparty_account_raw:'对手产品', settlement_raw:'清算',
    exercise_flag:'行权', tenor:'期限', funding_direction:'资金方向', rate_pct:'利率（%）',
    amount_wan:'本金（万）', bid_volume_wan:'买量（万）', ofr_volume_wan:'卖量（万）',
    bid_yield_pct:'买价（%）', ofr_yield_pct:'卖价（%）', status:'状态'
  };
  const panel = document.createElement('details');
  panel.id = id;
  panel.style.cssText = 'padding:9px 13px;border:1px solid rgba(119,198,214,.28);border-radius:10px;line-height:1.7;font-size:13px;overflow-wrap:anywhere';
  const summary = document.createElement('summary');
  const focus = delta.focus || {};
  const stage = labels[focus.stage] || '未定';
  const changed = new Set(delta.objects.map(row => row.id)).size;
  summary.style.cssText = 'cursor:pointer;color:#87dfd3;font-weight:600';
  summary.textContent = '本轮变化 · ' + (changed ? changed+' 个对象' : '无业务写入') + '　当前阶段 · ' + stage;
  panel.appendChild(summary);
  function append(text, detail) {
    const line = document.createElement('div');
    if (detail) line.style.cssText = 'padding-left:12px;opacity:.84';
    else line.style.marginTop = '5px';
    line.textContent = text;
    panel.appendChild(line);
  }
  if (Array.isArray(focus.ids) && focus.ids.length) append('当前对象　' + focus.ids.join('、'));
  for (const row of delta.objects) {
    const versions = row.previous_version == null ? 'v' + row.version : 'v' + row.previous_version + ' → v' + row.version;
    append((labels[row.kind] || '记录') + '　' + row.id + '　' + versions);
    if (row.root_quote_key) append('报价关联　'+row.root_quote_key, true);
    for (const [field, pair] of Object.entries(row.values || {})) {
      if (!Object.prototype.hasOwnProperty.call(fields,field) || !Array.isArray(pair)) continue;
      append(fields[field]+'　'+(pair[0] ?? '—')+' → '+(pair[1] ?? '—'), true);
    }
  }
  const parts = Array.isArray(delta.segments) ? delta.segments : [];
  const actionName = { quote:'报价', inquiry:'询价', take:'承接', ticket:'回单', amend:'修改',
    cancel:'撤销', collateral:'验券', keep:'明确不改', hold:'明确不改', ack:'应答', other:'附句',
    volume_wan:'改量', settlement_raw:'改清算', update:'更新' };
  const outcome = { applied:'已生效', unchanged:'未变动', review:'待核对' };
  for (const part of parts) {
    if (parts.length < 2 && part.action !== 'keep') continue;
    const title = actionName[part.action] || '业务动作';
    const ids = Array.isArray(part.target_ids) ? part.target_ids.join('、') : '';
    const position = '第 ' + part.segment_id + ' 句';
    append([position, title, outcome[part.status], ids].filter(Boolean).join('　'));
  }
  panel.open = (delta.objects.some(row => Object.keys(row.values || {}).length > 0)
    || parts.some(p => p.status && parts.length > 1)) && changed <= 4 && parts.length <= 5;
  anchor.after(panel);
}

function renderTurnResult(turn) {
  if (!turn) return;
  const prefix = turn.domain === 'money_market' ? 'mm' : 'spot';
  renderTurnNotices(turn, prefix, document);
  renderConversationChange(turn, prefix, document);
  const evidence = document.getElementById(prefix + '-workflow');
  if (evidence) evidence.textContent = [
    turn.workflow_id && '工作流编号 ' + turn.workflow_id,
    turn.workflow_run_id && '运行号 ' + turn.workflow_run_id,
  ].filter(Boolean).join(' · ');
  if (turn.domain === 'money_market') {
    renderMoneyTurnResult(turn);
  } else {
    renderSpotTurnResult(turn);
  }
}

function buildQuebeeChipsHtml(item) {
  if (!item) return '';
  const chips = [];
  const bStar = item.bid_bargain_flag || '0';
  const oStar = item.ofr_bargain_flag || '0';
  const gStar = item.bargain_flag || '0';
  if (bStar !== '0' || oStar !== '0') {
    if (bStar !== '0') chips.push(`<span class="quebee-chip star">Bid${bStar === '2' ? '★★请示' : '★可议'}</span>`);
    if (oStar !== '0') chips.push(`<span class="quebee-chip star">Ofr${oStar === '2' ? '★★请示' : '★可议'}</span>`);
  } else if (gStar === '1') {
    chips.push(`<span class="quebee-chip star">★ 星标可议</span>`);
  } else if (gStar === '2') {
    chips.push(`<span class="quebee-chip star">★★ 双星请示</span>`);
  }

  const bDiv = item.bid_quote_divided_flag === 'Y';
  const oDiv = item.ofr_quote_divided_flag === 'Y';
  if (bDiv || oDiv) {
    chips.push(`<span class="quebee-chip div">${bDiv && oDiv ? '双边P可拆' : (bDiv ? 'Bid·P可拆' : 'Ofr·P可拆')}</span>`);
  } else if (item.quote_divided_flag === 'Y') {
    chips.push(`<span class="quebee-chip div">P 量可拆分</span>`);
  }

  if (item.oco_flag === '1') chips.push(`<span class="quebee-chip oco">OCO 二选一</span>`);
  else if (item.oco_flag === '2') chips.push(`<span class="quebee-chip oco">📦 打包成交</span>`);

  if (item.private_quote === 'Y') chips.push(`<span class="quebee-chip dark">🔒 暗盘</span>`);

  if (item.yield_type === 'EXERCISE' || item.exercise_flag === '行权') {
    chips.push(`<span class="quebee-chip exer">⚡ 行权 EXERCISE</span>`);
  } else if (item.yield_type === 'MATURITY') {
    chips.push(`<span class="quebee-chip">到期 MATURITY</span>`);
  }

  if (item.price_type === '1') chips.push(`<span class="quebee-chip">净价</span>`);
  else if (item.price_type === '2') chips.push(`<span class="quebee-chip">全价</span>`);
  else if (item.price_type === '4') chips.push(`<span class="quebee-chip">利差</span>`);

  const compId = String(item.on_behalf_of_comp_id || '');
  if (compId && BROKER_COMP_NAMES[compId]) {
    chips.push(`<span class="quebee-chip">${escapeHtml(BROKER_COMP_NAMES[compId])}</span>`);
  }
  return chips.join('');
}

function collectSpotActiveBondsForTurn(turn) {
  const v = turn.ui_view || {};
  // 使用所选消息的对象快照，不能按券名聚合整段会话的价量。
  const entries = [];
  const key = r => quoteBondKey(r) || r.inquiry_id;
  for (const item of v.active_inquiries || []) {
    const done = ['filled', 'withdrawn', 'expired', 'cancelled'].includes(item.status);
    const stage = {filled:'已成交', partial_filled:'部分成交', matched:'已达成待成交',
      cancelled:'已撤单', withdrawn:'已撤回', expired:'已过期'}[item.status] || '询价中';
    entries.push({...item, bond_key:key(item), step_idx:done ? 3 : 2, stage_label:stage,
      group:item.is_current_turn ? 0 : done ? 2 : 1});
  }
  for (const quote of v.batch_quotes || []) {
    if (!quote.quote_id || entries.some(i => i.is_current_turn && (i.related_quote_ids || []).includes(quote.quote_id))) continue;
    entries.push({...quote, bond_key:key(quote), inquiry_id:quote.quote_id, step_idx:1, group:0,
      stage_label:'市场报价', our_direction_cn:quote.quote_side ? quote.quote_side.toUpperCase() + ' 盘口' : ''});
  }
  return entries.filter(item => item.bond_key).sort((a,b) => a.group - b.group);
}

function renderSpotActiveBondsCard(activeBonds) {
  const card = document.getElementById('spot-active-bonds-card');
  const grid = document.getElementById('spot-active-bonds-grid');
  const cntEl = document.getElementById('spot-active-bonds-count');
  if (!card || !grid) return;

  if (!activeBonds.length) {
    card.style.display = 'none';
    grid.innerHTML = '';
    return;
  }
  card.style.display = 'flex';
  cntEl.textContent = `${activeBonds.length} 只`;
  const resetBtn = document.getElementById('btn-focus-all-bonds');
  if (resetBtn) {
    resetBtn.classList.toggle('active', !focusedBondKey);
    resetBtn.textContent = focusedBondKey ? `全部在聊（取消聚焦 ${focusedBondKey}）` : '全部在聊';
  }

  grid.innerHTML = activeBonds.map((b, idx) => {
    const isFocused = focusedBondKey === b.bond_key && (!focusedQuoteId || focusedQuoteId === b.inquiry_id);
    const group = ['本轮涉及的记录', '同会话其他询价', '已结询价'][b.group];
    const heading = !idx || activeBonds[idx-1].group !== b.group
      ? '<div style="grid-column:1/-1;color:#BFDBFE">' + group + '</div>' : '';
    const isDone = b.step_idx >= 3 || b.status === 'filled';
    const cardPrice = (side) => {
      if (b.stage_label === '市场报价') return quoteSidePrice(b, side);
      const rate = b[side + '_yield_pct'];
      if (rate != null) return rate + '%';
      return b.net_price != null && b.our_direction === side ? b.net_price + '净' : '--';
    };
    const bidStr = cardPrice('bid');
    const ofrStr = cardPrice('ofr');
    const bidVol = b.bid_volume_wan != null ? `${b.bid_volume_wan}万` : '--';
    const ofrVol = b.ofr_volume_wan != null ? `${b.ofr_volume_wan}万` : '--';
    const badgeCls = isDone ? 'deal' : (b.status === 'cancelled' ? 'cancel' : 'quote');
    const chipsHtml = buildQuebeeChipsHtml(b);
    return `
      ${heading}<div class="rb-card${isFocused ? ' focused' : ''}${isDone ? ' deal-done' : ''}" data-bond="${escapeHtml(b.bond_key)}" data-record="${escapeHtml(b.inquiry_id || '')}" onclick="window.hxApp.selectFocusedBond(this.dataset.bond, event, this.dataset.record)">
        <div class="rb-top">
          <div>
            <div class="rb-bond-title">${escapeHtml(b.bond_name || b.bond_key)}</div>
            <div class="rb-bond-code">${escapeHtml(b.security_id || b.bond_code || '待识别券码')}${b.tenor_raw && b.tenor_raw !== '未注明' ? ' · ' + escapeHtml(b.tenor_raw) : ''}</div>
          </div>
          <span class="mini-badge ${badgeCls}">${escapeHtml(b.stage_label)}</span>
        </div>
        <div class="rb-steps">
          <span class="rb-step-node ${b.step_idx >= 1 ? (isDone ? 'done' : 'on') : ''}"><span class="rb-sdot"></span>待询价</span>
          <span class="rb-sline ${b.step_idx >= 2 ? 'on' : ''}"></span>
          <span class="rb-step-node ${b.step_idx >= 2 ? (isDone ? 'done' : 'on') : ''}"><span class="rb-sdot"></span>询价议价</span>
          <span class="rb-sline ${isDone ? 'on' : ''}"></span>
          <span class="rb-step-node ${isDone ? 'done' : ''}"><span class="rb-sdot"></span>成交完成</span>
        </div>
        <div class="rb-qgrid">
          <div class="rb-qitem"><span class="rb-qlbl">买盘 Bid / 量</span><span class="rb-qval" style="color:#6EE7B7;">${escapeHtml(bidStr)} / ${escapeHtml(bidVol)}</span></div>
          <div class="rb-qitem"><span class="rb-qlbl">卖盘 Ofr / 量</span><span class="rb-qval" style="color:#FDA4AF;">${escapeHtml(ofrStr)} / ${escapeHtml(ofrVol)}</span></div>
          <div class="rb-qitem"><span class="rb-qlbl">本方方向</span><span class="rb-qval">${escapeHtml((b.our_direction_cn || '双边/待定').slice(0, 12))}</span></div>
          <div class="rb-qitem"><span class="rb-qlbl">sendTime</span><span class="rb-qval">${escapeHtml(b.send_time_ms ? formatSendTimeMs(b.send_time_ms) : '—')}</span></div>
        </div>
        ${chipsHtml ? `<div class="quebee-flags-row">${chipsHtml}</div>` : ''}
      </div>
    `;
  }).join('');
}

function quoteBondKey(q) {
  return q.security_id || (q.bond_code ? q.bond_code + (q.market ? '.' + q.market : '') : q.bond_name || q.quote_id);
}

function quoteSidePrice(q, side, empty = '--') {
  const leg = q.market_prices?.[side];
  if (leg) {
    if (leg.risk || leg.value == null) return empty;
    const label = { N: '元净价', F: '元全价', Y: '%' }[leg.kind];
    const ref = leg.ref_yield_pct == null ? '' : '（参考收益率 ' + leg.ref_yield_pct + '%）';
    return label ? leg.value + label + ref : empty;
  }
  const rate = q[side + '_yield_pct'];
  const yuan = q[side + '_price_yuan'];
  let price = empty;
  if (rate != null) price = rate + '%';
  else if (yuan != null) price = yuan + '元';
  else if (q.quote_side === side && q.net_price != null) price = q.net_price + '元净价';
  else if (q.quote_side === side && q.full_price != null) price = q.full_price + '元全价';
  else if (side === 'ofr' && q.discount_pct != null) price = q.discount_pct + '%折';
  return price;
}

function quoteSideDisplay(q, side) {
  const price = quoteSidePrice(q, side);
  const star = q[side + '_bargain_flag'];
  const amount = q[side + '_volume_wan'] ?? '--';
  const split = q[side + '_quote_divided_flag'] === 'Y' ? 'P' : '';
  return price + (star === '2' ? '**' : star === '1' ? '*' : '') + ' / ' + amount + split;
}

function quoteTypeDisplay(q) {
  if (Object.keys(q.market_prices || {}).length) {
    return Object.entries(q.market_prices).map(([side,p])=>
      (side === 'bid' ? '买' : '卖') + (p.risk ? '价待核' : ({N:'净价',F:'全价',Y:'收益率'}[p.kind] || '未报价'))).join(' / ');
  }
  if (Object.keys(q.market_prices || {}).length) {
    return Object.entries(q.market_prices).map(([sd,d]) =>
      (sd==='bid'?'买':'卖') + (d.risk?'价待核':({N:'净价',F:'全价',Y:'收益率'}[d.kind]||'未报价'))).join(' / ');
  }
  if (q.bid_price_yuan != null || q.ofr_price_yuan != null) {
    const mixed = q.bid_yield_pct != null || q.ofr_yield_pct != null;
    return mixed ? '收益率 / 元价' : '元价（未注明净全价）';
  }
  const form = { '1': '净价', '2': '全价', '4': '利差' }[q.price_type] || '收益率';
  return (q.yield_type === 'EXERCISE' ? '行权' : '到期') + ' · ' + form;
}

function spotDealViews(turn) {
  const view = turn.ui_view;
  const deals = view.deal_list?.length ? view.deal_list : (view.deal_info ? [view.deal_info] : []);
  // 只关联本轮中成交编号唯一的业务行，不能拿另一笔或会话末态补缺。
  const byId = new Map();
  for (const row of turn.business_rows || []) {
    if (row.deal_id) byId.set(row.deal_id, byId.has(row.deal_id) ? null : row);
  }
  return deals.map(deal => {
    const row = byId.get(deal.deal_id);
    return {
      ...deal,
      our_account_raw: deal.our_account_raw || row?.our_account_raw,
      counterparty_account_raw: deal.counterparty_account_raw || row?.counterparty_account_raw,
      net_price: deal.net_price ?? row?.net_price,
      full_price: deal.full_price ?? row?.full_price,
      yield_pct: deal.yield_pct ?? row?.yield_pct,
    };
  });
}

function spotDealPrice(deal) {
  const values = [];
  if (deal.yield_pct != null) values.push('收益率 ' + deal.yield_pct + '%');
  if (deal.net_price != null) values.push('净价 ' + deal.net_price);
  if (deal.full_price != null) values.push('全价 ' + deal.full_price);
  return values.join(' / ') || deal.price_display || '—';
}

function revisionLines(v) {
  const lines = [];
  for (const receipt of v.receipt_confirmations || []) {
    const id = receipt?.original_deal_id || receipt?.deal_id;
    if (!id || receipt.status !== 'confirmed' || receipt.counts_as_deal !== false) continue;
    const f = receipt.fields || {};
    const code = String(f.bond_code || '');
    const security = code && f.market && !code.includes('.') ? code + '.' + f.market : code;
    const side = f.our_direction === 'bid' ? '本方买入' : f.our_direction === 'ofr' ? '本方卖出' : '';
    const price = spotDealPrice(f);
    const title = ['核对原成交', id, receipt.version != null && 'v' + receipt.version, '未重复核量'];
    const terms = [f.bond_name, security, side, f.exercise_flag, price !== '—' && price,
      f.volume_wan != null && f.volume_wan + ' 万'];
    const parties = [f.our_account_raw && '本方产品 ' + f.our_account_raw,
      f.counterparty_account_raw && '对方产品 ' + f.counterparty_account_raw,
      f.counterparty_name && '对手机构 ' + f.counterparty_name];
    const settlement = [...new Set([f.settlement_raw, f.clearing_time].filter(Boolean))].join(' / ');
    const refs = [settlement && '清算 ' + settlement, f.agreement_no != null && '约定号 ' + f.agreement_no];
    const info = [terms, parties, refs].map(row => row.filter(Boolean).join(' · ')).filter(Boolean);
    lines.push('<div class="amend-item deal-confirmation" style="overflow-wrap:anywhere"><strong>' +
      escapeHtml(title.filter(Boolean).join(' · ')) + '</strong>' +
      info.map(line => '<div>' + escapeHtml(line) + '</div>').join('') + '</div>');
  }
  const changes = v.deal_revisions || [];
  const labels = {our_account_raw: '本方产品', counterparty_account_raw: '对方产品',
    settlement_raw: '清算', clearing_time: '清算', volume_wan: '成交量（万）', exercise_flag: '行权类型',
    seller_raw: '卖出方', buyer_raw: '买入方', counterparty_name: '对手机构'};
  const source = {es: 'ES', raw: '原文', review: '原文 · 待核'};
  for (const change of changes) {
    const confirm = change.status === 'confirmed';
    const version = confirm ? 'v' + change.version : 'v' + change.base_version + ' → v' + change.version;
    const origin = change.source_turn ? '第 ' + change.source_turn + ' 轮' : change.source_message_id;
    const confirmed = (change.operations || []).some(op => op.field === 'our_account_raw') ? '本方产品已确认' : '确认已有修改';
    const title = [confirm ? confirmed : '修改成交', change.deal_id, version, origin && '修改来源 ' + origin,
      confirm && change.confirmation_turn && '第 ' + change.confirmation_turn + ' 轮确认'].filter(Boolean);
    const ops = (change.operations || []).map(op => {
      const meta = [source[op.match_source], op.product_id, op.score != null ? '得分 ' + op.score : '',
        op.raw_token && op.raw_token !== op.new_value ? '原文 ' + op.raw_token : ''].filter(Boolean);
      return '<div>' + escapeHtml(labels[op.field] || FIELD_LABELS_CN[op.field] || op.field || '要素') +
        '　' + escapeHtml(String(op.old_value ?? '—')) + ' → <strong style="color:#6EE7B7;">' +
        escapeHtml(String(op.new_value ?? '—')) + '</strong>' +
        (meta.length ? '<div class="inquiry-source">' + escapeHtml(meta.join(' · ')) + '</div>' : '') + '</div>';
    });
    lines.push('<div class="amend-item deal-revision"><strong>' + escapeHtml(title.join(' · ')) +
      '</strong>' + ops.join('') + '</div>');
  }
  return lines;
}

function renderSpotTurnResult(turn) {
  const v = turn.ui_view;
  const activeBonds = collectSpotActiveBondsForTurn(turn);
  renderSpotActiveBondsCard(activeBonds);

  const selectedQuote = focusedBondKey && focusedQuoteId
    ? (v.batch_quotes || []).find((q) => q.quote_id === focusedQuoteId && quoteBondKey(q) === focusedBondKey)
    : null;
  const focusedObj = selectedQuote
    ? { ...selectedQuote, inquiry_id: selectedQuote.quote_id, stage_label: '市场报价' }
    : (focusedBondKey ? activeBonds.find((b) => b.bond_key === focusedBondKey && (!focusedQuoteId || focusedQuoteId === b.inquiry_id)) : null);
  const singleQuote = !focusedObj && v.batch_quotes?.length === 1 &&
    (v.inquiry_id === v.batch_quotes[0].quote_id || v.primary_intent_cn?.startsWith('批量报价'));
  const eff = focusedObj || (singleQuote ? { ...v, ...v.batch_quotes[0], stage_label: '市场报价' } : v);

  const stClock = v.send_time_ms ? ` · sendTime ${formatSendTimeMs(v.send_time_ms)}` : '';
  document.getElementById('spot-turn-indicator').textContent = `#${turn.turn_no} · ${v.role_label}${stClock} · ${turn.execution_engine}`;
  document.getElementById('spot-engine-tag').textContent = `${turn.execution_engine} · ${v.elapsed_ms}ms`;

  let idText = (focusedObj ? focusedObj.inquiry_id : v.inquiry_id) || '—';
  if (!focusedObj && v.parent_fuzzy_inquiry_id && !idText.includes(v.parent_fuzzy_inquiry_id)) {
    idText += ` (源自模糊询盘 ${v.parent_fuzzy_inquiry_id})`;
  }
  if (focusedObj) {
    idText += ` [当前聚焦在聊债券]`;
  }
  document.getElementById('res-inquiry-id').textContent = idText;
  document.getElementById('res-intent-cn').textContent = v.intent_cn || '日常沟通';

  const bCode = eff.bond_code || '';
  const bMkt = eff.market || '';
  const codePrefix = (eff.security_id ? eff.security_id + ' ' : (bCode ? `${bCode}${bMkt ? '.' + bMkt : ''} ` : ''));
  const rawBondDisp = (codePrefix + (eff.bond_name || '')).trim();
  if (!focusedObj && v.focus_bond_entity && v.focus_bond_entity.code) {
    const fb = v.focus_bond_entity;
    const tip = `ES匹配[${fb.entity_type_label}·${fb.matched_field_label}] 全称: ${fb.full_name} | 简称: ${fb.short_name || '—'} | 代码: ${fb.code}`;
    document.getElementById('res-bond-name').innerHTML = `${escapeHtml(rawBondDisp || fb.short_name || fb.code)} <span class="ent-badge bond" title="${escapeHtml(tip)}">ES债券 · ${escapeHtml(fb.code)}</span>`;
  } else {
    document.getElementById('res-bond-name').textContent = rawBondDisp || '—';
  }

  if (eff.our_direction === 'bid') {
    document.getElementById('res-our-dir').innerHTML = `<span class="dir-pill-bid">${escapeHtml(eff.our_direction_cn || '我方买入 (收券 / Bid)')}</span>`;
  } else if (eff.our_direction === 'ofr') {
    document.getElementById('res-our-dir').innerHTML = `<span class="dir-pill-ofr">${escapeHtml(eff.our_direction_cn || '我方卖出 (出券 / Ofr)')}</span>`;
  } else {
    document.getElementById('res-our-dir').textContent = eff.our_direction_cn || '—';
  }

  const fmtSidePrice = (yieldVal, objRef, sideKey) => {
    if (objRef.stage_label === '市场报价') return quoteSidePrice(objRef, sideKey, '—');
    if (yieldVal != null) return `${yieldVal}%`;
    if (objRef.price_type === '1' && objRef.net_price != null && (!objRef.our_direction || objRef.our_direction === sideKey)) return `${objRef.net_price}净价`;
    if (objRef.price_type === '2' && objRef.full_price != null && (!objRef.our_direction || objRef.our_direction === sideKey)) return `${objRef.full_price}全价`;
    return '—';
  };
  document.getElementById('res-bid-price').textContent = fmtSidePrice(eff.bid_yield_pct, eff, 'bid');
  document.getElementById('res-bid-vol').textContent = `量 (Bid Vol)：${eff.bid_volume_wan != null ? eff.bid_volume_wan + ' 万' : '—'}`;
  document.getElementById('res-ofr-price').textContent = fmtSidePrice(eff.ofr_yield_pct, eff, 'ofr');
  document.getElementById('res-ofr-vol').textContent = `量 (Ofr Vol)：${eff.ofr_volume_wan != null ? eff.ofr_volume_wan + ' 万' : '—'}`;

  const hlBid = eff.highlighted_target_side === 'bid';
  const hlOfr = eff.highlighted_target_side === 'ofr';
  document.getElementById('box-bid').classList.toggle('highlighted', hlBid);
  document.getElementById('box-ofr').classList.toggle('highlighted', hlOfr);
  document.getElementById('flag-bid').innerHTML = hlBid
    ? `<span class="target-flag">🎯 询盘目标 Bid${eff.bid_yield_pct != null ? ': ' + escapeHtml(eff.bid_yield_pct) + '%' : ''}</span>`
    : (eff.our_direction === 'bid' && eff.bid_yield_pct != null ? `<span class="our-price-flag">我方实际 Bid</span>` : '');
  document.getElementById('flag-ofr').innerHTML = hlOfr
    ? `<span class="target-flag">🎯 询盘目标 Ofr${eff.ofr_yield_pct != null ? ': ' + escapeHtml(eff.ofr_yield_pct) + '%' : ''}</span>`
    : (eff.our_direction === 'ofr' && eff.ofr_yield_pct != null ? `<span class="our-price-flag">我方实际 Ofr</span>` : '');

  const banner = document.getElementById('res-hl-banner');
  if (v.highlighted_note_cn && !focusedObj) {
    banner.style.display = 'block';
    banner.textContent = '🎯 ' + v.highlighted_note_cn;
  } else {
    banner.style.display = 'none';
  }

  const flagSource = focusedObj || (v.active_inquiries || []).find(i => i.inquiry_id === v.inquiry_id) ||
    (v.batch_quotes || []).find(q => q.quote_id === v.inquiry_id) || v;
  document.getElementById('res-quebee-flags').innerHTML = buildQuebeeChipsHtml(flagSource);

  const extraNotes = [];
  if (eff.our_direction_source === 'default_bid') extraNotes.push('方向未明示，默认本方买入');
  if (eff.counter_market_text) extraNotes.push(eff.counter_market_text + ' · 来源 ' + eff.counter_market_quote_id);
  if (eff.price_reference_message_id) extraNotes.push('本方点价依据 ' + eff.price_reference_message_id);
  if (v.attribution_reason) extraNotes.push(`上下文归属：[${v.attribution_level}] ${v.attribution_reason}`);
  if (eff.exercise_flag) extraNotes.push(`行权/到期：${eff.exercise_flag}`);
  if (eff.our_account_raw) extraNotes.push(`本方产品户：${eff.our_account_raw}`);
  if (eff.delivery_date_cn) {
    const dtDetail = [eff.delivery_date, eff.settlement_raw].filter(Boolean).join(' / ');
    extraNotes.push(`交割日期：${eff.delivery_date_cn}${dtDetail ? ' (' + dtDetail + ')' : ''}`);
  } else if (eff.settlement_raw) {
    extraNotes.push(`清算交割：${eff.settlement_raw}`);
  }
  document.getElementById('res-attr-reason').textContent = extraNotes.join(' ｜ ');

  const badge = document.getElementById('deal-status-badge');
  const dealCard = document.getElementById('deal-detail-card');
  const rawDeals = spotDealViews(turn);
  const dealsToShow = focusedBondKey
    ? rawDeals.filter((d) => (d.security_id || d.bond_code || d.bond_name) === focusedBondKey || d.bond_name === focusedBondKey)
    : rawDeals;

  if (v.is_deal && rawDeals.length) {
    badge.className = 'status-badge done';
    badge.textContent = rawDeals.length > 1 ? `✅ 已识别 ${rawDeals.length} 笔成交 DONE` : '✅ 已识别成交 DONE';
    dealCard.style.display = 'flex';
    const dLast = dealsToShow[dealsToShow.length - 1] || rawDeals[rawDeals.length - 1];
    document.getElementById('deal-stage-label').textContent =
      rawDeals.length > 1 ? `共 ${rawDeals.length} 笔成交 · ${dLast.confirmation_stage_cn}` : `${dLast.deal_id} · ${dLast.confirmation_stage_cn}`;
    document.getElementById('deal-headline').textContent =
      `${dLast.security_id || dLast.bond_code || ''} ${dLast.bond_name || ''} ｜ 价格: ${spotDealPrice(dLast)} ｜ 量: ${fmtNum(dLast.volume_wan, ' 万元')}`;
    document.getElementById('deal-tenor').textContent = dLast.remaining_tenor || '未注明';
    document.getElementById('deal-exercise').textContent = dLast.is_exercise_cn || dLast.exercise_flag || '—';
    document.getElementById('deal-dir').textContent = dLast.our_direction_cn || '—';
    document.getElementById('deal-cp').textContent = dLast.counterparty || '—';
    document.getElementById('deal-clearing').textContent = dLast.clearing_time || '—';

    const effDeals = dealsToShow.length ? dealsToShow : rawDeals;
    document.getElementById('spot-deals-list').innerHTML = effDeals.map((d, dIdx) => {
      const cpEnt = d.counterparty_entity;
      const cpBadge = cpEnt
        ? ` <span class="ent-badge institution" title="${escapeHtml(cpEnt.full_name + ' | ' + cpEnt.code)}">${escapeHtml(cpEnt.short_name || cpEnt.full_name)} · ${escapeHtml(cpEnt.code)}</span>`
        : '';
      const clearDisp = d.delivery_date_cn
        ? `${d.clearing_time || ''} (${d.delivery_date_cn}${d.settl_date ? ' · ' + d.settl_date : ''})`
        : ([d.clearing_time, d.settl_date].filter(Boolean).join(' · ') || '—');
      const exDisp = d.is_exercise_cn || d.exercise_flag || '—';
      const dirHtml = d.our_direction === 'bid'
        ? `<span class="dir-pill-bid">${escapeHtml(d.our_direction_cn || '我方买入')}</span>`
        : d.our_direction === 'ofr' ? `<span class="dir-pill-ofr">${escapeHtml(d.our_direction_cn || '我方卖出')}</span>`
        : escapeHtml(d.our_direction_cn || '—');
      return `
        <div class="spot-deal-item">
          <div class="spot-deal-head">
            <strong style="font-size:13px;color:#ECFDF5;">第 ${dIdx + 1} 笔成交 · ${escapeHtml(d.bond_name || '现券')} <span class="mono" style="color:#93C5FD;">${escapeHtml(d.security_id || d.bond_code || '')}</span></strong>
            <span class="mini-badge deal mono">${escapeHtml([d.deal_id, d.version != null ? 'v' + d.version : '', d.confirmation_stage_cn || d.status].filter(Boolean).join(' · '))}</span>
          </div>
          <div class="deal-core-grid">
            <div class="deal-core-cell"><div class="meta-box-label">1. 债券 (简称 / 代码)</div><div class="meta-box-value">${escapeHtml(d.bond_name || '—')} <span class="mono" style="color:#93C5FD;font-size:11.5px;">${escapeHtml(d.security_id || d.bond_code || '')}</span></div></div>
            <div class="deal-core-cell"><div class="meta-box-label">2. 剩余期限</div><div class="meta-box-value mono">${escapeHtml(d.remaining_tenor || '未注明')}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">3. 本方交易方向</div><div class="meta-box-value">${dirHtml}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">4. 收益率 / 净价 / 全价</div><div class="meta-box-value mono" style="color:#FDE68A;">${escapeHtml(spotDealPrice(d))}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">5. 是否行权</div><div class="meta-box-value">${escapeHtml(exDisp)}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">6. 成交量</div><div class="meta-box-value mono" style="color:#6EE7B7;">${escapeHtml(fmtNum(d.volume_wan, ' 万元'))}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">7. 清算速度</div><div class="meta-box-value mono">${escapeHtml(clearDisp)}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">8. 交易对手</div><div class="meta-box-value">${escapeHtml(d.counterparty || '—')}${cpBadge}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">9. 本方产品</div><div class="meta-box-value">${escapeHtml(d.our_account_raw || '—')}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">10. 对方产品</div><div class="meta-box-value">${escapeHtml(d.counterparty_account_raw || '—')}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">11. 询价编号</div><div class="meta-box-value mono">${escapeHtml(d.inquiry_id || '—')}</div></div>
            <div class="deal-core-cell"><div class="meta-box-label">12. 清算日期</div><div class="meta-box-value mono">${escapeHtml(d.settl_date || d.delivery_date || d.delivery_date_cn || '—')}</div></div>
          </div>
        </div>
      `;
    }).join('');
  } else if (v.is_match_pending) {
    badge.className = 'status-badge pending';
    badge.textContent = '⏳ 意向拍板（待 Done/成交单）';
    dealCard.style.display = 'none';
  } else {
    badge.className = 'status-badge';
    badge.textContent = '未成交';
    dealCard.style.display = 'none';
  }

  if (v.deal_revision_label || v.ignored_reason) {
    badge.className = v.deal_revision_label ? 'status-badge done' : 'status-badge';
    badge.textContent = v.deal_revision_label || '已忽略';
  }
  const saCard = document.getElementById('shorthand-amend-card');
  const saLines = revisionLines(v);
  (v.shorthands || []).forEach((s) => {
    saLines.push(`<div class="amend-item">🎯 <strong>[非标数字还原]</strong> <code class="mono">${escapeHtml(s.raw_token)}</code> → <strong style="color:#FCD34D;">${escapeHtml(s.resolved_value)}${escapeHtml(s.unit || '')}</strong>（${escapeHtml(s.explanation || '')}）</div>`);
  });
  (v.amendments || []).forEach((am) => {
    if (am.deal_id && (v.deal_revisions || []).some(item => item.deal_id === am.deal_id && item.version === am.version)) return;
    (am.operations || []).forEach((op) => {
      const fldCn = FIELD_LABELS_CN[op.field] || op.field;
      saLines.push(`<div class="amend-item">🔄 <strong>[要素修改 v${escapeHtml(am.version)}]</strong> ${escapeHtml(fldCn)}：${escapeHtml(fmtNum(op.old_value))} → <strong style="color:#6EE7B7;">${escapeHtml(fmtNum(op.new_value))}${escapeHtml(op.unit || '')}</strong>${op.delta != null ? ' (变动 ' + (op.delta > 0 ? '+' : '') + escapeHtml(op.delta) + escapeHtml(op.delta_unit || '') + ')' : ''}</div>`);
    });
  });
  if (saLines.length) {
    saCard.style.display = 'flex';
    document.getElementById('shorthand-amend-body').innerHTML = saLines.join('');
  } else {
    saCard.style.display = 'none';
  }

  const bqCard = document.getElementById('batch-quotes-card');
  let quoteRows = [];
  if (v.batch_quotes && v.batch_quotes.length) {
    quoteRows = v.batch_quotes.map((q, i) => ({
      idx: q.item_no || (i + 1),
      id: q.quote_id,
      bond_key: quoteBondKey(q),
      security_id: q.security_id || (q.bond_code ? `${q.bond_code}${q.market ? '.' + q.market : ''}` : ''),
      bond_name: q.bond_name || '—',
      tenor: q.tenor_raw || '—',
      dir_label: q.quote_side === 'bilateral' ? '双边报价' : (q.quote_side ? q.quote_side.toUpperCase() : '行情'),
      bid_disp: quoteSideDisplay(q, 'bid'),
      ofr_disp: quoteSideDisplay(q, 'ofr'),
      type_disp: quoteTypeDisplay(q),
      chips_html: buildQuebeeChipsHtml(q),
      val_clear: [q.valuation_cnbd != null ? `估值:${q.valuation_cnbd}` : '', q.clear_speed || q.settlement_raw || '', q.rating_raw || ''].filter(Boolean).join(' · ') || '—',
    }));
  }

  if (quoteRows.length) {
    bqCard.style.display = 'flex';
    document.getElementById('batch-quotes-count').textContent = `共识别 ${quoteRows.length} 只债券报价（点击行可聚焦切换）`;
    document.getElementById('batch-quotes-tbody').innerHTML = quoteRows.map((r) => {
      const isRowFocused = focusedBondKey && focusedBondKey === r.bond_key && (!focusedQuoteId || r.id === focusedQuoteId);
      return `
        <tr style="cursor:pointer;${isRowFocused ? 'background:rgba(37,99,235,0.22);' : ''}" data-bond="${escapeHtml(r.bond_key)}" data-quote="${escapeHtml(r.id || '')}" onclick="window.hxApp.selectFocusedBond(this.dataset.bond, event, this.dataset.quote)">
          <td class="mono">${escapeHtml(r.idx)}</td>
          <td><strong>${escapeHtml(r.bond_name)}</strong><br><span class="mono" style="font-size:11px;color:#93C5FD;">${escapeHtml(r.security_id || r.id)}</span></td>
          <td class="mono">${escapeHtml(r.tenor)}</td>
          <td>${escapeHtml(r.dir_label)}</td>
          <td class="mono" style="color:#6EE7B7;">${escapeHtml(r.bid_disp)}</td>
          <td class="mono" style="color:#FDA4AF;">${escapeHtml(r.ofr_disp)}</td>
          <td class="mono">${escapeHtml(r.type_disp)}</td>
          <td><div class="quebee-flags-row">${r.chips_html || '—'}</div></td>
          <td class="mono" style="font-size:11px;">${escapeHtml(r.val_clear)}</td>
        </tr>
      `;
    }).join('');
  } else {
    bqCard.style.display = 'none';
  }

  renderRiskFlagsCard(turn, 'spot-risk-card', 'spot-risk-count', 'spot-risk-body');
  renderSpotBusinessCard(turn);
  renderCorpusEsEntitiesCard(v.es_entities, 'spot-es-entities-card', 'spot-es-entities-meta', 'spot-es-entities-tbody');

  const dlvs = turn.downstream_deliveries || [];
  document.getElementById('cnt-current').textContent = dlvs.length;
  if (deliveryTab === 'mq_ws') {
    renderSpotMqStreamPanel();
  } else if (deliveryTab === 'current') {
    renderCurrentDeliveries(dlvs);
  }
}

function renderFuzzyPartyBoxHtml(roleTitle, rawText, entObj, emptyFallback = '未提及') {
  if (!rawText && !entObj) {
    return `
      <div class="repo-party-box" style="opacity:0.72;">
        <div class="repo-party-lbl">${escapeHtml(roleTitle)}</div>
        <div class="repo-party-main" style="color:var(--text-muted);font-weight:500;">${escapeHtml(emptyFallback)}</div>
      </div>
    `;
  }
  const dispRaw = rawText || (entObj && (entObj.short_name || entObj.full_name)) || emptyFallback;
  const badgeHtml = entObj
    ? `<span class="ent-badge ${escapeHtml(entObj.entity_type)}">${escapeHtml(entObj.entity_type_label || ES_TYPE_NAMES_CN[entObj.entity_type] || entObj.entity_type)} · ${escapeHtml(entObj.code)}</span>`
    : `<span class="mini-badge">原文提取</span>`;
  const pkNote = entObj && entObj.primary_key ? ` ｜ 主键: ${escapeHtml(entObj.primary_key)}` : '';
  const subHtml = entObj
    ? `<div class="repo-party-sub">标准全称：<strong>${escapeHtml(entObj.full_name)}</strong>${entObj.short_name ? ' ｜ 简称：' + escapeHtml(entObj.short_name) : ''}${pkNote}${entObj.match_stage_label ? ' (' + escapeHtml(entObj.match_stage_label) + ')' : ''}</div>`
    : '';
  return `
    <div class="repo-party-box">
      <div class="repo-party-lbl">${escapeHtml(roleTitle)}</div>
      <div class="repo-party-main"><span>${escapeHtml(dispRaw)}</span>${badgeHtml}</div>
      ${subHtml}
    </div>
  `;
}

function renderMoneyTurnResult(turn) {
  const items = (turn.ui_view.money_inquiries || []).filter(Boolean);
  const box = document.getElementById('mm-inquiries-tbody');
  const reset = document.getElementById('btn-focus-all-money');
  document.getElementById('mm-inquiries-wrap').style.display = items.length ? 'block' : 'none';
  document.getElementById('mm-inquiries-count').textContent = items.length + ' 笔';
  const counts = new Map();
  for (const item of items) counts.set(item.inquiry_id, (counts.get(item.inquiry_id) || 0) + 1);
  box.innerHTML = items.map(item => {
    const id = item.inquiry_id;
    const selectable = id && counts.get(id) === 1;
    const status = item.status === 'confirmed' ? 'deal' : (item.status === 'cancelled' ? 'cancel' : 'quote');
    return `
      <tr data-inquiry-id="${escapeHtml(id)}">
        <td class="mono">${escapeHtml(item.seq_no)}</td>
        <td><button type="button" class="mm-inquiry-link mono" aria-pressed="false" aria-controls="mm-inquiry-detail mm-biz-card"
                    ${selectable ? '' : 'disabled'}>${escapeHtml(id || '未提供编号')}</button>
          <span class="mm-version">${item.version != null ? 'v' + escapeHtml(item.version) : ''}</span></td>
        <td data-label="方向">${escapeHtml(item.huaxia_repo_direction || item.funding_direction || '—')}</td>
        <td data-label="期限" class="mono">${escapeHtml(item.tenor || (item.tenor_options || []).join('/') || '—')}</td>
        <td data-label="利率" class="mono">${item.rate_pct != null ? escapeHtml(item.rate_pct) + '%' : '—'}</td>
        <td data-label="金额(万)" class="mono">${escapeHtml(item.amount_wan ?? '—')}</td>
        <td data-label="账户">${escapeHtml([item.our_account_raw, item.counterparty_account_raw].filter(Boolean).join(' → ') || '—')}</td>
        <td data-label="清算" class="mono">${escapeHtml(moneySettlement(item) || '—')}</td>
        <td><span class="mini-badge ${status}">${escapeHtml(item.status_cn || item.inquiry_status_cn || '—')}</span></td>
      </tr>`;
  }).join('');

  function show(id) {
    // 上一轮的控件在异步刷新或切换会话后不能再改写当前面板；加载更早历史前插轮次后须按实时下标重算。
    const liveIdx = selectedTurnIdx >= 0 && sessionTurns[selectedTurnIdx] === turn
      ? selectedTurnIdx
      : sessionTurns.indexOf(turn);
    if (liveIdx < 0 || liveIdx !== selectedTurnIdx || currentDomain !== turn.domain ||
        document.getElementById('session-id').value.trim() !== turn.session_id) return;
    const focused = id ? projectMoneyInquiry(sessionTurns, liveIdx, id) : null;
    const selected = focused?.ui_view;
    for (const row of box.rows) {
      const active = Boolean(selected && row.dataset.inquiryId === selected.inquiry_id);
      row.classList.toggle('focused', active);
      row.querySelector('button').setAttribute('aria-pressed', String(active));
    }
    reset.disabled = !selected;
    document.getElementById('mm-inquiry-title').textContent = selected ? '资金询价详情' : '本轮资金解析';
    document.getElementById('mm-intent-label').textContent = selected ? '询价版本' : '当前意图';
    document.getElementById('mm-inquiry-source').textContent = selected
      ? [`截至第 ${turn.turn_no} 轮`, selected.role_label && `发起方 ${selected.role_label}`,
        focused.sourceTurns.length ? '关联消息 ' + focused.sourceTurns.map(n => '#' + n).join('、') : '暂无关联消息',
        selected.business_quote_id && '业务报价号 ' + selected.business_quote_id].filter(Boolean).join(' · ')
      : '';
    document.querySelectorAll('#chat-list .msg-row').forEach((row, i) => {
      const source = sessionTurns[i];
      const related = selected && source?.session_id === turn.session_id && source.turn_no <= turn.turn_no &&
        source.session_epoch === turn.session_epoch && focused.sourceTurns.includes(source.turn_no);
      row.classList.toggle('money-source', Boolean(related));
    });
    renderMoneyPanels(focused || turn, Boolean(selected));
  }
  for (const row of box.rows) {
    const button = row.querySelector('button');
    if (!button.disabled) row.onclick = () => show(row.classList.contains('focused') ? null : row.dataset.inquiryId);
  }
  reset.onclick = () => show(null);
  show(null);
  const v = turn.ui_view;
  const stClock = v.send_time_ms ? ` · sendTime ${formatSendTimeMs(v.send_time_ms)}` : '';
  document.getElementById('mm-turn-indicator').textContent = `#${turn.turn_no} · ${v.role_label}${stClock}`;
  document.getElementById('mm-turn-indicator').title = turn.execution_engine;
  document.getElementById('mm-engine-tag').textContent = `${turn.execution_engine} · ${v.elapsed_ms}ms`;
  renderMoneyMqStreamPanel(turn);
}

/** 清算三要素：原文、速度、基准日。只取这一笔自己的字段，缺失时返回空串由调用方显示 —，不伪造 T+0。 */
function moneySettlement(item) {
  if (!item) return '';
  const basis = item.settlement_base_date;
  return [...new Set([item.settlement_raw, item.settlement_speed,
    basis && '基准日 ' + basis].filter(Boolean))].join(' · ');
}

function renderMoneyPanels(turn, focused) {
  const v = turn.ui_view;
  const stBadge = document.getElementById('mm-status-badge');
  stBadge.textContent = v.inquiry_status_cn || '已解析';
  if (v.inquiry_status === 'confirmed') stBadge.className = 'status-badge done';
  else if (v.inquiry_status === 'cancelled') stBadge.className = 'status-badge cancel';
  else if (v.inquiry_status === 'needs_clarification') stBadge.className = 'status-badge pending';
  else stBadge.className = 'status-badge';

  document.getElementById('mm-inquiry-id').textContent = v.inquiry_id || '—';
  document.getElementById('mm-intent-cn').textContent = v.intent_cn || '日常沟通';

  if (v.huaxia_repo_direction === '正回购' || v.funding_direction === '借') {
    document.getElementById('mm-repo-dir').innerHTML = `<span class="dir-pill-bid">${escapeHtml(v.repo_direction_cn || '正回购（本方融入资金 / 借）')}</span>`;
  } else if (v.huaxia_repo_direction === '逆回购' || v.funding_direction === '出') {
    document.getElementById('mm-repo-dir').innerHTML = `<span class="dir-pill-ofr">${escapeHtml(v.repo_direction_cn || '逆回购（本方融出资金 / 出）')}</span>`;
  } else {
    document.getElementById('mm-repo-dir').textContent = v.repo_direction_cn || '—';
  }

  const acctLines = [];
  if (v.our_account_raw || v.our_account_entity) {
    const oe = v.our_account_entity;
    const rawOur = v.our_account_raw || (oe && (oe.short_name || oe.full_name)) || '';
    const badgeHtml = oe
      ? `<span class="ent-badge ${escapeHtml(oe.entity_type)}" title="${escapeHtml('全称: ' + oe.full_name + ' | 简称: ' + (oe.short_name || '—') + ' | 代码: ' + oe.code)}">${escapeHtml(oe.entity_type_label)} · ${escapeHtml(oe.code)}</span>`
      : '';
    const subHtml = oe ? `<span class="acct-ent-sub">${escapeHtml(oe.full_name)}</span>` : '';
    acctLines.push(`<div class="acct-ent-line"><span>本方户: <strong>${escapeHtml(rawOur)}</strong></span>${badgeHtml}${subHtml}</div>`);
  }
  if (v.counterparty_account_raw) {
    acctLines.push(`<div class="acct-ent-line"><span>对手户: <strong>${escapeHtml(v.counterparty_account_raw)}</strong></span></div>`);
  }
  if (v.counterparty_institution_raw || v.counterparty_institution_entity) {
    const ie = v.counterparty_institution_entity;
    const rawInst = v.counterparty_institution_raw || (ie && (ie.short_name || ie.full_name)) || '';
    const badgeHtml = ie
      ? `<span class="ent-badge ${escapeHtml(ie.entity_type)}" title="${escapeHtml('全称: ' + ie.full_name + ' | 代码: ' + ie.code)}">${escapeHtml(ie.entity_type_label)} · ${escapeHtml(ie.code)}</span>`
      : '';
    const subHtml = ie ? `<span class="acct-ent-sub">${escapeHtml(ie.full_name)}</span>` : '';
    acctLines.push(`<div class="acct-ent-line"><span>交易对手: <strong>${escapeHtml(rawInst)}</strong></span>${badgeHtml}${subHtml}</div>`);
  }
  const settlement = moneySettlement(v);
  if (focused || settlement) acctLines.push(`<div>清算速度：${escapeHtml(settlement || '—')}</div>`);
  document.getElementById('mm-accounts').innerHTML = acctLines.length ? `<div class="acct-ent-stack">${acctLines.join('')}</div>` : '—';

  document.getElementById('mm-tenor').textContent = v.tenor || ((v.tenor_options && v.tenor_options.length) ? v.tenor_options.join('/') : '—');
  document.getElementById('mm-tenor-sub').textContent = (v.tenor_options && v.tenor_options.length > 1) ? `可选期限: ${v.tenor_options.join(', ')}` : '标准期限归一';
  document.getElementById('mm-rate').textContent = v.rate_pct != null ? `${v.rate_pct}%` : '—';
  document.getElementById('mm-rate-sub').textContent = (v.pricing_conditions && v.pricing_conditions.length)
    ? `含 ${v.pricing_conditions.length} 档分级定价条件`
    : '协商 / 行情利率';

  if (v.amount_wan != null) {
    const yiNote = v.amount_wan >= 10000 ? `（约 ${(v.amount_wan / 10000).toFixed(4).replace(/\.?0+$/, '')} 亿）` : '';
    document.getElementById('mm-amount').textContent = `${v.amount_wan} 万`;
    document.getElementById('mm-amount-sub').textContent = yiNote || (v.min_ticket_wan ? `单笔起点 ${v.min_ticket_wan} 万` : '折算标准万元');
  } else {
    document.getElementById('mm-amount').textContent = '—';
    document.getElementById('mm-amount-sub').textContent = v.min_ticket_wan ? `单笔起点 ${v.min_ticket_wan} 万` : '待补或未限定总量';
  }

  const colReqParts = [];
  if (v.collateral_types && v.collateral_types.length) colReqParts.push(v.collateral_types.join(' / '));
  if (v.rating_requirement_raw) colReqParts.push(`评级: ${v.rating_requirement_raw}`);
  if (v.other_requirements_raw) colReqParts.push(v.other_requirements_raw);
  document.getElementById('mm-collateral-req').textContent = colReqParts.length ? colReqParts.join(' ｜ ') : '未附额外押券限制';

  const hintParts = [];
  if (v.missing_fields && v.missing_fields.length) hintParts.push(`待补要素: ${v.missing_fields.join('、')}`);
  if (v.pending_question && v.pending_question.question_field) {
    const qf = FIELD_LABELS_CN[v.pending_question.question_field] || v.pending_question.question_field;
    hintParts.push(`等待回复追问: ${qf}`);
  }
  if (v.issues?.length) {
    const issues = v.issues.map(it => typeof it === 'string' ? it : it?.code || it?.reason || '请核对原始输出');
    hintParts.push('核验标记：' + issues.join('、'));
  }
  document.getElementById('mm-missing-hint').textContent = hintParts.length ? hintParts.join(' ｜ ')
    : (focused ? '未记录待补或核验项' : '六要素无缺失或无需补录');

  const rdCard = document.getElementById('mm-repo-deals-card');
  const rDeals = v.repo_deals || [];
  if (rDeals.length) {
    rdCard.style.display = 'flex';
    document.getElementById('mm-repo-deals-count').textContent = `共识别 ${rDeals.length} 笔回购成交要素`;
    document.getElementById('mm-repo-deals-list').innerHTML = rDeals.map((rd, idx) => `
      <div class="repo-deal-card">
        <div class="spot-deal-head">
          <strong style="font-size:13px;color:#ECFDF5;">回购成交 #${idx + 1} · ${escapeHtml(rd.huaxia_repo_direction || rd.funding_direction || '回购')} <span class="mono" style="color:#93C5FD;">${escapeHtml(rd.deal_id)}</span></strong>
          <span class="mini-badge deal mono">v${escapeHtml(rd.version)} · ${escapeHtml(moneySettlement(rd) || '—')}</span>
        </div>
        <div class="deal-core-grid">
          <div class="deal-core-cell"><div class="meta-box-label">回购方向</div><div class="meta-box-value">${escapeHtml(rd.huaxia_repo_direction || '—')} (${escapeHtml(rd.funding_direction || '—')})</div></div>
          <div class="deal-core-cell"><div class="meta-box-label">回购期限</div><div class="meta-box-value mono">${escapeHtml(rd.tenor || '—')}</div></div>
          <div class="deal-core-cell"><div class="meta-box-label">成交利率</div><div class="meta-box-value mono" style="color:#FDE68A;">${rd.rate_pct != null ? escapeHtml(rd.rate_pct) + '%' : '—'}</div></div>
          <div class="deal-core-cell"><div class="meta-box-label">成交金额 / 清算</div><div class="meta-box-value mono" style="color:#6EE7B7;">${rd.amount_wan != null ? escapeHtml(rd.amount_wan) + ' 万元' : '—'} · ${escapeHtml(moneySettlement(rd) || '—')}</div></div>
        </div>
        <div class="repo-party-banner" style="margin-bottom:0;">
          ${renderFuzzyPartyBoxHtml('交易对手（模糊匹配机构）', rd.counterparty_institution_raw, rd.counterparty_institution_entity, '待识别交易对手')}
          ${renderFuzzyPartyBoxHtml('本方产品户（模糊匹配）', rd.our_account_raw, rd.our_account_entity, '待识别本方产品户')}
          ${renderFuzzyPartyBoxHtml('对手产品户（原文）', rd.counterparty_account_raw, null, '未指定对手产品户')}
        </div>
      </div>
    `).join('');
  } else {
    rdCard.style.display = 'none';
    document.getElementById('mm-repo-deals-list').replaceChildren();
  }

  const amCard = document.getElementById('mm-amend-card');
  const amList = v.money_amendments || [];
  const amLines = [];
  amList.forEach((am) => {
    (am.operations || []).forEach((op) => {
      const source = am.sourceTurn ? `第 ${escapeHtml(am.sourceTurn)} 轮 · ` : '';
      amLines.push(`<div class="amend-item">🔄 <strong>[${source}版本 v${escapeHtml(am.version)}]</strong> ${escapeHtml(op.field_cn || op.field)}：<span class="mono">${escapeHtml(fmtNum(op.old_value))}</span> → <strong class="mono" style="color:#6EE7B7;">${escapeHtml(fmtNum(op.new_value))}</strong>${op.delta != null ? ` <span class="mono" style="color:#FCD34D;">(${op.delta > 0 ? '+' : ''}${escapeHtml(op.delta)})</span>` : ''}</div>`);
    });
  });
  if (amLines.length) {
    amCard.style.display = 'flex';
    document.getElementById('mm-amend-body').innerHTML = amLines.join('');
  } else {
    amCard.style.display = 'none';
    document.getElementById('mm-amend-body').replaceChildren();
  }

  const colCard = document.getElementById('mm-collateral-card');
  const cols = v.money_collaterals || [];
  if (cols.length) {
    colCard.style.display = 'flex';
    const c0 = cols[0];
    document.getElementById('mm-collateral-party-banner').innerHTML = [
      renderFuzzyPartyBoxHtml('交易对手（模糊匹配机构）', c0.counterparty_institution_raw || v.counterparty_institution_raw, c0.counterparty_institution_entity || v.counterparty_institution_entity, '待识别交易对手'),
      renderFuzzyPartyBoxHtml('本方产品户（模糊匹配）', c0.our_account_raw || v.our_account_raw, c0.our_account_entity || v.our_account_entity, '待识别本方产品户'),
      renderFuzzyPartyBoxHtml('对手产品户（原文）', c0.counterparty_account_raw || v.counterparty_account_raw, null, '未指定对手产品户'),
    ].join('');

    const rows = [];
    let bondTotal = 0;
    cols.forEach((c) => {
      const partyNote = [
        (c.counterparty_institution_entity && (c.counterparty_institution_entity.short_name || c.counterparty_institution_entity.full_name)) || c.counterparty_institution_raw,
        (c.our_account_entity && (c.our_account_entity.short_name || c.our_account_entity.full_name)) || c.our_account_raw,
        c.counterparty_account_raw,
      ].filter(Boolean).join(' / ');
      if (c.bond_items && c.bond_items.length) {
        c.bond_items.forEach((b) => {
          bondTotal += 1;
          const elig = b.eligibility || '待核验';
          const eligCls = elig === '通过' ? 'deal' : (elig === '不通过' ? 'cancel' : '');
          const esb = b.es_entity;
          const codeDisp = (esb && esb.code) ? esb.code : `${b.bond_code || ''}${b.market ? '.' + b.market : ''}`;
          const shortDisp = b.bond_name_raw || (esb && esb.short_name) || '—';
          const esSub = esb
            ? `<div style="margin-top:2px;font-size:10.5px;color:#6EE7B7;" title="${escapeHtml(esb.full_name)}">ES标准全称: ${escapeHtml(esb.full_name)}</div>`
            : '';
          const ratio = b.discount_ratio;
          const discDisp = ratio != null && ratio !== '' && Number.isFinite(Number(ratio))
            ? `${Number((Number(ratio) * 100).toFixed(4))}%` : (b.discount_raw || '—');
          rows.push(`
            <tr>
              <td>${escapeHtml(c.kind_cn)}</td>
              <td class="mono">${escapeHtml(codeDisp)}${esb ? ' <span class="ent-badge bond" style="padding:1px 6px;font-size:10px;">ES已匹配</span>' : ''}</td>
              <td><strong>${escapeHtml(shortDisp)}</strong>${esSub}</td>
              <td><span class="mini-badge ${eligCls}">${escapeHtml(elig)}</span></td>
              <td class="mono" style="color:#FCD34D;" title="${escapeHtml(b.discount_raw || '')}">${escapeHtml(discDisp)}</td>
              <td style="color:var(--text-secondary);font-size:11.5px;">${escapeHtml(partyNote || b.reason_raw || c.evidence_text.slice(0, 36))}</td>
            </tr>
          `);
        });
      } else {
        rows.push(`
          <tr>
            <td>${escapeHtml(c.kind_cn)}</td>
            <td colspan="4" style="color:var(--text-secondary);">发起兑券/验券请求（待提供具体券表或对手回复）</td>
            <td>${escapeHtml(partyNote || c.evidence_text)}</td>
          </tr>
        `);
      }
    });
    document.getElementById('mm-collateral-count').textContent = bondTotal ? `累计识别 ${bondTotal} 只质押券条目` : `${cols.length} 条验券请求`;
    document.getElementById('mm-collateral-tbody').innerHTML = rows.join('');
  } else {
    colCard.style.display = 'none';
    document.getElementById('mm-collateral-tbody').replaceChildren();
    document.getElementById('mm-collateral-party-banner').replaceChildren();
  }

  document.getElementById('mm-risk-body').replaceChildren();
  document.getElementById('mm-es-entities-tbody').replaceChildren();
  renderRiskFlagsCard(turn, 'mm-risk-card', 'mm-risk-count', 'mm-risk-body');
  renderRepoDealsAndBusinessCard(turn, focused);
  renderCorpusEsEntitiesCard(v.es_entities, 'mm-es-entities-card', 'mm-es-entities-meta', 'mm-es-entities-tbody');

  const qCard = document.getElementById('mm-quotes-card');
  const mQuotes = v.money_quotes || [];
  if (mQuotes.length) {
    qCard.style.display = 'flex';
    document.getElementById('mm-quotes-count').textContent = `共 ${mQuotes.length} 条回购市场报价`;
    document.getElementById('mm-quotes-tbody').innerHTML = mQuotes.map((q) => `
      <tr>
        <td class="mono">${escapeHtml(q.item_no)}</td>
        <td class="mono">${escapeHtml(String(q.quote_id).slice(0, 14))}</td>
        <td>${escapeHtml(q.direction_cn)}</td>
        <td class="mono">${escapeHtml(q.tenor || '—')}</td>
        <td class="mono" style="color:#FCD34D;">${q.rate_pct != null ? escapeHtml(q.rate_pct) + '%' : '未明示'}</td>
        <td class="mono">${q.amount_wan != null ? escapeHtml(q.amount_wan) + '万' : '--'}${q.min_ticket_wan != null ? ' (单笔' + escapeHtml(q.min_ticket_wan) + '万起)' : ''}</td>
        <td>${escapeHtml([...(q.collateral_types || []), q.rating_requirement_raw, q.other_requirements_raw].filter(Boolean).join(' · ') || '—')}</td>
      </tr>
    `).join('');
  } else {
    qCard.style.display = 'none';
    document.getElementById('mm-quotes-tbody').replaceChildren();
  }
}

/* ==================== Kafka WebSocket 实时按 sendTime 保序消费流 & Outbox 面板 ==================== */
function handleMqWsStatusChange(info) {
  const pill = document.getElementById('mq-ws-pill');
  const txt = document.getElementById('mq-ws-status-text');
  if (!pill || !txt) return;
  pill.classList.toggle('connected', Boolean(info.connected));
  pill.classList.toggle('reconnecting', info.state === 'reconnecting');
  if (info.connected) {
    const srcLabel = info.source === 'kafka' ? 'Kafka WS 在线' : 'MQ WS 在线';
    txt.textContent = `${srcLabel} · 按 sendTime 保序 (${info.totalConsumed}条)`;
  } else if (info.state === 'reconnecting') {
    txt.textContent = 'Kafka WS 重连中...';
  } else {
    txt.textContent = 'Kafka WS 连接中...';
  }
}

function handleMqWsEventsUpdated(_allOrdered, newEvents, isSnapshot) {
  const spotEvents = mqConsumer.getEvents({ domain: 'spot_bond', limit: 300 });
  const mmEvents = mqConsumer.getEvents({ domain: 'money_market', limit: 300 });
  const cntSpotEl = document.getElementById('cnt-mq_ws');
  if (cntSpotEl) cntSpotEl.textContent = spotEvents.length;
  const cntMmEl = document.getElementById('cnt-mm-mq_ws');
  if (cntMmEl) cntMmEl.textContent = `${mmEvents.length} 条`;

  if (currentDomain === 'spot_bond' && deliveryTab === 'mq_ws') {
    renderSpotMqStreamPanel();
  } else if (currentDomain === 'money_market') {
    const curTurn = selectedTurnIdx >= 0 ? sessionTurns[selectedTurnIdx] : null;
    renderMoneyMqStreamPanel(curTurn);
  }

  if (isSnapshot) return;
  const sid = document.getElementById('session-id').value.trim();
  for (const event of newEvents) {
    if (!event.message_id || event.domain !== currentDomain || event.session_id !== sid) continue;
    const key = `${event.domain}::${sid}`;
    if (!incomingBySession.has(key)) incomingBySession.set(key, new Set());
    incomingBySession.get(key).add(event.message_id);
  }
  scheduleHistoryRefresh();
}

function scheduleHistoryRefresh() {
  if (isBusy || playback.running || !incomingBySession.size || wsAutoReloadTimer) return;
  wsAutoReloadTimer = setTimeout(() => {
    wsAutoReloadTimer = null;
    if (isBusy || playback.running) return;
    const sid = document.getElementById('session-id').value.trim();
    const incoming = incomingBySession.get(`${currentDomain}::${sid}`);
    incomingBySession.clear();
    if (!incoming) return;
    // 同一条消息可能发出多路事件。只回查界面尚未显示的消息，避免冲掉本机的选中状态。
    for (const turn of sessionTurns) incoming.delete(turn.message?.message_id || turn.ui_view?.message_id);
    if (incoming.size) loadSessionHistory();
  }, 120);
}

function selectMqStreamEvent(mqMessageId, domain) {
  selectedMqEventId = String(mqMessageId || '');
  if (domain === 'money_market') {
    const curTurn = selectedTurnIdx >= 0 ? sessionTurns[selectedTurnIdx] : null;
    renderMoneyMqStreamPanel(curTurn);
  } else {
    renderSpotMqStreamPanel();
  }
}

function renderSpotMqStreamPanel() {
  const listEl = document.getElementById('spot-mq-stream-list');
  const sumEl = document.getElementById('delivery-summary');
  const jsonEl = document.getElementById('delivery-json');
  if (!listEl || !sumEl || !jsonEl) return;

  if (deliveryTab !== 'mq_ws') {
    listEl.style.display = 'none';
    return;
  }
  const curSid = document.getElementById('session-id')?.value?.trim() || '';
  let events = mqConsumer.getEvents({ domain: 'spot_bond', sessionId: curSid, limit: 80 });
  let scopeLabel = `当前会话 [${curSid}]`;
  if (!events.length) {
    events = mqConsumer.getEvents({ domain: 'spot_bond', limit: 80 });
    scopeLabel = '全局现券 Topic';
  }
  const cntEl = document.getElementById('cnt-mq_ws');
  if (cntEl) cntEl.textContent = mqConsumer.getEvents({ domain: 'spot_bond', limit: 400 }).length;

  if (!events.length) {
    listEl.style.display = 'none';
    sumEl.textContent = 'WebSocket 已就绪 · 发送现券语料后将从 Kafka 实时按 sendTime 升序消费三套森浦 Quebee 报文';
    jsonEl.innerHTML = syntaxHighlight([]);
    return;
  }

  listEl.style.display = 'flex';
  const activeEv = events.find((e) => e.mq_message_id === selectedMqEventId) || events[events.length - 1];
  listEl.innerHTML = events.map((ev, i) => {
    const isAct = ev.mq_message_id === activeEv.mq_message_id;
    const p = ev.payload || {};
    const d = p.data || p;
    const bondTag = d.symbol || d.securityID || '';
    return `
      <div class="mq-stream-row${isAct ? ' active' : ''}" data-message="${escapeHtml(ev.mq_message_id)}" onclick="window.hxApp.selectMqStreamEvent(this.dataset.message, 'spot_bond')">
        <div>
          <span class="mini-badge deal mono">#${i + 1} · ${escapeHtml(formatSendTimeMs(ev.sendTime))}</span>
          <strong class="mono" style="color:#93C5FD;margin-left:5px;">${escapeHtml(ev.topic)}</strong>
          ${bondTag ? `<span style="color:#F8FAFC;margin-left:6px;font-weight:600;">${escapeHtml(bondTag)}</span>` : ''}
        </div>
        <span class="mono" style="font-size:10.5px;color:var(--text-muted);">sendTime=${escapeHtml(ev.sendTime)} · SHA:${escapeHtml(String(ev.payload_sha256 || '').slice(0, 8))}</span>
      </div>
    `;
  }).join('');

  sumEl.textContent = `${scopeLabel} 已按 sendTime 严格升序消费 ${events.length} 条 Quebee 报文（解析后零篡改 SHA256=${String(activeEv.payload_sha256 || '').slice(0, 12)}）`;
  jsonEl.innerHTML = syntaxHighlight(activeEv.payload || {});
}

function classifyRepoTopicBucket(ev) {
  const tp = String((ev && ev.topic) || '').toLowerCase();
  const et = String((ev && ev.payload && ev.payload.eventType) || '').toLowerCase();
  if (tp.includes('collateral.verify') || et.startsWith('collateral.verify')) return 'verify';
  if (tp.includes('collateral.match') || et.startsWith('collateral.match')) return 'match';
  if (tp.includes('.quote') || et.startsWith('quote.')) return 'quote';
  if (tp.includes('.message') || et === 'message.created' || et === 'raw.message' || (ev && ev.payload && ev.payload.data && ev.payload.data.post_type)) return 'message';
  return 'deal';
}

function selectMoneyMqTopicTab(tab) {
  moneyMqTopicTab = tab || 'ALL';
  ['ALL', 'deal', 'quote', 'match', 'verify', 'message'].forEach((k) => {
    document.getElementById(`mm-tp-${k}`)?.classList.toggle('active', k === moneyMqTopicTab);
  });
  const curTurn = selectedTurnIdx >= 0 ? sessionTurns[selectedTurnIdx] : null;
  renderMoneyMqStreamPanel(curTurn);
}

function summarizeRepoMqEvent(ev) {
  const p = (ev && ev.payload) || {};
  const d = (p && p.data) || {};
  const evType = p.eventType || '';
  const bucket = classifyRepoTopicBucket(ev);
  const rateVal = d.ratePct ?? d.rate;
  if (bucket === 'deal') {
    const ids = [d.dealId ? `dealId=${d.dealId}` : '', d.inquiryId ? `inq=${d.inquiryId}` : '', d.sourceQuoteId ? `srcQt=${d.sourceQuoteId}` : ''].filter(Boolean).join(' · ');
    const terms = [d.direction || '', d.tenor || '', d.amountWan != null ? `${d.amountWan}万` : '', rateVal != null ? `${rateVal}%` : ''].filter(Boolean).join(' ');
    return `${ids}${terms ? ' ｜ ' + terms : ''}`;
  }
  if (bucket === 'quote') {
    const terms = [d.quoteId || '', d.direction || '', d.tenor || '', rateVal != null ? `${rateVal}%` : ''].filter(Boolean).join(' · ');
    return terms;
  }
  if (bucket === 'match') {
    const bCnt = Array.isArray(d.bonds) ? d.bonds.length : 0;
    return [d.matchId || '', d.inquiryId ? `关联 ${d.inquiryId}` : '', `${bCnt}只质押券`].filter(Boolean).join(' · ');
  }
  if (bucket === 'verify') {
    const bCnt = Array.isArray(d.bonds) ? d.bonds.length : 0;
    return [d.verifyId || '', d.matchId ? `对券 ${d.matchId}` : '', `${bCnt}只核验`].filter(Boolean).join(' · ');
  }
  if (bucket === 'message') {
    const replyNote = p.replyToMessageId ? ` ↩引用:${p.replyToMessageId}` : '';
    return `msg=${p.messageId || d.message_id || ''}${replyNote}`;
  }
  return evType || ev.sub_msg_id || ev.message_id || '';
}

function renderMoneyMqStreamPanel(turn) {
  const listEl = document.getElementById('mm-mq-stream-list');
  const sumEl = document.getElementById('mm-mq-summary');
  const jsonEl = document.getElementById('mm-raw-json');
  if (!listEl || !sumEl || !jsonEl) return;

  const curSid = document.getElementById('session-id')?.value?.trim() || '';
  const baseEvents = mqConsumer.getEvents({ domain: 'money_market', sessionId: curSid, limit: 120 })
    .filter(event => event.session_id === curSid);
  const cntEl = document.getElementById('cnt-mm-mq_ws');
  if (cntEl) cntEl.textContent = `当前会话 ${baseEvents.length} 条`;

  const bucketCounts = { ALL: baseEvents.length, deal: 0, quote: 0, match: 0, verify: 0, message: 0 };
  baseEvents.forEach((ev) => {
    const b = classifyRepoTopicBucket(ev);
    if (bucketCounts[b] !== undefined) bucketCounts[b] += 1;
  });
  Object.entries(bucketCounts).forEach(([k, v]) => {
    const el = document.getElementById(`cnt-mm-tp-${k}`);
    if (el) el.textContent = String(v);
  });

  const events = moneyMqTopicTab === 'ALL'
    ? baseEvents
    : baseEvents.filter((ev) => classifyRepoTopicBucket(ev) === moneyMqTopicTab);

  if (!events.length) {
    listEl.style.display = 'none';
    listEl.replaceChildren();
    sumEl.textContent = `当前会话 · ${moneyMqTopicTab === 'ALL' ? '全部五路' : moneyMqTopicTab} 暂无流水`
      + (turn ? `。下方 JSON 为第 ${turn.turn_no} 轮完整解析结果` : '');
    jsonEl.innerHTML = syntaxHighlight((turn && turn.engine_result) || {});
    return;
  }

  listEl.style.display = 'flex';
  const activeEv = events.find((e) => e.mq_message_id === selectedMqEventId) || events[events.length - 1];
  listEl.innerHTML = events.map((ev, i) => {
    const isAct = ev.mq_message_id === activeEv.mq_message_id;
    const p = ev.payload || {};
    const evType = p.eventType || '';
    const isDealEvt = evType.startsWith('deal.') || Boolean(p.data && p.data.dealId);
    const evBadgeCls = isDealEvt ? 'deal' : (evType.endsWith('.cancelled') ? 'cancel' : 'quote');
    const summaryTxt = summarizeRepoMqEvent(ev);
    const sendTimeRaw = p.sendTime || ev.sendTime;
    return `
      <div class="mq-stream-row${isAct ? ' active' : ''}" data-message="${escapeHtml(ev.mq_message_id)}" onclick="window.hxApp.selectMqStreamEvent(this.dataset.message, 'money_market')">
        <div>
          <span class="mini-badge deal mono">#${i + 1} · ${escapeHtml(formatSendTimeMs(ev.sendTime))}</span>
          <strong class="mono" style="color:#6EE7B7;margin-left:5px;">${escapeHtml(ev.topic)}</strong>
          ${evType ? `<span class="mini-badge ${evBadgeCls} mono" style="margin-left:5px;">${escapeHtml(evType)}</span>` : ''}
          <span style="margin-left:6px;color:#E2E8F0;">${escapeHtml(summaryTxt)}</span>
        </div>
        <span class="mono" style="font-size:10.5px;color:var(--text-muted);">sendTime=${escapeHtml(sendTimeRaw)} · SHA:${escapeHtml(String(ev.payload_sha256 || '').slice(0, 8))}</span>
      </div>
    `;
  }).join('');
  sumEl.textContent = `当前会话流水 · 共 ${events.length} 条，按 sendTime 升序。下方 JSON 为选中报文，独立于询价筛选（SHA256=${String(activeEv.payload_sha256 || '').slice(0, 12)}）`;
  jsonEl.innerHTML = syntaxHighlight(activeEv.payload || (turn && turn.engine_result) || {});
}

/* ==================== 直连数据库 Outbox 流水查询 (替代旧 BFF MockDownstreamStore) ==================== */
function renderCurrentDeliveries(dlvs) {
  const listEl = document.getElementById('spot-mq-stream-list');
  if (listEl) listEl.style.display = 'none';
  if (!dlvs.length) {
    document.getElementById('delivery-summary').textContent = '本条现券消息为沟通/无需外推事件，未生成下游 Outbox 记录';
    document.getElementById('delivery-json').innerHTML = syntaxHighlight([]);
    return;
  }
  document.getElementById('delivery-summary').textContent =
    '本条已写入 Outbox：' + dlvs.map((d) => `【${d.route_cn}】(${d.status}${d.http_status ? ' HTTP ' + d.http_status : ''})`).join(' 、 ');
  document.getElementById('delivery-json').innerHTML = syntaxHighlight(dlvs.map((d) => d.payload));
}

async function refreshDeliveries(updateView = true) {
  try {
    const { ok, data } = await api.listDeliveries({ limit: 120 });
    if (!ok) return;
    const all = data.deliveries || [];
    cachedOutboxByRoute = {
      inquiry: all.filter((x) => x.route === 'inquiry'),
      deal: all.filter((x) => x.route === 'deal'),
      batch_quote: all.filter((x) => x.route === 'batch_quote'),
      money_result: all.filter((x) => x.route === 'money_result'),
    };
    document.getElementById('cnt-inquiry').textContent = cachedOutboxByRoute.inquiry.length;
    document.getElementById('cnt-deal').textContent = cachedOutboxByRoute.deal.length;
    document.getElementById('cnt-batch_quote').textContent = cachedOutboxByRoute.batch_quote.length;
    if (updateView && currentDomain === 'spot_bond') {
      if (deliveryTab === 'mq_ws') {
        renderSpotMqStreamPanel();
      } else if (deliveryTab === 'current') {
        const turn = selectedTurnIdx >= 0 ? sessionTurns[selectedTurnIdx] : null;
        renderCurrentDeliveries(turn ? (turn.downstream_deliveries || []) : []);
      } else {
        const listEl = document.getElementById('spot-mq-stream-list');
        if (listEl) listEl.style.display = 'none';
        const list = cachedOutboxByRoute[deliveryTab] || [];
        document.getElementById('delivery-summary').textContent =
          `数据库 Outbox【${deliveryTab}】路由共 ${list.length} 条记录（展示最近 10 条）：`;
        document.getElementById('delivery-json').innerHTML = syntaxHighlight(list.slice(0, 10));
      }
    }
  } catch (e) {
    console.error(e);
  }
}

function selectDeliveryTab(tab) {
  deliveryTab = tab;
  ['mq_ws', 'current', 'inquiry', 'deal', 'batch_quote'].forEach((t) => {
    document.getElementById('rp-' + t)?.classList.toggle('active', t === tab);
  });
  if (tab === 'mq_ws') {
    renderSpotMqStreamPanel();
  } else if (tab === 'current') {
    const turn = selectedTurnIdx >= 0 ? sessionTurns[selectedTurnIdx] : null;
    renderCurrentDeliveries(turn ? (turn.downstream_deliveries || []) : []);
  } else {
    refreshDeliveries(true);
  }
}

async function copyPreJson(preId, btnId) {
  const pre = document.getElementById(preId);
  const btn = document.getElementById(btnId);
  if (btn.disabled) return;
  btn.disabled = true;
  const old = btn.textContent;
  try {
    await navigator.clipboard.writeText(pre.textContent || '');
    btn.textContent = '已复制 ✓';
  } catch {
    const range = document.createRange();
    range.selectNodeContents(pre);
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
    btn.textContent = '已选中，请手动复制';
  } finally {
    setTimeout(() => {
      btn.textContent = old;
      btn.disabled = false;
    }, 1700);
  }
}

/* ==================== 弹窗：批量导入 / Dify工作流配置 / 后端直连配置 ==================== */
function openImportModal() {
  // 从台账或检索页进入时，明确展示本次导入使用的解析业务。
  if (currentDomain !== lastParserDomain) switchDomain(lastParserDomain);
  syncDownloadLinks();
  document.getElementById('import-modal').classList.add('open');
}

function openConnectionModal() {
  document.getElementById('conn-base-url').value = api.baseUrl;
  document.getElementById('conn-api-key').value = api.apiKey;
  document.getElementById('conn-probe-msg').textContent = '';
  document.getElementById('conn-modal').classList.add('open');
}

async function saveConnectionConfig() {
  const urlVal = document.getElementById('conn-base-url').value.trim();
  const keyVal = document.getElementById('conn-api-key').value.trim();
  const msgEl = document.getElementById('conn-probe-msg');
  if (urlVal && !/^https?:\/\//i.test(urlVal)) {
    msgEl.textContent = '请填写完整的 HTTP 或 HTTPS 地址，同源部署可留空';
    return;
  }
  const candidate = new BackendApiClient({ baseUrl: urlVal, apiKey: keyVal });
  msgEl.textContent = '正在探测后端连通性...';
  const button = document.querySelector('#conn-modal .btn-primary-send');
  button.disabled = true;
  try {
    const { ok, status, data: health } = await candidate.getHealth();
    if (!ok || health.status !== 'ok') {
      if (status === 401 || status === 403 || health?.error === 'UNAUTHORIZED') {
        msgEl.textContent = '❌ 测试接口未授权或不可用，原连接未改变';
      } else {
        msgEl.textContent = health.error === 'NOT_FOUND' ? '该地址仅支持上传，请使用专用测试后端' : '无法连接后端';
      }
      return;
    }
    // 健康检查无需密钥，保存之前还要通过受保护的接口。
    const meta = await candidate.getMeta();
    if (!meta.ok) {
      msgEl.textContent = '❌ 测试接口未授权或不可用，原连接未改变';
      return;
    }
    if (!document.getElementById('conn-modal').classList.contains('open') ||
        document.getElementById('conn-base-url').value.trim() !== urlVal ||
        document.getElementById('conn-api-key').value.trim() !== keyVal) return;
    const changed = api.baseUrl !== candidate.baseUrl || api.apiKey !== candidate.apiKey;
    if (!api.setConnection(urlVal, keyVal)) {
      msgEl.textContent = '连接可用，但浏览器无法保存设置。请允许本站使用本地存储';
      return;
    }
    msgEl.textContent = `✅ 连接成功！服务: ${health.service} | 数据库: ${health.database?.dialect || 'memory'}`;
    if (changed) {
      // 切换后端必须一起更换会话、主数据、流水和推送来源。
      window.location.reload();
    } else {
      mqConsumer.reconnect();
      await loadPresets();
      await loadSessionHistory();
      setTimeout(() => closeModal('conn-modal'), 600);
    }
  } finally {
    button.disabled = false;
  }
}

async function openConfigModal() {
  document.getElementById('cfg-probe-output').textContent = '';
  document.getElementById('config-modal').classList.add('open');
  try {
    const { ok, data } = await api.getWorkflowsConfig();
    if (!ok) {
      document.getElementById('cfg-probe-output').textContent = '读取失败: ' + (data.error || '');
      return;
    }
    const wfs = data.workflows || {};
    document.getElementById('cfg-global-mode').value = data.engine_mode || 'auto';
    document.getElementById('cfg-step-delay').value = playback.stepDelayMs;
    if (wfs.spot_bond) {
      const s = wfs.spot_bond;
      document.getElementById('cfg-spot-driver').textContent = s.active_driver;
      document.getElementById('cfg-spot-mode').value = s.mode || 'auto';
      document.getElementById('cfg-spot-url').value = s.base_url || '';
      document.getElementById('cfg-spot-key').value = '';
      document.getElementById('cfg-spot-key-hint').textContent = s.api_key_configured
        ? `当前已配置 API Key (${s.api_key_masked}) · 留空保持不变`
        : '当前未配置远端 Key（使用本地 DSL 实时节点引擎）';
      document.getElementById('cfg-spot-dsl').value = (s.dsl && s.dsl.dsl_path) || 'dify/huaxia-spot-bond-context.yml';
      if (s.dsl) {
        document.getElementById('cfg-spot-dsl-meta').textContent =
          `DSL v${s.dsl.dsl_version} · SHA ${s.dsl.sha256.slice(0, 8)} · 节点 [${s.dsl.compiled_nodes.join(', ')}]`;
      }
    }
    if (wfs.money_market) {
      const m = wfs.money_market;
      document.getElementById('cfg-money-driver').textContent = m.active_driver;
      document.getElementById('cfg-money-mode').value = m.mode || 'auto';
      document.getElementById('cfg-money-url').value = m.base_url || '';
      document.getElementById('cfg-money-key').value = '';
      document.getElementById('cfg-money-key-hint').textContent = m.api_key_configured
        ? `当前已配置 API Key (${m.api_key_masked}) · 留空保持不变`
        : '当前未配置远端 Key（使用本地 DSL 实时节点引擎）';
      document.getElementById('cfg-money-dsl').value = (m.dsl && m.dsl.dsl_path) || 'dify/huaxia-context.yml';
      if (m.dsl) {
        document.getElementById('cfg-money-dsl-meta').textContent =
          `DSL v${m.dsl.dsl_version} · SHA ${m.dsl.sha256.slice(0, 8)} · 节点 [${m.dsl.compiled_nodes.join(', ')}]`;
      }
    }
  } catch (err) {
    document.getElementById('cfg-probe-output').textContent = '读取工作流配置失败: ' + err;
  }
}

async function probeWorkflow(dom) {
  const outEl = document.getElementById('cfg-probe-output');
  outEl.textContent = `正在探测 ${dom === 'spot_bond' ? '现券' : '资金'} 工作流连通性...`;
  const isSpot = dom === 'spot_bond';
  const urlVal = document.getElementById(isSpot ? 'cfg-spot-url' : 'cfg-money-url').value.trim();
  const keyRaw = document.getElementById(isSpot ? 'cfg-spot-key' : 'cfg-money-key').value;
  try {
    const { ok, status, data: res } = await api.probeWorkflow({
      domain: dom,
      base_url: urlVal,
      api_key: keyRaw.trim() || undefined,
    });
    if (!ok) {
      outEl.textContent = `❌ 探测失败: ${res.error || status}`;
      return;
    }
    outEl.textContent = res.dify_http_configured
      ? `✅ 远端 Dify 1.18 连通成功！应用名称: ${res.actual_workflow_name || '(已响应 /info)'}`
      : `✅ ${res.message}`;
  } catch (err) {
    outEl.textContent = `❌ 探测异常: ${err}`;
  }
}

async function saveWorkflowsConfig() {
  const outEl = document.getElementById('cfg-probe-output');
  const spotKeyInput = document.getElementById('cfg-spot-key').value;
  const moneyKeyInput = document.getElementById('cfg-money-key').value;
  const stepDelay = Number(document.getElementById('cfg-step-delay').value);
  if (!document.getElementById('cfg-step-delay').checkValidity()) {
    outEl.textContent = '发送间隔应为 0 至 10000 毫秒，步长 100 毫秒';
    return;
  }

  const spotPatch = {
    mode: document.getElementById('cfg-spot-mode').value,
    base_url: document.getElementById('cfg-spot-url').value.trim(),
    dsl_path: document.getElementById('cfg-spot-dsl').value.trim(),
  };
  if (spotKeyInput === ' ') spotPatch.api_key = '';
  else if (spotKeyInput.trim()) spotPatch.api_key = spotKeyInput.trim();

  const moneyPatch = {
    mode: document.getElementById('cfg-money-mode').value,
    base_url: document.getElementById('cfg-money-url').value.trim(),
    dsl_path: document.getElementById('cfg-money-dsl').value.trim(),
  };
  if (moneyKeyInput === ' ') moneyPatch.api_key = '';
  else if (moneyKeyInput.trim()) moneyPatch.api_key = moneyKeyInput.trim();

  try {
    const { ok, status, data } = await api.updateWorkflowsConfig({
      engine_mode: document.getElementById('cfg-global-mode').value,
      persist_env: document.getElementById('cfg-persist-env').checked,
      workflows: { spot_bond: spotPatch, money_market: moneyPatch },
    });
    if (!ok) {
      outEl.textContent = `❌ 保存失败: ${data.error || status}`;
      return;
    }
    setPlaybackDelay(stepDelay);
    outEl.textContent = '✅ 工作流配置已热更新并同步至数据库！';
    checkBackendHealth();
    setTimeout(() => closeModal('config-modal'), 700);
  } catch (err) {
    outEl.textContent = `❌ 保存异常: ${err}`;
  }
}

const DEFAULT_IDENTITY_CONFIG = {
  canonical_name: '华夏理财',
  org_aliases: ['华夏理财', '华夏理财有限责任公司', '华理'],
  own_product_prefixes: [
    '华夏合盈', '华夏固收', '华夏龙盈', '华夏悦享', '华夏稳健',
    '华夏现金', '华夏添益', '华夏惠盈', '华夏增盈', '华夏纯债',
  ],
  own_account_names: [],
  own_bot_uins: [],
  own_bot_name_patterns: ['华夏理财机器人'],
  external_lookalikes: [
    '华夏银行', '华夏基金', '华夏基金管理', '华夏久盈', '华夏人寿', '华夏保险',
    '华夏证券', '华夏期货', '华夏资管', '华夏信托', '华夏金融租赁',
  ],
  own_traders: [],
  own_trader_uins: [],
  treat_active_test_traders_as_own: true,
  enable_test_mask_aliases: true,
};

function parseIdentityCsvList(raw) {
  const out = [];
  const seen = new Set();
  String(raw || '').split(/[,，;；\n]+/).forEach(part => {
    const s = part.trim();
    if (s && !seen.has(s)) {
      seen.add(s);
      out.push(s);
    }
  });
  return out;
}

function formatIdentityCsvList(arr) {
  return Array.isArray(arr) ? arr.map(v => String(v ?? '').trim()).filter(Boolean).join(', ') : '';
}

function buildIdentityTraderRowHtml(row = {}) {
  const uin = escapeHtml(row.uin || '');
  const name = escapeHtml(row.name || '');
  const note = escapeHtml(row.note || '');
  const isTestChecked = row.is_test === false ? '' : ' checked';
  const enabledChecked = row.enabled === false ? '' : ' checked';
  return `<tr class="id-trader-row">
    <td><input type="text" class="dark-input mono id-tr-uin" value="${uin}" placeholder="必填 UIN" style="padding:5px 7px;font-size:12px;" /></td>
    <td><input type="text" class="dark-input id-tr-name" value="${name}" placeholder="姓名(可选)" style="padding:5px 7px;font-size:12px;" /></td>
    <td><input type="text" class="dark-input id-tr-note" value="${note}" placeholder="部门/备注(可选)" style="padding:5px 7px;font-size:12px;" /></td>
    <td style="text-align:center;"><input type="checkbox" class="id-tr-test"${isTestChecked} title="在测交易员" /></td>
    <td style="text-align:center;"><input type="checkbox" class="id-tr-enabled"${enabledChecked} title="启用" /></td>
    <td style="text-align:center;"><button type="button" class="ghost-btn" style="padding:3px 8px;font-size:11px;color:#FCA5A5;" onclick="window.hxApp.removeIdentityTraderRow(this)">删除</button></td>
  </tr>`;
}

function updateIdentityTraderCount() {
  const tbody = document.getElementById('id-traders-tbody');
  if (!tbody) return;
  const rows = tbody.querySelectorAll('tr.id-trader-row');
  const countEl = document.getElementById('id-traders-count');
  if (countEl) countEl.textContent = `${rows.length} 人`;
  if (!rows.length && !tbody.querySelector('tr.id-trader-empty')) {
    tbody.innerHTML = `<tr class="id-trader-empty"><td colspan="6" style="text-align:center;color:var(--text-muted);padding:12px;">暂未配置本方交易员 UIN，点击「+ 新增交易员 UIN」或在下方批量粘贴添加</td></tr>`;
  }
}

function renderIdentityTraders(traders) {
  const tbody = document.getElementById('id-traders-tbody');
  if (!tbody) return;
  const list = Array.isArray(traders) ? traders : [];
  if (!list.length) {
    tbody.innerHTML = '';
    updateIdentityTraderCount();
    return;
  }
  tbody.innerHTML = list.map(item => buildIdentityTraderRowHtml(
    typeof item === 'string'
      ? { uin: item, name: '', note: '', is_test: true, enabled: true }
      : (item || {})
  )).join('');
  updateIdentityTraderCount();
}

function addIdentityTraderRow(row = {}) {
  const tbody = document.getElementById('id-traders-tbody');
  if (!tbody) return;
  const emptyRow = tbody.querySelector('tr.id-trader-empty');
  if (emptyRow) emptyRow.remove();
  tbody.insertAdjacentHTML('beforeend', buildIdentityTraderRowHtml(row));
  updateIdentityTraderCount();
  const lastInput = tbody.querySelector('tr.id-trader-row:last-child .id-tr-uin');
  if (lastInput && !row.uin) lastInput.focus();
}

function removeIdentityTraderRow(btn) {
  const tr = btn?.closest('tr');
  if (tr) tr.remove();
  updateIdentityTraderCount();
}

function bulkAppendIdentityUins() {
  const ta = document.getElementById('id-bulk-uins');
  const outEl = document.getElementById('id-save-output');
  const raw = (ta?.value || '').trim();
  if (!raw) {
    if (outEl) outEl.textContent = '请先在批量输入框粘贴一个或多个交易员 UIN。';
    return;
  }
  const existing = new Set();
  document.querySelectorAll('#id-traders-tbody tr.id-trader-row .id-tr-uin').forEach(inp => {
    const v = inp.value.trim();
    if (v) existing.add(v);
  });
  const added = [];
  raw.split(/\r?\n/).forEach(line => {
    const trimmed = line.trim();
    if (!trimmed) return;
    if (/[,，;；]/.test(trimmed)) {
      trimmed.split(/[,，;；]+/).forEach(tok => {
        const uin = tok.trim();
        if (uin && !existing.has(uin)) {
          existing.add(uin);
          added.push({ uin, name: '', note: '', is_test: true, enabled: true });
        }
      });
    } else {
      const cols = trimmed.split(/[\t\s]+/);
      const uin = (cols[0] || '').trim();
      if (uin && !existing.has(uin)) {
        existing.add(uin);
        added.push({
          uin,
          name: (cols[1] || '').trim(),
          note: cols.slice(2).join(' ').trim(),
          is_test: true,
          enabled: true,
        });
      }
    }
  });
  if (!added.length) {
    if (outEl) outEl.textContent = 'ℹ️ 粘贴的 UIN 均已存在于清单中，未重复追加。';
    return;
  }
  const tbody = document.getElementById('id-traders-tbody');
  const emptyRow = tbody.querySelector('tr.id-trader-empty');
  if (emptyRow) emptyRow.remove();
  tbody.insertAdjacentHTML('beforeend', added.map(buildIdentityTraderRowHtml).join(''));
  ta.value = '';
  updateIdentityTraderCount();
  if (outEl) outEl.textContent = `✅ 已批量追加 ${added.length} 条交易员 UIN（默认标记为在测交易员并启用），请点击「保存并热生效」。`;
}

function populateIdentityForm(raw) {
  const prof = (raw && (raw.identity_profile || raw.profile || raw.own_identity)) || raw || {};
  const merged = { ...DEFAULT_IDENTITY_CONFIG, ...prof };
  document.getElementById('id-canonical-name').value = merged.canonical_name || '华夏理财';
  document.getElementById('id-org-aliases').value = formatIdentityCsvList(merged.org_aliases);
  document.getElementById('id-product-prefixes').value = formatIdentityCsvList(merged.own_product_prefixes);
  document.getElementById('id-account-names').value = formatIdentityCsvList(merged.own_account_names);
  document.getElementById('id-bot-uins').value = formatIdentityCsvList(merged.own_bot_uins);
  document.getElementById('id-bot-name-patterns').value = formatIdentityCsvList(merged.own_bot_name_patterns);
  document.getElementById('id-external-lookalikes').value = formatIdentityCsvList(merged.external_lookalikes);
  document.getElementById('id-treat-test-as-own').checked = merged.treat_active_test_traders_as_own !== false;
  document.getElementById('id-enable-test-masks').checked = merged.enable_test_mask_aliases !== false;
  let traders = Array.isArray(merged.own_traders) ? merged.own_traders : [];
  if (!traders.length && Array.isArray(merged.own_trader_uins) && merged.own_trader_uins.length) {
    traders = merged.own_trader_uins.map(u => ({ uin: String(u), name: '', note: '', is_test: true, enabled: true }));
  }
  renderIdentityTraders(traders);
}

async function openIdentityModal() {
  const outEl = document.getElementById('id-save-output');
  if (outEl) outEl.textContent = '';
  const bulkEl = document.getElementById('id-bulk-uins');
  if (bulkEl) bulkEl.value = '';
  populateIdentityForm(DEFAULT_IDENTITY_CONFIG);
  document.getElementById('identity-modal')?.classList.add('open');
  try {
    const { ok, status, data } = await api.getIdentityConfig();
    if (!ok) {
      if (outEl) outEl.textContent = `⚠️ 读取当前身份配置失败（已显示默认值）: ${data?.error || status}`;
      return;
    }
    populateIdentityForm(data);
  } catch (err) {
    if (outEl) outEl.textContent = `⚠️ 读取身份配置异常（已显示默认值）: ${err}`;
  }
}

async function saveIdentityConfig() {
  const outEl = document.getElementById('id-save-output');
  const saveBtn = document.getElementById('id-save-btn');
  const ownTraders = [];
  const seenUins = new Set();
  const rows = document.querySelectorAll('#id-traders-tbody tr.id-trader-row');
  for (const tr of rows) {
    const uin = (tr.querySelector('.id-tr-uin')?.value || '').trim();
    const name = (tr.querySelector('.id-tr-name')?.value || '').trim();
    const note = (tr.querySelector('.id-tr-note')?.value || '').trim();
    const is_test = Boolean(tr.querySelector('.id-tr-test')?.checked);
    const enabled = Boolean(tr.querySelector('.id-tr-enabled')?.checked);
    if (!uin && !name && !note) continue;
    if (!uin) {
      outEl.textContent = '❌ 存在未填写 UIN 的交易员行，请补全必填 UIN 或删除该行。';
      tr.querySelector('.id-tr-uin')?.focus();
      return;
    }
    if (seenUins.has(uin)) {
      outEl.textContent = `❌ 检测到重复交易员 UIN：${uin}，请去重后再保存。`;
      tr.querySelector('.id-tr-uin')?.focus();
      return;
    }
    seenUins.add(uin);
    ownTraders.push({ uin, name, note, is_test, enabled });
  }
  const canonicalName = (document.getElementById('id-canonical-name')?.value || '').trim() || '华夏理财';
  const payload = {
    canonical_name: canonicalName,
    org_aliases: parseIdentityCsvList(document.getElementById('id-org-aliases')?.value),
    own_product_prefixes: parseIdentityCsvList(document.getElementById('id-product-prefixes')?.value),
    own_account_names: parseIdentityCsvList(document.getElementById('id-account-names')?.value),
    own_bot_uins: parseIdentityCsvList(document.getElementById('id-bot-uins')?.value),
    own_bot_name_patterns: parseIdentityCsvList(document.getElementById('id-bot-name-patterns')?.value),
    external_lookalikes: parseIdentityCsvList(document.getElementById('id-external-lookalikes')?.value),
    own_traders: ownTraders,
    own_trader_uins: ownTraders.filter(t => t.enabled).map(t => t.uin),
    treat_active_test_traders_as_own: Boolean(document.getElementById('id-treat-test-as-own')?.checked),
    enable_test_mask_aliases: Boolean(document.getElementById('id-enable-test-masks')?.checked),
    persist_env: Boolean(document.getElementById('id-persist-env')?.checked),
  };
  if (saveBtn) saveBtn.disabled = true;
  outEl.textContent = '⏳ 正在保存本方机构与交易员 UIN 配置并热生效...';
  try {
    const { ok, status, data } = await api.updateIdentityConfig(payload);
    if (!ok) {
      outEl.textContent = `❌ 保存失败: ${data?.error || status}`;
      return;
    }
    populateIdentityForm(data);
    const activeCnt = ownTraders.filter(t => t.enabled).length;
    outEl.textContent = `✅ 本方交易员 UIN 配置已热生效并持久化（启用 ${activeCnt} 人）！`;
    setTimeout(() => closeModal('identity-modal'), 800);
  } catch (err) {
    outEl.textContent = `❌ 保存异常: ${err}`;
  } finally {
    if (saveBtn) saveBtn.disabled = false;
  }
}

function closeModal(id) {
  document.getElementById(id)?.classList.remove('open');
}

function onMaskClick(e, id) {
  if (e.target && e.target.id === id) closeModal(id);
}

async function uploadTemplateFile() {
  const file = document.getElementById('import-file').files?.[0];
  if (!file) return alert('请先选择 .xlsx、.csv、.tsv 或 .txt 语料文件');
  await importMessages(file);
}

async function submitPastedBatch() {
  await importMessages(null);
}

async function importMessages(file) {
  if (isBusy || playback.running || !domainPartyState[currentDomain]) return;
  const text = document.getElementById('import-paste-text').value;
  if (!file && !text.trim()) return alert('请先粘贴语料');
  const resetBefore = document.getElementById('import-reset-chk').checked;
  const modal = document.getElementById('import-modal');
  const domain = currentDomain;
  let messages;
  setBusy(true, '正在校验导入内容…');
  try {
    const { ok, data } = file ? await api.parseImportFile(file.name, await file.arrayBuffer(), currentDomain)
      : await api.parseImportText(text, currentDomain);
    if (!ok || !Array.isArray(data.messages) || !data.messages.length) throw Error(data.error || '未读到有效消息');
    messages = data.messages;
  } catch (error) {
    const note = '导入失败，未发送消息。' + (error.message || '请重试');
    document.getElementById('send-hint').textContent = note;
    if (modal.classList.contains('open')) alert(note);
    return;
  } finally {
    setBusy(false);
  }
  if (!modal.classList.contains('open') || currentDomain !== domain) {
    document.getElementById('send-hint').textContent = '已取消导入，未发送消息';
    return;
  }
  if (file) document.getElementById('import-file').value = '';
  closeModal('import-modal');
  await playMessagesSequentially(messages, {domain, resetBefore, label: file ? '导入文件' : '粘贴批量语料'});
}

/* ==================== ES 四类主数据工作台（支持目录文件定时同步 / 业务库定时抽取 / 业务库实时直查） ==================== */
const SOURCE_MODE_LABELS_CN = {
  file_schedule: '模式: 文件定时同步',
  db_schedule: '模式: 数据库定时抽取',
  db_direct: '模式: 数据库实时直查',
};

function toggleEsConfigPanel() {
  document.getElementById('es-cfg-panel').classList.toggle('open');
}

function onEsSourceModeChange() {
  const mode = document.getElementById('es-cfg-source-mode')?.value || 'file_schedule';
  const fileBox = document.getElementById('es-file-cfg-box');
  const dbBox = document.getElementById('es-db-cfg-box');
  if (fileBox) fileBox.style.display = mode === 'file_schedule' ? 'grid' : 'none';
  if (dbBox) dbBox.style.display = (mode === 'db_schedule' || mode === 'db_direct') ? 'flex' : 'none';
}

function onMasterDbDialectChange() {
  const dialect = document.getElementById('es-db-dialect')?.value || 'mysql';
  const portEl = document.getElementById('es-db-port');
  if (portEl) {
    if (dialect === 'oracle' && (portEl.value === '3306' || !portEl.value)) portEl.value = '1521';
    else if (dialect === 'mysql' && (portEl.value === '1521' || !portEl.value)) portEl.value = '3306';
  }
}

function populateMasterDbForm(mdb) {
  if (!mdb || typeof mdb !== 'object') return;
  const setVal = (id, v) => {
    const el = document.getElementById(id);
    if (el && v !== undefined && v !== null) el.value = String(v);
  };
  setVal('es-db-dialect', mdb.dialect || 'mysql');
  setVal('es-db-host', mdb.host || '');
  setVal('es-db-port', mdb.port || (mdb.dialect === 'oracle' ? 1521 : 3306));
  setVal('es-db-name', mdb.dialect === 'sqlite' ? (mdb.sqlite_path || mdb.database || '') : (mdb.database || ''));
  setVal('es-db-service', mdb.service_name || '');
  setVal('es-db-sid', mdb.sid || '');
  setVal('es-db-user', mdb.user || '');
  setVal('es-db-ttl', mdb.cache_ttl_seconds ?? 30);
  const passEl = document.getElementById('es-db-pass');
  if (passEl) {
    passEl.value = '';
    passEl.placeholder = mdb.password_configured ? `已配置(${mdb.password_masked || '***'})` : '数据库密码';
  }
  const inactEl = document.getElementById('es-db-include-inactive');
  if (inactEl) inactEl.checked = Boolean(mdb.include_inactive);

  const tm = mdb.table_mappings || {};
  ['bond', 'institution', 'plan', 'product'].forEach((et) => {
    const m = tm[et] || {};
    setVal(`es-db-map-${et}-table`, m.table);
    setVal(`es-db-map-${et}-pk`, m.pk_column);
    setVal(`es-db-map-${et}-name`, m.name_column);
    setVal(`es-db-map-${et}-short`, m.short_name_column);
    setVal(`es-db-map-${et}-code`, m.code_column);
    setVal(`es-db-map-${et}-status`, m.status_column);
  });
}

function collectMasterDbFormPayload() {
  const dialect = document.getElementById('es-db-dialect')?.value || 'mysql';
  const dbNameOrPath = (document.getElementById('es-db-name')?.value || '').trim();
  const tableMappings = {};
  ['bond', 'institution', 'plan', 'product'].forEach((et) => {
    tableMappings[et] = {
      table: (document.getElementById(`es-db-map-${et}-table`)?.value || '').trim(),
      pk_column: (document.getElementById(`es-db-map-${et}-pk`)?.value || '').trim(),
      name_column: (document.getElementById(`es-db-map-${et}-name`)?.value || '').trim(),
      short_name_column: (document.getElementById(`es-db-map-${et}-short`)?.value || '').trim(),
      code_column: (document.getElementById(`es-db-map-${et}-code`)?.value || '').trim(),
      status_column: (document.getElementById(`es-db-map-${et}-status`)?.value || '').trim(),
    };
  });
  const out = {
    dialect,
    host: (document.getElementById('es-db-host')?.value || '').trim(),
    port: Number(document.getElementById('es-db-port')?.value || (dialect === 'oracle' ? 1521 : 3306)),
    database: dialect === 'sqlite' ? '' : dbNameOrPath,
    sqlite_path: dialect === 'sqlite' ? dbNameOrPath : '',
    service_name: (document.getElementById('es-db-service')?.value || '').trim(),
    sid: (document.getElementById('es-db-sid')?.value || '').trim(),
    user: (document.getElementById('es-db-user')?.value || '').trim(),
    include_inactive: Boolean(document.getElementById('es-db-include-inactive')?.checked),
    cache_ttl_seconds: Math.max(0, Number(document.getElementById('es-db-ttl')?.value || 0)),
    table_mappings: tableMappings,
  };
  const passVal = document.getElementById('es-db-pass')?.value || '';
  if (passVal) out.password = passVal;
  return out;
}

async function probeMasterDbConnection() {
  const msgEl = document.getElementById('es-db-probe-msg');
  if (msgEl) msgEl.textContent = '⏳ 正在探测业务数据库连接与四类表...';
  const masterDb = collectMasterDbFormPayload();
  const { ok, status, data } = await api.probeMasterDb(masterDb);
  if (!ok || !data || !data.ok) {
    if (msgEl) msgEl.textContent = `❌ 连接失败: ${(data && (data.error || data.detail)) || status}`;
    return;
  }
  const tblSummary = Object.entries(data.tables || {})
    .map(([k, v]) => `${ES_TYPE_NAMES_CN[k] || k}:${v.ok ? '✓' : '✗'}`)
    .join(' ');
  if (msgEl) msgEl.textContent = `✅ ${String(data.dialect || '').toUpperCase()} 连通 (${data.elapsed_ms || 0}ms) ${tblSummary}`;
}

async function loadEsStatus() {
  try {
    const { ok, data } = await api.getEsStatus(20);
    if (!ok) return;
    esStatusCache = data;
    const srcMode = data.source_mode || 'file_schedule';
    const modeBadge = document.getElementById('es-source-mode-badge');
    if (modeBadge) modeBadge.textContent = SOURCE_MODE_LABELS_CN[srcMode] || `模式: ${srcMode}`;
    const modeSel = document.getElementById('es-cfg-source-mode');
    if (modeSel) modeSel.value = srcMode;
    populateMasterDbForm(data.master_db);
    onEsSourceModeChange();

    document.getElementById('es-driver-badge').textContent = data.driver || 'es-local-index';
    document.getElementById('es-index-label').textContent = `${data.es_index || 'huaxia_entity_master'} (${data.total_documents || 0}条)`;
    document.getElementById('es-cfg-url').value = data.es_base_url || '';
    document.getElementById('es-cfg-index').value = data.es_index || 'huaxia_entity_master';
    document.getElementById('es-cfg-dir').value = data.sync_dir || '';
    const sched = data.sync_scheduler || {};
    document.getElementById('es-cfg-schedule').value = sched.schedule_raw || '';
    document.getElementById('es-cfg-require-ok').checked = Boolean(sched.require_ok_file);
    const schedBadge = document.getElementById('es-schedule-badge');
    if (schedBadge) {
      if (srcMode === 'db_direct') {
        const ttl = data.master_db && data.master_db.cache_ttl_seconds;
        schedBadge.textContent = ttl === 0 ? '直查: 实时0缓存' : `直查: TTL ${ttl ?? 30}s`;
      } else {
        schedBadge.textContent = sched.enabled ? `同步: ${sched.schedule_label || sched.schedule_raw}` : '同步: 手动';
      }
    }
    const counts = data.counts_by_type || {};
    const hist = data.sync_history || {};
    ['bond', 'institution', 'plan', 'product'].forEach((t) => {
      const cntEl = document.getElementById('es-cnt-' + t);
      if (cntEl) cntEl.textContent = counts[t] ?? 0;
      const metaEl = document.getElementById('es-meta-' + t);
      if (metaEl) {
        const h = hist[t];
        metaEl.textContent = h ? `${h.sync_date || ''} (${h.indexed_count}条${h.ok_file_present ? ' · .ok✓' : ''})` : '未同步';
      }
    });
    renderEsCatalogPreviewTable(esPreviewType);
  } catch (err) {
    console.error('loadEsStatus failed:', err);
  }
}

async function saveEsConnectionConfig() {
  const msgEl = document.getElementById('es-cfg-msg');
  msgEl.textContent = '正在保存配置...';
  const srcMode = document.getElementById('es-cfg-source-mode')?.value || 'file_schedule';
  const payload = {
    source_mode: srcMode,
    master_db: collectMasterDbFormPayload(),
    es_base_url: document.getElementById('es-cfg-url').value.trim(),
    es_index: document.getElementById('es-cfg-index').value.trim(),
    sync_dir: document.getElementById('es-cfg-dir').value.trim(),
    sync_schedule: document.getElementById('es-cfg-schedule').value.trim(),
    require_ok_file: document.getElementById('es-cfg-require-ok').checked,
    persist_env: true,
  };
  const keyVal = document.getElementById('es-cfg-key').value.trim();
  if (keyVal) payload.es_api_key = keyVal;
  const { ok, status, data } = await api.updateEsConfig(payload);
  if (!ok) {
    msgEl.textContent = '❌ ' + (data.error || status);
    return;
  }
  msgEl.textContent = `✅ 已生效 (${SOURCE_MODE_LABELS_CN[data.source_mode] || data.source_mode} · ${data.driver})`;
  await loadEsStatus();
}

async function syncFromMasterDb() {
  const toast = document.getElementById('es-sync-toast');
  toast.textContent = '⏳ 正在从行方业务数据库抽取四类主数据与业务主键...';
  const { ok, status, data } = await api.syncEs({ mode: 'database' });
  if (!ok) {
    toast.textContent = '❌ 业务库抽取失败: ' + ((data && data.error) || status);
    return;
  }
  toast.textContent = `✅ 业务库 (${String(data.dialect || '').toUpperCase()}) 同步完成：共入库 ${data.total_indexed ?? 0} 条主数据 (${data.elapsed_ms ?? 0}ms)`;
  await loadEsStatus();
  await runEsFuzzyQuery();
}

async function syncFromConfiguredDir() {
  const toast = document.getElementById('es-sync-toast');
  toast.textContent = '⏳ 正在从 ES_SYNC_DIR 抓取最新同步文件...';
  const { ok, status, data } = await api.syncEs({ mode: 'directory', replace_type: true });
  if (!ok) {
    toast.textContent = '❌ 目录抓取失败: ' + (data.error || status);
    return;
  }
  toast.textContent = `✅ 已同步 ${data.files_synced} 类文件，共入库 ${data.total_indexed} 条主数据 (${data.elapsed_ms}ms)`;
  await loadEsStatus();
  await runEsFuzzyQuery();
}

async function uploadEsSyncFiles() {
  const inp = document.getElementById('es-sync-files-input');
  const toast = document.getElementById('es-sync-toast');
  if (!inp.files || !inp.files.length) {
    alert('请选择 .txt 或 .zip 同步文件');
    return;
  }
  const files = Array.from(inp.files);
  const okStemSet = new Set(
    files.filter((f) => f.name.toLowerCase().endsWith('.ok')).map((f) => f.name.replace(/\.ok$/i, '').toLowerCase())
  );
  const nonOkFiles = files.filter((f) => !f.name.toLowerCase().endsWith('.ok'));
  if (!nonOkFiles.length) {
    toast.textContent = '⚠️ 请同时选择 .txt 数据文件或 .zip 压缩包';
    return;
  }
  let totalIndexed = 0;
  let syncedCount = 0;
  for (const f of nonOkFiles) {
    const buf = await f.arrayBuffer();
    const stem = f.name.replace(/\.txt$/i, '').toLowerCase();
    const okPresent = okStemSet.has(stem) ? '1' : '0';
    const { ok, status, data } = await api.uploadEsSyncFile(f.name, buf, { replaceType: '1', okPresent });
    if (!ok) {
      toast.textContent = `❌ ${f.name} 同步失败: ${data.error || status}`;
      return;
    }
    totalIndexed += data.total_indexed || 0;
    syncedCount += data.files_synced || 0;
  }
  inp.value = '';
  toast.textContent = `✅ 上传完成：同步 ${syncedCount} 类文件，共索引 ${totalIndexed} 条主数据`;
  await loadEsStatus();
  await runEsFuzzyQuery();
}

function previewEsCatalogType(etype) {
  esPreviewType = etype;
  ['bond', 'institution', 'plan', 'product'].forEach((t) => {
    document.getElementById('es-card-' + t)?.classList.toggle('selected', t === etype);
  });
  renderEsCatalogPreviewTable(etype);
  switchEsBottomTab('catalog');
}

function renderEsCatalogPreviewTable(etype) {
  document.getElementById('es-preview-type-lbl').textContent = ES_TYPE_NAMES_CN[etype] || etype;
  const rows = (esStatusCache && esStatusCache.previews && esStatusCache.previews[etype]) || [];
  const tbody = document.getElementById('es-catalog-preview-tbody');
  if (!rows.length) {
    tbody.innerHTML = `<tr><td colspan="5" style="text-align:center;color:var(--text-muted);padding:16px;">当前类别暂无已同步数据</td></tr>`;
    return;
  }
  tbody.innerHTML = rows.map((r) => `
    <tr>
      <td><span class="ent-badge ${escapeHtml(r.entity_type)}">${escapeHtml(r.entity_type_label)}</span></td>
      <td>${escapeHtml(r.full_name)}</td>
      <td>${r.short_name ? escapeHtml(r.short_name) : '<span style="color:var(--text-muted);">(简称留空)</span>'}</td>
      <td class="mono" style="color:#6EE7B7;">${escapeHtml(r.code)}${r.primary_key ? `<br><span style="font-size:10.5px;color:#93C5FD;">PK: ${escapeHtml(r.primary_key)}</span>` : ''}</td>
      <td class="mono" style="font-size:11px;color:var(--text-secondary);">${escapeHtml(r.sync_date || '')} · ${escapeHtml(r.source_file || '')}</td>
    </tr>
  `).join('');
}

function switchEsBottomTab(tab) {
  esBottomTab = tab;
  document.getElementById('es-tab-json').classList.toggle('active', tab === 'json');
  document.getElementById('es-tab-catalog').classList.toggle('active', tab === 'catalog');
  document.getElementById('es-raw-json').style.display = tab === 'json' ? 'block' : 'none';
  document.getElementById('es-catalog-preview-wrap').style.display = tab === 'catalog' ? 'block' : 'none';
}

function toggleEsTypeFilter(etype) {
  if (etype === 'ALL') {
    esSelectedTypes = [];
  } else {
    const idx = esSelectedTypes.indexOf(etype);
    if (idx >= 0) esSelectedTypes.splice(idx, 1);
    else esSelectedTypes.push(etype);
  }
  document.querySelectorAll('#es-type-filter-bar .es-filter-chip').forEach((btn) => {
    const k = btn.getAttribute('data-etype');
    btn.classList.toggle('active', k === 'ALL' ? esSelectedTypes.length === 0 : esSelectedTypes.includes(k));
  });
  runEsFuzzyQuery();
}

function runEsPreset(idx) {
  const customPresets = window.HUAXIA_FRONTEND_CONFIG?.esQueryPresets;
  const list = Array.isArray(customPresets) && customPresets.length ? customPresets : ES_QUERY_PRESETS;
  document.getElementById('es-query-input').value = list[idx] || list[0];
  esSelectedTypes = [];
  document.querySelectorAll('#es-type-filter-bar .es-filter-chip').forEach((btn) => {
    btn.classList.toggle('active', btn.getAttribute('data-etype') === 'ALL');
  });
  runEsFuzzyQuery();
}

function buildHighlightedQueryHtml(text, matches) {
  if (!matches || !matches.length) return escapeHtml(text);
  const sorted = [...matches].sort((a, b) => (b.score - a.score) || ((b.end - b.start) - (a.end - a.start)) || (a.start - b.start));
  const chosen = [];
  for (const m of sorted) {
    const dupPos = chosen.find((c) => c.start === m.start && c.end === m.end);
    if (dupPos) {
      dupPos.extraTips.push(`[${m.entity_type_label}·${m.matched_field_label}] ${m.full_name} (${m.code})`);
      continue;
    }
    if (chosen.some((c) => m.start < c.end && c.start < m.end)) continue;
    chosen.push({ ...m, extraTips: [`[${m.entity_type_label}·${m.matched_field_label}] 全称:${m.full_name} | 简称:${m.short_name || '—'} | 代码:${m.code}`] });
  }
  chosen.sort((a, b) => a.start - b.start);
  let cursor = 0;
  let html = '';
  for (const seg of chosen) {
    if (seg.start > cursor) html += escapeHtml(text.slice(cursor, seg.start));
    html += `<mark class="es-mark ${escapeHtml(seg.entity_type)}" title="${escapeHtml(seg.extraTips.join(' ； '))}">${escapeHtml(text.slice(seg.start, seg.end))}</mark>`;
    cursor = seg.end;
  }
  if (cursor < text.length) html += escapeHtml(text.slice(cursor));
  return html;
}

function clearEsFuzzyResult(message = '', failed = false) {
  const badge = document.getElementById('es-latency-badge');
  badge.textContent = message;
  badge.style.whiteSpace = failed ? 'normal' : '';
  badge.style.overflowWrap = failed ? 'anywhere' : '';
  for (const id of ['es-highlighted-text', 'es-matches-summary', 'es-matches-tbody', 'es-raw-json']) {
    document.getElementById(id).textContent = '';
  }
}

function invalidateEsQuery() {
  esInitialQueryPending = false;
  esRequestedQuery = null;
  clearEsFuzzyResult();
  document.getElementById('btn-es-run').disabled = false;
}

function clearEsQuery() {
  document.getElementById('es-query-input').value = '';
  invalidateEsQuery();
  document.getElementById('es-latency-badge').textContent = '等待检索';
  document.getElementById('es-matches-summary').textContent = '0 条命中';
  document.getElementById('es-raw-json').textContent = '{}';
}

function esQueryErrorLabel(status, data) {
  if (status === 422 || data?.source === 'input' || data?.reason === 'INVALID_INPUT') return '匹配输入有误，请检查查询内容';
  switch (data?.error) {
    case 'ES_TIMEOUT':
      switch (data.reason) {
        case 'ES_SEARCH_TIMEOUT': return 'ES 搜索超时';
        case 'ES_HTTP_TIMEOUT': return 'ES HTTP 超时';
        case 'ES_IO_TIMEOUT': return '等待 ES 响应超时';
        case 'MATCH_DEADLINE': return '匹配总时限超时';
        default: return 'ES 检索超时';
      }
    case 'ES_BUSY': return 'ES 检索服务繁忙';
    case 'ES_UNAVAILABLE': return 'ES 检索服务暂不可用';
    case 'ES_QUERY_FAILED':
      switch (data.reason) {
        case 'ES_HTTP_ERROR': return 'ES 接口报错（HTTP 请求失败）';
        case 'ES_ITEM_ERROR': return 'ES 接口报错（单项查询失败）';
        case 'ES_SHARD_FAILED': return 'ES 接口报错（分片查询失败）';
        case 'ES_BULK_ERROR': return 'ES 接口报错（主数据写入失败）';
        case 'ES_INVALID_RESPONSE': return 'ES 接口报错（响应格式异常）';
        default: return 'ES 接口报错（查询失败）';
      }
    case 'FUZZY_INTERNAL_ERROR': return '匹配程序异常';
    case 'MASTER_REFRESH_TIMEOUT': return '主数据刷新超时';
    case 'MASTER_REFRESH_FAILED': return '主数据刷新失败';
    case 'BROWSER_TIMEOUT': return '浏览器等待超时';
    case 'RECEIVER_TIMEOUT': return '接收端转发超时';
    case 'RECEIVER_UNAVAILABLE': return '接收端连接失败';
    case 'RECEIVER_INVALID_RESPONSE': return '接收端返回格式异常';
    case 'RECEIVER_ERROR': return '接收端返回错误';
  }
  if (status === 0) return '网络连接异常';
  if (status === 200) return '检索响应格式异常';
  if (status === 504) return '网关超时（HTTP 504）';
  if (status === 500) return '服务端错误（HTTP 500，原因未明）';
  return Number.isInteger(status) && status >= 400 && status <= 599 ? `检索失败（HTTP ${status}）` : '模糊匹配失败';
}

function esQueryError(status, data) {
  const parts = [`❌ ${esQueryErrorLabel(status, data)}`];
  const upstream = data?.upstream_status;
  if (Number.isInteger(upstream) && upstream >= 100 && upstream <= 599) parts.push(`上游 HTTP ${upstream}`);
  // 旧接口和网关可能只返回 HTTP 状态，没有重试标志。
  if (data?.retryable === true || (data?.retryable === undefined && [0, 200, 500, 502, 503, 504].includes(status))) {
    parts.push('请稍后重试');
  }
  const id = data?.request_id;
  if (typeof id === 'string' && /^[A-Za-z0-9._:-]{1,128}$/.test(id)) parts.push(`请求编号 ${id}`);
  return parts.join(' · ');
}

function readEsQuery() {
  const text = document.getElementById('es-query-input').value.trim();
  const body = { text, size: 10 };
  if (esSelectedTypes.length) body.entity_types = [...esSelectedTypes];
  return { body, key: JSON.stringify([text, [...esSelectedTypes].sort()]) };
}

async function runEsFuzzyQuery() {
  esInitialQueryPending = false;
  const query = readEsQuery();
  if (!query.body.text) return invalidateEsQuery();
  if (esRequestedQuery && esRequestedQuery.key !== query.key) invalidateEsQuery();
  const btn = document.getElementById('btn-es-run');
  if (btn && btn.disabled) return;

  // 同时只发一个请求，期间仅保留最后一次明确提交的查询。
  esRequestedQuery = query;
  btn.disabled = true;
  if (esActiveQuery) {
    clearEsFuzzyResult(esActiveQuery === query.key ? '检索中...' : '等待检索...');
    return;
  }

  try {
    while (esRequestedQuery) {
      const { body, key } = esRequestedQuery;
      esActiveQuery = key;
      clearEsFuzzyResult('检索中...');
      const { ok, status, data } = await api.fuzzyMatch(body, esStatusCache?.search_timeout_seconds)
        .catch(() => ({ ok: false, status: 0 }));
      if (!esRequestedQuery) return;
      if (esRequestedQuery.key !== readEsQuery().key) return invalidateEsQuery();
      if (esRequestedQuery.key !== key) continue;
      esRequestedQuery = null;
      if (!ok) {
        clearEsFuzzyResult(esQueryError(status, data), true);
      } else if (data?.error || !Array.isArray(data?.matches)
          || !data.matches.every(m => m && typeof m === 'object' && !Array.isArray(m))) {
        // 矛盾的成功报文不可信，不能沿用其中的旧错误或请求编号。
        clearEsFuzzyResult(esQueryError(200, { retryable: false }), true);
      } else {
        renderEsFuzzyResult(body.text, data);
      }
    }
  } catch {
    clearEsFuzzyResult(esQueryError(200), true);
  } finally {
    esActiveQuery = null;
    esRequestedQuery = null;
    btn.disabled = false;
  }
}

function renderEsFuzzyResult(text, data) {
  const badgeEl = document.getElementById('es-latency-badge');
  const matches = data.matches || [];
  badgeEl.textContent = `${data.driver || 'es'} · ${data.elapsed_ms ?? 0}ms · 候选词片 ${data.candidate_span_count ?? 0}`;
  document.getElementById('es-highlighted-text').innerHTML = buildHighlightedQueryHtml(text, matches);
  document.getElementById('es-matches-summary').textContent =
    `共识别 ${matches.length} 条命中（覆盖范围：${(data.searched_type_labels || []).join(' / ')}）`;

  const tbody = document.getElementById('es-matches-tbody');
  if (!matches.length) {
    tbody.innerHTML = `<tr><td colspan="7" style="text-align:center;color:var(--text-muted);padding:18px;">未命中任何主数据实体</td></tr>`;
  } else {
    tbody.innerHTML = matches.map((m) => {
      const hitName = m.matched_on === 'name';
      const hitAlias = m.matched_on === 'alias';
      const hitCode = m.matched_on === 'code';
      const stageCls = m.match_stage === 'exact' ? 'deal' : (m.match_stage === 'contains' ? 'quote' : '');
      const stageShort = String(m.match_stage_label || '').replace(/匹配|容错|代码/g, '').trim() || m.match_stage || '';
      const pkDisp = m.primary_key ? `<br><span style="font-size:10.5px;color:#93C5FD;">PK: ${escapeHtml(m.primary_key)}</span>` : '';
      return `
        <tr>
          <td style="white-space:nowrap;"><strong class="mono">${escapeHtml(m.text)}</strong><br><span class="mono" style="font-size:10.5px;color:var(--text-muted);">[${m.start}, ${m.end})</span></td>
          <td style="white-space:nowrap;"><span class="ent-badge ${escapeHtml(m.entity_type)}">${escapeHtml(m.entity_type_label)}</span></td>
          <td style="white-space:nowrap;"><span class="mini-badge ${stageCls}">${escapeHtml(m.matched_field_label)}${stageShort ? ' · ' + escapeHtml(stageShort) : ''}</span></td>
          <td><span class="${hitName ? 'matched-val-hl' : ''}">${escapeHtml(m.full_name || '—')}</span></td>
          <td><span class="${hitAlias ? 'matched-val-hl' : ''}">${m.short_name ? escapeHtml(m.short_name) : '—'}</span></td>
          <td class="mono" style="white-space:nowrap;"><span class="${hitCode ? 'matched-val-hl' : ''}">${escapeHtml(m.code || '—')}</span>${pkDisp}</td>
          <td class="mono" style="white-space:nowrap;">${Number(m.score || 0).toFixed(3)}</td>
        </tr>
      `;
    }).join('');
  }
  document.getElementById('es-raw-json').innerHTML = syntaxHighlight(data);
}

/* ==================== 数据库持久化台账 & 上下游接入监控工作区 (db_ops) ==================== */
async function refreshDbOpsWorkspace() {
  await Promise.all([
    loadDbStatsPanel(),
    loadPersistedInquiriesTable(),
    loadOutboxTable(),
    loadCollectorSourcesPanel(),
  ]);
}

async function loadDbStatsPanel() {
  const [{ ok: okDb, data: db }, { ok: okHlth, data: hlth }] = await Promise.all([
    api.getDbStats(),
    api.getHealth(),
  ]);
  if (okDb && db) {
    document.getElementById('db-driver-badge').textContent = db.enabled ? `${db.dialect.toUpperCase()} 在线` : '纯内存模式';
    document.getElementById('db-target-label').textContent = db.target || '';
    const t = db.tables || {};
    document.getElementById('kpi-sessions').textContent = t.hx_sessions ?? 0;
    document.getElementById('kpi-messages').textContent = t.hx_messages ?? 0;
    document.getElementById('kpi-inquiries').textContent = t.hx_inquiries ?? 0;
    document.getElementById('kpi-revisions').textContent = t.hx_inquiry_revisions ?? 0;
    document.getElementById('kpi-batches').textContent = t.hx_qidian_batches ?? 0;
    document.getElementById('kpi-outbox').textContent = t.hx_downstream_outbox ?? 0;
    const mqKpi = document.getElementById('kpi-mq-outbox');
    if (mqKpi) mqKpi.textContent = t.hx_mq_outbox ?? 0;
  }
  if (okHlth && hlth && hlth.downstream && hlth.downstream.endpoints) {
    const ep = hlth.downstream.endpoints;
    document.getElementById('ds-cfg-inquiry').value = ep.inquiry || '';
    document.getElementById('ds-cfg-deal').value = ep.deal || '';
    document.getElementById('ds-cfg-bq').value = ep.batch_quote || '';
    document.getElementById('ds-cfg-money').value = ep.money_result || '';
  }
}

async function loadPersistedInquiriesTable() {
  const seq = ++inquiryLoadSeq;
  const dom = document.getElementById('db-filter-domain').value;
  const dealFlag = document.getElementById('db-filter-deal').value;
  const bondCode = document.getElementById('db-filter-bond').value.trim();
  const { ok, data } = await api.queryInquiries({ domain: dom, isDeal: dealFlag, bondCode, limit: 50 });
  if (seq !== inquiryLoadSeq) return;
  const tbody = document.getElementById('db-inquiries-tbody');
  if (!ok || !data.items || !data.items.length) {
    const text = ok ? '暂无匹配的结构化询价/成交记录' : '读取台账失败，请刷新重试';
    tbody.innerHTML = `<tr><td colspan="7" style="text-align:center;color:var(--text-muted);padding:16px;">${text}</td></tr>`;
    return;
  }
  tbody.innerHTML = data.items.map((it) => `
    <tr style="cursor:pointer;" data-domain="${escapeHtml(it.domain)}" data-session="${escapeHtml(it.session_id)}" data-inquiry="${escapeHtml(it.inquiry_id)}"
        onclick="window.hxApp.inspectInquiryRevisions(this.dataset.domain, this.dataset.session, this.dataset.inquiry)">
      <td><span class="mini-badge">${it.domain === 'spot_bond' ? '现券' : '资金'}</span></td>
      <td class="mono">${escapeHtml(it.inquiry_id)} <span style="color:#93C5FD;">v${escapeHtml(it.version)}</span></td>
      <td>${escapeHtml(it.bond_name || it.bond_code || it.tenor || '—')}</td>
      <td>${escapeHtml(it.direction || '—')}</td>
      <td class="mono">${it.rate_or_yield != null ? escapeHtml(it.rate_or_yield) + '%' : '—'} / ${it.volume_or_amount_wan != null ? escapeHtml(it.volume_or_amount_wan) + '万' : '—'}</td>
      <td><span class="mini-badge ${it.is_deal ? 'deal' : 'quote'}">${escapeHtml(it.inquiry_status)}</span></td>
      <td class="mono" style="font-size:11px;color:var(--text-secondary);">${escapeHtml(it.session_id)}</td>
    </tr>
  `).join('');
}

async function inspectInquiryRevisions(domain, sessionId, inquiryId) {
  const seq = ++detailLoadSeq;
  const { ok, data } = await api.getInquiryRevisions(domain, sessionId, inquiryId);
  if (seq !== detailLoadSeq) return;
  const viewer = document.getElementById('db-detail-json');
  document.getElementById('db-detail-title').textContent = `询价单 [${inquiryId}] 数据库修订审计轨迹 (${(data.revisions || []).length} 次变更)`;
  viewer.innerHTML = syntaxHighlight(ok ? data : { error: 'LOAD_FAILED' });
}

async function loadOutboxTable() {
  const seq = ++outboxLoadSeq;
  const route = document.getElementById('outbox-filter-route').value;
  const status = document.getElementById('outbox-filter-status').value;
  const { ok, data } = await api.listDeliveries({ route, status, limit: 40 });
  if (seq !== outboxLoadSeq) return;
  const tbody = document.getElementById('db-outbox-tbody');
  if (!ok || !data.deliveries || !data.deliveries.length) {
    const text = ok ? '暂无 Outbox 投递记录' : '读取投递记录失败，请刷新重试';
    tbody.innerHTML = `<tr><td colspan="6" style="text-align:center;color:var(--text-muted);padding:16px;">${text}</td></tr>`;
    return;
  }
  tbody.innerHTML = data.deliveries.map((d) => {
    const stCls = d.status === 'delivered' ? 'deal' : (d.status === 'dead_letter' || d.status === 'failed' ? 'cancel' : 'quote');
    return `
      <tr>
        <td class="mono" title="${escapeHtml(d.delivery_id)}">${escapeHtml(d.delivery_id.slice(0, 12))}...</td>
        <td>${escapeHtml(d.route_cn)}</td>
        <td><span class="mini-badge ${stCls}">${escapeHtml(d.status)}</span></td>
        <td class="mono">${escapeHtml(d.attempts ?? 0)}/${escapeHtml(d.max_attempts ?? 8)} ${d.http_status ? `(HTTP ${escapeHtml(d.http_status)})` : ''}</td>
        <td class="mono" style="font-size:11px;">${escapeHtml(d.session_id)}</td>
        <td style="white-space:nowrap;">
          <button class="retry-btn" data-id="${escapeHtml(d.delivery_id)}" onclick="window.hxApp.inspectOutboxPayload(this.dataset.id)">报文</button>
          <button class="retry-btn" data-id="${escapeHtml(d.delivery_id)}" onclick="window.hxApp.manualRetryOutbox(this.dataset.id)">↻ 重推</button>
        </td>
      </tr>
    `;
  }).join('');
  window._latestOutboxList = data.deliveries;
}

function inspectOutboxPayload(deliveryId) {
  ++detailLoadSeq;
  const item = (window._latestOutboxList || []).find((x) => x.delivery_id === deliveryId);
  if (!item) return;
  document.getElementById('db-detail-title').textContent = `Outbox 投递报文详情 [${deliveryId.slice(0, 16)}]`;
  document.getElementById('db-detail-json').innerHTML = syntaxHighlight(item);
}

async function manualRetryOutbox(deliveryId) {
  const seq = ++detailLoadSeq;
  const { ok, status, data } = await api.retryDelivery(deliveryId);
  if (!ok) {
    alert('重推失败: ' + (data.error || status));
    return;
  }
  await loadOutboxTable();
  await loadDbStatsPanel();
  if (seq !== detailLoadSeq) return;
  document.getElementById('db-detail-title').textContent = `Outbox 手工重推结果 [${deliveryId.slice(0, 16)}]`;
  document.getElementById('db-detail-json').innerHTML = syntaxHighlight(data.delivery || data);
}

async function saveDownstreamEndpoints() {
  const msgEl = document.getElementById('ds-save-msg');
  msgEl.textContent = '正在保存...';
  const { ok, status, data } = await api.updateDownstreamConfig({
    inquiry_url: document.getElementById('ds-cfg-inquiry').value.trim(),
    deal_url: document.getElementById('ds-cfg-deal').value.trim(),
    batch_quote_url: document.getElementById('ds-cfg-bq').value.trim(),
    money_result_url: document.getElementById('ds-cfg-money').value.trim(),
  });
  msgEl.textContent = ok ? '✅ 下游接口配置已更新并持久化入库' : `❌ ${data.error || status}`;
}

async function loadCollectorSourcesPanel() {
  const { ok, data } = await api.getQidianSources();
  if (!ok) return;
  document.getElementById('qidian-ingest-mode-sel').value = data.qidian_ingest_mode || 'sync';
  const rt = (data.routing && data.routing.source_domains) || {};
  document.getElementById('qidian-routing-json').value = JSON.stringify(rt);
  const sources = data.sources || [];
  const box = document.getElementById('qidian-sources-summary');
  box.textContent = sources.length
    ? `活跃采集席位 (${sources.length})：` + sources.map((s) => `${s.source_id}[${s.capture_status || 'ok'}·${s.default_domain || '默认域'}]`).join(' ， ')
    : '当前暂无企点/QTrade 采集端上报批次心跳';
}

async function saveCollectorRouting() {
  const msgEl = document.getElementById('qidian-save-msg');
  let parsedMap = {};
  try {
    const raw = document.getElementById('qidian-routing-json').value.trim();
    parsedMap = raw ? JSON.parse(raw) : {};
    if (!parsedMap || typeof parsedMap !== 'object' || Array.isArray(parsedMap)) throw new TypeError();
  } catch (_e) {
    msgEl.textContent = '❌ 席位映射必须为合法 JSON 对象，如 {"seat-01":"spot_bond"}';
    return;
  }
  const { ok, status, data } = await api.updateQidianRouting({
    qidian_ingest_mode: document.getElementById('qidian-ingest-mode-sel').value,
    source_domains: parsedMap,
  });
  msgEl.textContent = ok ? '✅ 上游接入模式与席位业务域路由已入库生效' : `❌ ${data.error || status}`;
  if (ok) await loadCollectorSourcesPanel();
}

/* ==================== 事件绑定与启动引导 ==================== */
function bindKeyboardAndGlobals() {
  document.getElementById('msg-input')?.addEventListener('keydown', (e) => {
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
      e.preventDefault();
      sendChatMessage(composerRole);
    }
  });

  document.getElementById('es-query-input')?.addEventListener('input', invalidateEsQuery);
  document.getElementById('es-query-input')?.addEventListener('keydown', (e) => {
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
      e.preventDefault();
      runEsFuzzyQuery();
    }
  });

  document.getElementById('import-paste-text')?.addEventListener('keydown', (e) => {
    if (e.key === 'Tab') {
      e.preventDefault();
      const ta = e.target;
      const start = ta.selectionStart;
      const end = ta.selectionEnd;
      ta.value = ta.value.substring(0, start) + '\t' + ta.value.substring(end);
      ta.selectionStart = ta.selectionEnd = start + 1;
    }
  });

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      closeModal('import-modal');
      closeModal('config-modal');
      closeModal('conn-modal');
      closeModal('identity-modal');
    }
  });

  window.hxApp = {
    loadEarlierTurns,
    buildTerminalSessionId,
    capSessionId,
    switchDomain,
    previewSessionId,
    commitPartyChange,
    onManualSessionIdChange,
    resetCurrentSession,
    selectComposerRole,
    sendChatMessage: () => sendChatMessage(composerRole),
    simulateQuickRound,
    selectFocusedBond,
    selectMqStreamEvent,
    selectMoneyMqTopicTab,
    onStepDelayChange,
    togglePlaybackPause,
    stopPlayback,
    runPresetSequential,
    refreshDeliveries,
    selectDeliveryTab,
    copyPreJson,
    openImportModal,
    openConfigModal,
    openIdentityModal,
    saveIdentityConfig,
    addIdentityTraderRow,
    removeIdentityTraderRow,
    bulkAppendIdentityUins,
    openConnectionModal,
    saveConnectionConfig,
    probeWorkflow,
    saveWorkflowsConfig,
    closeModal,
    onMaskClick,
    uploadTemplateFile,
    submitPastedBatch,
    toggleEsConfigPanel,
    onEsSourceModeChange,
    onMasterDbDialectChange,
    probeMasterDbConnection,
    saveEsConnectionConfig,
    syncFromConfiguredDir,
    syncFromMasterDb,
    uploadEsSyncFiles,
    previewEsCatalogType,
    switchEsBottomTab,
    toggleEsTypeFilter,
    runEsPreset,
    clearEsQuery,
    runEsFuzzyQuery,
    refreshDbOpsWorkspace,
    loadPersistedInquiriesTable,
    inspectInquiryRevisions,
    loadOutboxTable,
    inspectOutboxPayload,
    manualRetryOutbox,
    saveDownstreamEndpoints,
    saveCollectorRouting,
  };
}

async function bootstrapSeparatedApp() {
  bindKeyboardAndGlobals();
  setPlaybackDelay(playback.stepDelayMs);
  syncDownloadLinks();
  const cfgDefault = window.HUAXIA_FRONTEND_CONFIG?.defaultDomain;
  if (cfgDefault === 'spot_bond' || cfgDefault === 'money_market') {
    currentDomain = cfgDefault;
  }
  applyDomainUI(currentDomain);
  async function connect() {
    const health = await checkBackendHealth();
    if (!health || !(await api.getMeta()).ok) {
      if (health) {
        document.getElementById('status-pill').classList.add('offline');
        document.getElementById('backend-status-text').textContent = '测试接口未授权或不可用，请检查后端连接';
      }
      setTimeout(connect, 30000);
      return;
    }
    mqConsumer.start();
    await loadPresets();
    await loadSessionHistory();
    refreshDeliveries(false);
    loadEsStatus();
    setInterval(checkBackendHealth, 8000);
  }
  await connect();
}

bootstrapSeparatedApp();
