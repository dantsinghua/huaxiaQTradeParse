// 联网只读消息与服务端模式。页面开关只决定当前视图，不启停任务或重写配置。
(() => {
  'use strict';
  const labels = { money_market: '资金', spot_bond: '现券', es_fuzzy: '仅模糊匹配' };
  const statuses = {
    queued: '排队中', running: '解析中', unknown: '结果待核对',
    succeeded: '已完成', failed: '处理失败', waiting_file: '等待补件', skipped: '已跳过',
  };
  const entry = document.getElementById('live-enter');

  // 复用原页的空面板与样式。影子树的相同字段 ID 和事件处理不影响本地解析。
  const dialog = document.createElement('dialog');
  dialog.setAttribute('aria-label', '联网测试');
  dialog.style.cssText = 'position:fixed;inset:0;margin:0;padding:0;border:0;width:100%;height:100%;max-width:none;max-height:none;color:inherit;background:var(--bg-base)';
  const host = document.createElement('div');
  host.id = 'live-host';
  dialog.append(host);
  const root = host.attachShadow({ mode: 'open' });
  root.innerHTML = `
    <style>
      :host { height:100%;display:flex;flex-direction:column; }
      [hidden] { display:none!important }
      .session-bar,.topbar-actions { flex-wrap:wrap; }
      .topbar-actions { min-width:0; max-width:100%; }
      #live-channel { display:block; min-width:0; max-width:min(42vw,460px); overflow:hidden; text-overflow:ellipsis; }
      #live-resolve,#live-recheck { align-self:flex-start; margin-top:12px; }
      .session-meta,.meta-chip { min-width:0; max-width:100%; overflow-wrap:anywhere; }
      .meta-chip b { color:var(--text-primary); font-weight:500; }
      #live-id { color:#93c5fd; }
      .preset-strip { flex-wrap:wrap; }
      #live-conversation { flex:1; min-width:118px; max-width:100%; }
      #live-settings { flex:none; margin-bottom:14px; border-radius:var(--radius-xl); }
      #live-summary { border:0; border-top:1px solid var(--border-subtle); font-size:11.5px; color:var(--text-secondary); }
      #live-warning { font-size:12px; color:#FCD34D; margin-bottom:8px; }
      .mode-boundary { font-size:11.5px; color:var(--text-muted); text-align:center; margin:6px 0 12px; }
      .msg-row { cursor:pointer; }
      .live-reply,.live-file { font-size:11.5px; color:var(--text-secondary); max-width:100%; overflow-wrap:anywhere; }
      .live-reply { background:none; border:0; padding:3px; color:#93c5fd; cursor:pointer; }
      .live-reply:disabled { cursor:default; }
      #live-selected { white-space:normal; overflow-wrap:anywhere; }
      .msg-header { flex-wrap:wrap; }
      .msg-header span { overflow-wrap:anywhere; }
      .msg-bubble { overflow-wrap:anywhere; }
      .msg-row:focus-visible { outline:2px solid var(--self-primary); }
      #live-progress { overflow-wrap:anywhere; font-size:13px; color:var(--text-secondary); }
      #live-progress-title { margin-bottom:8px; }
      #live-progress .msg-bubble { margin-top:12px; max-width:100%; }
      @media(max-width:1060px) {
        :host { height:auto;min-height:100%; }
        #chat-list { max-height:60vh; }
      }
    </style>
    <div class="aurora-bg"><div class="aurora-orb orb-1"></div><div class="aurora-orb orb-2"></div></div>
    <header class="topbar">
      <div class="brand-group">
        <div class="test-switcher" role="group" aria-label="测试模式">
          <button class="test-btn" id="live-exit" aria-label="返回本地测试" aria-pressed="false" autofocus>本地测试</button>
          <button class="test-btn" id="live-current" aria-pressed="true">联网测试</button>
        </div>
        <div class="domain-switcher" role="group" aria-label="新消息解析模式" aria-describedby="live-lock">
          <button id="live-mode-spot_bond" class="domain-btn" disabled>现券解析</button>
          <button id="live-mode-money_market" class="domain-btn money-active" disabled>资金解析</button>
          <button id="live-mode-es_fuzzy" class="domain-btn es-active" disabled>模糊匹配</button>
        </div>
        <div class="brand-title"><div class="brand-logo">华</div><span>华夏理财|语料解析测试验证</span></div>
      </div>
      <div class="topbar-actions">
        <span class="ws-pill" id="live-channel" role="status">正在读取通道</span>
      </div>
    </header>
    <main class="workspace" id="chat-workspace">
      <section class="chat-column glass-panel">
        <div class="session-bar">
          <div class="session-meta">
            <span class="meta-chip">我方 <b id="live-our">—</b></span>
            <span class="meta-chip">对手 <b id="live-peer">—</b></span>
            <span class="meta-chip id-chip">ID <b class="mono" id="live-id">—</b></span>
          </div>
        </div>
        <div class="preset-strip">
          <label class="preset-label" for="live-conversation">上报会话</label>
          <select class="mini-ctrl-select" id="live-conversation" disabled><option>暂无消息</option></select>
          <button class="ghost-btn" id="live-older" hidden>更早消息</button>
          <button class="ghost-btn" id="live-follow" disabled>暂停跟随</button>
        </div>
        <div class="chat-stream" id="chat-list"></div>
        <div class="session-bar" id="live-summary">
          <span>消息只读 · 点击气泡查看本轮解析</span><span class="mini-badge" id="live-selected"></span>
        </div>
      </section>
      <section class="inspector-column">
        <div class="session-bar glass-panel" id="live-settings">
          <div class="card-title"><span class="spark"></span>新消息解析模式</div>
          <span id="live-lock" class="mini-badge" role="status">等待同步</span>
        </div>
        <p id="live-warning" role="status" hidden></p>
      </section>
    </main>`;
  root.prepend(document.querySelector('head style').cloneNode(true));
  const get = id => root.getElementById(id);
  const pane = inspectorTemplates.business.cloneNode(false);
  const chat = get('chat-list');
  const picker = get('live-conversation');
  const progress = document.createElement('section');
  progress.id = 'live-progress';
  progress.className = 'inspector-card glass-panel';
  progress.innerHTML = `<h3 id="live-progress-title" class="card-title"></h3>
    <div id="live-progress-note"></div><p class="msg-bubble" id="live-progress-text"></p>
    <button class="btn-clear" id="live-resolve" type="button" hidden>已核对，解除等待</button>
    <button class="ghost-btn" id="live-recheck" type="button" hidden>重新查询原任务</button>`;
  const panels = { progress };
  root.querySelector('.inspector-column').append(pane);

  function resetPanels() {
    // 换通道或权限失效时丢弃旧卡片、隐藏详情和监听闭包。
    const business = inspectorTemplates.business.cloneNode(true);
    const es = inspectorTemplates.fuzzy.cloneNode(true);
    es.id = 'live-es';
    es.className = 'domain-inspector-group';
    panels.money_market = business.querySelector('#money-inspector-group');
    panels.spot_bond = business.querySelector('#spot-inspector-group');
    panels.es_fuzzy = es;
    pane.replaceChildren(...business.children, es, progress);
    // 克隆卡片中的全局 onclick 指向本地页，必须改为只读当前快照。
    pane.querySelectorAll('[onclick]').forEach(button => button.removeAttribute('onclick'));
    for (const [key, source] of [['spot', 'delivery-json'], ['mm', 'mm-raw-json'], ['es', 'es-raw-json']]) {
      const id = `btn-copy-${key}-json`;
      get(id).onclick = () => copyPreJson(source, id, root);
    }
    bindOutputButtons();
  }

  const modeButtons = Object.fromEntries(Object.keys(labels).map(key => [key, get('live-mode-' + key)]));
  const rooms = new Map();
  const view = { root, sessionKey: '', domain: '', turns: [], selected: -1, renderDeliveries };
  let state = null;
  let cursor = 0;
  let current = null;
  let selected = null;
  let following = true;
  let syncing = true;
  let online = false;
  let changing = false;
  let resolving = false;
  // 只提交一次当前修订；确认请求超时也仅回查，不自动重试。
  const submitted = new WeakSet();
  const pendingReviews = new WeakSet();
  const failedReviews = new WeakSet();
  let generation = 0;
  let timer = 0;
  let activeRead = null;

  function warning(text) {
    get('live-warning').textContent = text;
    get('live-warning').hidden = !text;
  }

  function mayReview() {
    return dialog.open && online && !syncing && !changing && !resolving && state?.can_switch === true &&
      selected?.status === 'unknown' && current?.stream === state.stream_id &&
      current.records.get(selected.id) === selected;
  }

  function showReviewControls() {
    const allowed = mayReview();
    get('live-resolve').hidden = !allowed || submitted.has(selected);
    // 重新进入时，上一页面的核对请求可能仍在途。允许只读查询，保留防重提交标记。
    get('live-recheck').hidden = !allowed || !(failedReviews.has(selected) || pendingReviews.has(selected));
    if (selected?.status === 'unknown') {
      get('live-progress-title').textContent = failedReviews.has(selected)
        ? '核对未确认，请重新查询原任务'
        : submitted.has(selected) ? '核对已提交，等待原任务状态' : statuses.unknown;
    }
  }

  function showControls() {
    showReviewControls();
    const busy = state?.busy > 0;
    const disabled = !online || syncing || changing || resolving || busy || !state?.can_switch;
    for (const [mode, button] of Object.entries(modeButtons)) {
      button.classList.toggle('active', mode === state?.mode);
      button.setAttribute('aria-pressed', String(mode === state?.mode));
      button.disabled = disabled;
    }
    const lock = get('live-lock');
    lock.textContent = resolving ? '正在核对' : changing ? '正在切换' : !online ? '等待连接' : syncing ? '正在同步'
      : busy ? `${state.busy} 条未完成 · 模式锁定` : !state.can_switch ? '仅查看' : '仅对新消息生效';
    lock.className = 'mini-badge ' + (disabled ? 'quote' : 'fast-path');
    const channel = get('live-channel');
    channel.textContent = !online ? '联测通道未连接' : `${state.channel || '联测通道'} · ${labels[state.mode]} v${state.version}`;
    channel.title = channel.textContent;
    channel.classList.toggle('connected', online);
  }

  function resetFeed() {
    resetPanels();
    rooms.clear();
    current = selected = null;
    cursor = 0;
    picker.replaceChildren(new Option('暂无消息', ''));
    picker.disabled = true;
    const empty = document.createElement('div');
    empty.className = 'empty-state';
    empty.textContent = '等待接收上报消息';
    chat.replaceChildren(empty);
    view.turns = [];
    view.inquiryHistory = [];
    view.activeInquiry = null;
    view.selected = -1;
    get('live-follow').disabled = true;
    get('live-older').hidden = true;
    for (const id of ['live-our', 'live-peer', 'live-id']) get(id).textContent = '—';
    showResult(null);
  }

  function applyState(next) {
    if (!next?.enabled || !next.stream_id || !Object.hasOwn(labels, next.mode) ||
        !Number.isSafeInteger(next.version) || !Number.isSafeInteger(next.busy) || next.busy < 0) {
      throw Error('INVALID_STATE');
    }
    const changed = next.stream_id !== state?.stream_id;
    if (changed) resetFeed();
    state = next;
    online = true;
    return changed;
  }

  function sessionLabel(room) {
    const ev = room.last;
    const target = ev.message_type === 'group' ? `群聊 ${ev.counterparty || ev.group_id}` : ev.counterparty;
    const identity = [ev.collector_id, ev.channel, ev.account_id, target, ev.counterparty_institution,
      ev.counterparty_type, ev.session_id].filter(Boolean).join(' / ');
    return identity + (room.unread ? `  (新 ${room.unread})` : '');
  }

  function receive(batch) {
    let redraw = false;
    for (const event of batch) {
      let room = rooms.get(event.conversation_id);
      if (!room) {
        const option = new Option('', event.conversation_id);
        room = { option, stream: state.stream_id, records: new Map(), last: event, unread: 0 };
        rooms.set(event.conversation_id, room);
        if (picker.disabled) picker.replaceChildren();
        picker.disabled = false;
        picker.add(option);
      }
      const old = room.records.get(event.id);
      if (old && old.seq >= event.seq) continue;
      const v = event.turn?.ui_view;
      if (v && !v.role_label) v.role_label = event.message_direction === 'sent' ? '我方' : '对手方';
      room.records.set(event.id, event);
      if (event.position >= room.last.position) room.last = event;
      if (room === current) redraw = true;
      if (!old && (room !== current || !following)) room.unread++;
      room.option.textContent = sessionLabel(room);
    }
    if (!current && rooms.size) {
      const latest = [...rooms.values()].reduce((a, b) => a.last.position > b.last.position ? a : b);
      choose(latest);
    } else if (redraw) {
      renderChat();
    }
  }

  function choose(room) {
    if (!room || room === current) return;
    if (current) {
      current.saved = { id: selected?.id, following, drawLimit, scrollTop: chat.scrollTop };
    }
    current = room;
    picker.value = room.option.value;
    view.sessionKey = room.option.value;
    selected = null;
    following = room.saved?.following ?? true;
    chat.replaceChildren();
    drawLimit = room.saved?.drawLimit ?? PAGE_SIZE;
    renderChat(room.saved?.id);
    if (!following) chat.scrollTop = room.saved.scrollTop;
  }

  function setFollow(value) {
    following = value;
    if (value && current) {
      current.unread = 0;
      current.option.textContent = sessionLabel(current);
    }
    const button = get('live-follow');
    button.disabled = !current;
    button.textContent = value ? '暂停跟随' : '定位最新' + (current?.unread ? ` (${current.unread})` : '');
    button.setAttribute('aria-pressed', String(!value));
  }

  function liveFuzzyFailure(event) {
    if (event?.mode !== 'es_fuzzy' || !['failed', 'succeeded'].includes(event.status)) return null;
    if (event.fuzzy_error) return event.fuzzy_error;
    if (event.error || event.status === 'failed' || !Array.isArray(event.es_result?.matches)) {
      return { error: event.error };
    }
    return null;
  }

  function makeRow(event, index) {
    const fuzzyFailure = liveFuzzyFailure(event);
    const message = event.raw_text || event.turn?.ui_view?.raw_text || '（非文本消息）';
    const sender = event.sender_name || (event.message_direction === 'sent' ? event.our_party : event.counterparty);
    let row;
    if (!fuzzyFailure && event.turn?.ui_view) {
      const turn = event.turn;
      const v = { ...turn.ui_view, raw_text: message, sender_name: sender, message_direction: event.message_direction };
      row = buildTurnRowElement({ ...turn, ui_view: v }, index);
    } else {
      const sent = event.message_direction === 'sent';
      row = document.createElement('div');
      row.className = 'msg-row ' + (sent ? 'sent' : 'received');
      row.innerHTML = `<div class="msg-header"><span class="role-badge">${sent ? '我方发送' : '对手接收'}</span><span></span></div>
        <div class="msg-bubble"></div><div class="msg-foot"><span class="mini-badge"></span></div>`;
      row.querySelector('.msg-header span:last-child').textContent = sender || '—';
      row.querySelector('.msg-bubble').textContent = message;
      const badge = row.querySelector('.msg-foot span');
      if (fuzzyFailure) {
        badge.textContent = esQueryErrorLabel(undefined, fuzzyFailure);
        badge.title = esQueryError(undefined, fuzzyFailure);
        badge.style.whiteSpace = 'normal';
        badge.style.overflowWrap = 'anywhere';
      } else {
        badge.textContent = event.error === 'MESSAGE_OUT_OF_ORDER' ? '迟到消息 · 未采用'
          : event.error === 'MESSAGE_PREVIOUS_FAILED' ? '前序解析失败 · 已跳过'
          : Array.isArray(event.es_result?.matches)
          ? `模糊匹配 · 命中 ${event.es_result.matches.length} 条`
          : statuses[event.status] || '等待结果';
      }
      if (fuzzyFailure || event.status === 'failed' || event.error === 'MESSAGE_PREVIOUS_FAILED') badge.classList.add('risk');
    }
    if (event.reply_to_message_id) {
      const link = document.createElement('button');
      link.type = 'button';
      link.className = 'live-reply';
      link.textContent = '↩ 引用 ' + event.reply_to_message_id;
      link.onclick = e => {
        e.stopPropagation();
        if (current?.records.get(event.id) !== event) return;
        const target = current.records.get(event.reply_to_id);
        if (!target) return;
        setFollow(false);
        selected = null;
        drawLimit = current.records.size;
        renderChat();
        selectEvent(target);
        chat.querySelector('.msg-row.selected')?.scrollIntoView({ block: 'nearest' });
      };
      row.querySelector('.msg-bubble').before(link);
    }
    if (event.attachments?.length) {
      const files = document.createElement('span');
      files.className = 'live-file';
      files.textContent = '附件　' + event.attachments.map(item => item.name || item.type || '文件').join('、');
      row.querySelector('.msg-bubble').after(files);
    }
    row.dataset.messageId = event.message_id;
    row.dataset.key = event.id;
    row.dataset.sequence = event.seq;
    row.tabIndex = 0;
    row.setAttribute('role', 'button');
    const header = row.querySelector('.msg-header');
    const mode = document.createElement('span');
    mode.className = 'mini-badge ' + ({ money_market: 'deal', spot_bond: 'fast-path', es_fuzzy: 'quote' })[event.mode];
    mode.textContent = `${labels[event.mode]} v${event.version}`;
    header.append(mode);
    if (event.occurred_at_ms || event.received_at_ms) {
      const time = document.createElement('span');
      time.className = 'mono';
      const date = new Date(event.occurred_at_ms || event.received_at_ms);
      const options = { hour12: false, timeZone: 'Asia/Shanghai' };
      time.textContent = date.toLocaleTimeString('zh-CN', options);
      const sequence = event.sequence_text ?? event.sequence ?? '—';
      time.title = date.toLocaleString('zh-CN', options) + (event.source_sequence_text != null
        ? ' · 采集序号 ' + sequence + ' · 原表序号 ' + event.source_sequence_text
        : ' · 源序号 ' + sequence);
      header.append(time);
    }
    row.onclick = () => {
      if (current?.records.get(event.id) !== event) return;
      if (selected === event && window.getSelection()?.toString()) return;
      setFollow(false);
      selectEvent(event);
    };
    row.onkeydown = e => {
      if (e.target === row && (e.key === 'Enter' || e.key === ' ')) {
        e.preventDefault();
        row.click();
      }
    };
    return row;
  }

  function selectEvent(event) {
    const rows = chat.querySelectorAll('.msg-row');
    rows.forEach((row, i) => {
      const active = row.dataset.key === event.id;
      row.classList.toggle('selected', active);
      row.setAttribute('aria-pressed', String(active));
      if (active) view.selected = i;
    });
    if (selected !== event) {
      selected = event;
      showResult(event);
    }
  }

  // 通道的解析模式和右侧正在看的历史消息完全独立。仅替换变更过的气泡。
  const PAGE_SIZE = 100;
  let drawLimit = PAGE_SIZE;
  function renderChat(restoreId) {
    const ordered = [...current.records.values()].sort((a, b) =>
      a.version - b.version || a.occurred_at_ms - b.occurred_at_ms ||
      Number(BigInt(a.sequence_text ?? a.sequence ?? 0) - BigInt(b.sequence_text ?? b.sequence ?? 0)) ||
      a.position - b.position);
    const last = ordered[ordered.length - 1];
    const focus = !following && current.records.get(restoreId ?? selected?.id) || last;
    get('live-our').textContent = last.our_party || last.account_id || '—';
    get('live-peer').textContent = last.counterparty || '—';
    get('live-id').textContent = last.session_id || '—';
    const anchor = chat.scrollTop;
    if (!following) {
      // 阅读历史时不能因为新增消息把正在看的消息从列表头挤掉。
      drawLimit = Math.max(drawLimit, ordered.length - ordered.indexOf(focus));
    }
    const entries = ordered.slice(-drawLimit);
    get('live-older').hidden = entries.length === ordered.length;
    const old = new Map([...chat.querySelectorAll('.msg-row')].map(el => [el.dataset.key, el]));
    let at = 0;
    function place(node) {
      const currentNode = chat.children[at++];
      if (currentNode !== node) chat.insertBefore(node, currentNode || null);
    }
    entries.forEach((event, i) => {
      if (event.restarted_after_failure || (i && entries[i-1].version < event.version)) {
        const text = event.restarted_after_failure ? '前序解析失败，从本条开始新会话，不沿用之前的业务状态'
          : `后续消息切至${labels[event.mode]} · v${event.version}`;
        const marker = chat.children[at]?.classList.contains('mode-boundary') ? chat.children[at] : document.createElement('div');
        marker.className = 'mode-boundary';
        marker.textContent = text;
        place(marker);
      }
      let row = old.get(event.id);
      if (!row || row.dataset.sequence !== String(event.seq)) row = makeRow(event, i);
      // 引用目标可能在后续页才补到，按最新会话索引重新判断。
      if (event.reply_to_message_id) row.querySelector('.live-reply').disabled = !current.records.has(event.reply_to_id);
      place(row);
    });
    while (chat.children.length > at) chat.lastElementChild.remove();
    view.turns = entries.map(e => e.turn);
    view.inquiryHistory = ordered.map(e => e.turn).filter(Boolean);
    selectEvent(focus);
    if (view.activeInquiry) highlightInquiryTurns(view.activeInquiry, view);
    setFollow(following);
    chat.scrollTop = following ? chat.scrollHeight : anchor;
  }

  function showResult(event) {
    view.activeInquiry = null;
    let kind = 'progress';
    const fuzzyFailure = liveFuzzyFailure(event);
    if (!fuzzyFailure && event?.status === 'succeeded') {
      if (event.mode === 'es_fuzzy' && event.es_result) kind = 'es_fuzzy';
      else if (event.turn?.ui_view && event.turn.domain === event.mode) kind = event.mode;
    }
    for (const [name, panel] of Object.entries(panels)) panel.style.display = kind === name ? 'flex' : 'none';
    view.domain = kind;
    pane.scrollTop = 0;
    get('live-selected').textContent = event ? `本条 · ${labels[event.mode]} v${event.version} · ${event.message_id}` : '';
    if (event?.restarted_after_failure) get('live-selected').textContent += ' · 失败后新会话';
    if (kind === 'progress') {
      highlightInquiryTurns(null, view);
      const status = fuzzyFailure ? 'failed' : event?.status;
      get('live-progress-title').textContent = !event ? '等待新消息' : statuses[status] || '等待结果';
      get('live-progress-text').textContent = event?.raw_text || '';
      get('live-progress-text').hidden = !event?.raw_text;
      const stage = event?.stage && parseStages[event.stage];
      let error = typeof event?.error === 'string' && /^[A-Z0-9_]{1,80}$/.test(event.error) ? event.error : '';
      if (error === 'MESSAGE_OUT_OF_ORDER') error = '早于本会话已处理的消息，未送入解析';
      if (error === 'DIFY_QUOTA_EXHAUSTED') error = '模型额度已耗尽，本条未采用。请在额度恢复后从完整会话重新验证。';
      if (error === 'MESSAGE_PREVIOUS_FAILED') error = '同会话前序解析失败，本条已跳过。请从完整消息开始新会话。';
      if (event?.mode === 'es_fuzzy') {
        error = fuzzyFailure ? esQueryError(undefined, fuzzyFailure)
          : error === 'NO_SEARCHABLE_TEXT' ? '没有可检索的文本' : '';
      }
      get('live-progress-note').textContent = event
        ? [`消息编号 ${event.message_id}`, stage, error].filter(Boolean).join(' · ')
        : '联测通道的消息与结果将在此显示。';
    } else if (kind === 'es_fuzzy') {
      highlightInquiryTurns(null, view);
      renderEsFuzzyResult(event.raw_text || '', event.es_result, root);
    } else {
      renderTurnResult(event.turn, view);
    }
    showReviewControls();
  }

  // 本条输出及各路明细均来自已保存的联网快照，不调用本地的刷新、重试或配置入口。
  const deliveryTabs = ['mq_ws', 'current', 'inquiry', 'deal', 'batch_quote'];
  function renderDeliveries(turn, tab = 'current') {
    const all = turn.downstream_deliveries || [];
    const data = { current: all, mq_ws: turn.mq_deliveries || [] };
    for (const key of deliveryTabs) {
      if (!(key in data)) data[key] = all.filter(record => record.route === key);
      get('cnt-' + key).textContent = data[key].length;
      get('rp-' + key).classList.toggle('active', key === tab);
    }
    get('delivery-summary').textContent = `本条测试快照 · ${data[tab].length} 条记录 · 未向正式下游投递`;
    get('delivery-json').innerHTML = syntaxHighlight(data[tab].map(e => e.payload ?? e));
  }
  function bindOutputButtons() {
    for (const key of deliveryTabs) {
      get('rp-' + key).onclick = () => {
        if (selected?.turn) renderDeliveries(selected.turn, key);
      };
    }
    get('rp-mq_ws').firstChild.textContent = 'MQ 记录 ';
    const refresh = get('spot-downstream-card').querySelector('.card-header .ghost-btn:not([id])');
    refresh.textContent = '刷新记录';
    refresh.onclick = () => { if (!changing && !resolving) startSync(); };
    get('es-tab-json').onclick = () => switchEsBottomTab('json', root);
    get('es-tab-catalog').onclick = async () => {
      switchEsBottomTab('catalog', root);
      const snapshot = selected;
      const ticket = generation;
      const type = snapshot.es_result.matches?.[0]?.entity_type || 'bond';
      const tbody = get('es-catalog-preview-tbody');
      tbody.replaceChildren();
      try {
        const response = await fetch('/api/es/status?preview=20', { cache: 'no-store' });
        if (!response.ok) throw Error('ES_UNAVAILABLE');
        const catalog = await response.json();
        if (snapshot === selected && ticket === generation) renderEsCatalogPreviewTable(type, root, catalog);
      } catch {
        if (snapshot === selected && ticket === generation) {
          const cell = tbody.insertRow().insertCell();
          cell.colSpan = 5;
          cell.textContent = '测试目录暂不可用，当前匹配结果已保留。';
        }
      }
    };
  }

  picker.onchange = () => choose(rooms.get(picker.value));
  chat.onscroll = () => {
    if (following && chat.scrollHeight - chat.scrollTop - chat.clientHeight > 40) setFollow(false);
  };
  get('live-older').onclick = () => {
    setFollow(false);
    const bottom = chat.scrollHeight - chat.scrollTop;
    drawLimit += PAGE_SIZE;
    renderChat();
    chat.scrollTop = chat.scrollHeight - bottom;
  };
  get('live-follow').onclick = () => {
    if (following) setFollow(false);
    else {
      following = true;
      drawLimit = PAGE_SIZE;
      renderChat();
    }
  };
  pane.addEventListener('click', event => {
    if (event.target.closest('[data-inquiry-id]')) setFollow(false);
  });

  // 一个活动读请求、一代页面。关闭、重新进入或切换模式时作废旧响应。
  function invalidate() {
    ++generation;
    clearTimeout(timer);
    activeRead?.abort();
    activeRead = null;
    return generation;
  }
  function valid(ticket) {
    return dialog.open && ticket === generation;
  }
  async function request(path, body) {
    const controller = new AbortController();
    if (!body) activeRead = controller;
    const timeout = setTimeout(() => controller.abort(), body ? 60000 : 30000);
    try {
      const options = { cache: 'no-store', signal: controller.signal };
      if (body) Object.assign(options, {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'X-Tester-Live': '1' },
        body: JSON.stringify(body),
      });
      const resp = await fetch('/api/live/' + path, options);
      if (resp.status === 401 || resp.status === 403) throw Error('NO_ACCESS');
      if (resp.status === 404) throw Error('UNCONFIGURED');
      const data = await resp.json();
      if (data.enabled === false) throw Error('UNCONFIGURED');
      if (!resp.ok && !(body && resp.status === 409)) throw Error('UNAVAILABLE');
      return data;
    } finally {
      clearTimeout(timeout);
      if (activeRead === controller) activeRead = null;
    }
  }
  function schedule(ticket, delay) {
    if (valid(ticket)) timer = setTimeout(() => poll(ticket), delay);
  }
  async function poll(ticket) {
    try {
      if (!online) {
        const initial = await request('state');
        if (!valid(ticket)) return;
        applyState(initial);
      }
      const after = cursor;
      const batch = await request(`events?after=${after}&limit=${PAGE_SIZE}&stream_id=${encodeURIComponent(state.stream_id)}`);
      if (!valid(ticket)) return;
      const switched = applyState(batch.state);
      if ((switched && after) || batch.next_cursor < after) {
        resetFeed();
        syncing = true;
        showControls();
        schedule(ticket, 0);
        return;
      }
      if (!Array.isArray(batch.events) || !Number.isSafeInteger(batch.next_cursor) ||
          (batch.has_more && batch.next_cursor === after)) throw Error('BAD_CURSOR');
      receive(batch.events);
      cursor = batch.next_cursor;
      syncing = batch.has_more;
      warning('');
      showControls();
      schedule(ticket, batch.has_more ? 0 : 1000);
    } catch (error) {
      if (!valid(ticket)) return;
      online = false;
      if (error.message === 'NO_ACCESS' || error.message === 'UNCONFIGURED') {
        state = null;
        resetFeed();
      }
      warning(error.message === 'NO_ACCESS' ? '当前没有联测通道访问权限。'
        : error.message === 'UNCONFIGURED'
        ? '当前服务未配置联网测试。可返回本地继续测试。'
        : '同步中断，已保留上次结果。正在重连，可随时返回本地。');
      showControls();
      schedule(ticket, 2500);
    }
  }
  function startSync() {
    const ticket = invalidate();
    online = false;
    syncing = true;
    changing = resolving = false;
    showControls();
    poll(ticket);
  }

  // 增量同步无更新不能证明旧状态仍有效。人工回查精确修订，不移动当前游标。
  progress.querySelector('#live-recheck').onclick = async () => {
    const snapshot = selected;
    const afterFailure = failedReviews.has(snapshot);
    if (!mayReview() || !(afterFailure || pendingReviews.has(snapshot))) return;
    const stream = state.stream_id;
    const ticket = invalidate();
    resolving = true;
    showControls();
    try {
      const batch = await request(`events?after=${snapshot.seq - 1}&limit=1&stream_id=${encodeURIComponent(stream)}`);
      if (!valid(ticket) || selected !== snapshot) return;
      const latest = batch.events?.[0];
      if (afterFailure && batch.state?.stream_id === stream && batch.state.enabled && batch.state.can_switch === true &&
          latest?.id === snapshot.id && latest.seq === snapshot.seq && latest.status === 'unknown') {
        failedReviews.delete(snapshot);
        submitted.delete(snapshot);
      }
    } catch {
      if (valid(ticket)) warning('原任务查询失败，请稍后再查。');
    } finally {
      if (valid(ticket)) startSync();
    }
  };

  function mayResolve() {
    return mayReview() && !submitted.has(selected);
  }

  progress.querySelector('#live-resolve').onclick = async () => {
    const snapshot = selected;
    if (!mayResolve() || !confirm('请先核对原任务，确认后将其记为未取得结果，不会重新解析或投递。是否继续？')) return;
    if (snapshot !== selected || !mayResolve()) return;
    const ticket = invalidate();
    submitted.add(snapshot);
    pendingReviews.add(snapshot);
    resolving = true;
    showControls();
    showResult(snapshot);
    try {
      const result = await request('resolve', {
        stream_id: state.stream_id, id: snapshot.id, seq: snapshot.seq, confirmed: true,
      });
      if (!valid(ticket)) return;
      if (result.error) warning('该条任务已变化，正在回查原结果。');
    } catch {
      // 离开页面后只标记原快照失败，不向新页面写入任何响应。
      failedReviews.add(snapshot);
      if (valid(ticket)) warning('核对结果未确认，正在回查原任务，不会重复提交。');
    } finally {
      pendingReviews.delete(snapshot);
      if (valid(ticket)) startSync();
    }
  };

  async function changeMode(mode) {
    if (modeButtons[mode].disabled || mode === state.mode) return;
    const ticket = invalidate();
    changing = true;
    showControls();
    try {
      const bytes = crypto.getRandomValues(new Uint8Array(16));
      const operation_id = Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
      const result = await request('mode', { mode, operation_id, version: state.version, stream_id: state.stream_id });
      if (!valid(ticket)) return;
      syncing = applyState(result.state);
      warning(result.error === 'MODE_BUSY' ? '联网消息仍在处理，请在完成后手动切换。'
        : result.error ? '模式已更新，请核对当前模式。' : '');
    } catch {
      if (!valid(ticket)) return;
      online = false;
      warning('切换结果未确认，正在读取当前模式，不会重复提交。');
    } finally {
      if (valid(ticket)) {
        changing = false;
        showControls();
        schedule(ticket, 900);
      }
    }
  }

  for (const [mode, button] of Object.entries(modeButtons)) button.onclick = () => changeMode(mode);
  entry.onclick = () => {
    if (dialog.open) return;
    if (location.hash !== '#live') history.replaceState(history.state, '', '#live');
    document.body.append(dialog);
    dialog.showModal();
    entry.setAttribute('aria-expanded', 'true');
    startSync();
  };
  function leave() {
    if (!dialog.open) return;
    invalidate();
    dialog.close();
    dialog.remove();
    entry.setAttribute('aria-expanded', 'false');
    if (location.hash === '#live') history.replaceState(history.state, '', domainHashes[currentDomain]);
    entry.focus({ preventScroll: true });
  }
  get('live-exit').onclick = leave;
  dialog.oncancel = event => {
    event.preventDefault();
    leave();
  };
  resetFeed();
  window.addEventListener('hashchange', () => {
    if (location.hash === '#live') entry.click();
    else leave();
  });
  if (location.hash === '#live') entry.click();
})();
