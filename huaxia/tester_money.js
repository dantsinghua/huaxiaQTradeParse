// 本地、联网与跑批使用同一套列序、单位和逐笔展示。此处只读原始解析快照。
(() => {
  'use strict';

  const columns = [
    '发送方', '接收方', '序号', '消息时间', '消息内容', '意图', '交易方向', '回购方向', '期限',
    '我方报价', '我方报量', '对方报价', '对方报量', '成交价格', '成交量', '本方户', '对方户',
    '清算速度', '押券要求', '债券代码', '债券简称', '是否可质押', '折扣'
  ];
  const rates = new Set(['我方报价', '对方报价', '成交价格', '折扣']);
  const widths = [84,78,56,163,218,69,78,85,82,88,91,88,91,89,86,135,135,92,161,128,130,99,80];
  const firstField = columns.indexOf('意图');
  const ranges = [['消息',0], ['量价',firstField], ['成交',columns.indexOf('成交价格')], ['押券',columns.indexOf('押券要求')]];
  const labels = {passed:'一致', failed:'不一致', excluded:'复核排除', empty:'无核验字段',
                  extra:'多出实测', unparsed:'未解析', unlabeled:'未标注'};
  const css = `
    .money-result {
      min-width:0;max-width:100%;color:#e3eafa;font-size:13px;line-height:1.5;
      --money-line:rgba(180,202,235,.15);--money-muted:#a2b4cd;
    }
    .money-result .money-bar,.money-result .money-jumps,.money-result .money-title {
      display:flex;align-items:center;gap:6px;flex-wrap:wrap;
    }
    .money-result .money-bar { justify-content:space-between;gap:10px;margin-bottom:10px; }
    .money-result .money-title { font-size:13.5px;color:#f8fafc;font-weight:600; }
    .money-result .money-title::before {
      content:"";width:8px;height:8px;transform:rotate(45deg);border-radius:2px;
      background:linear-gradient(115deg,#58dbef,#8b8eff);margin-right:4px;
    }
    .money-result .money-title span { font-size:11.5px;font-weight:400;color:var(--money-muted); }
    .money-result button {
      cursor:pointer;border:1px solid var(--money-line);border-radius:8px;background:#ffffff06;
      font:inherit;font-size:12px;font-weight:500;color:#c5d1e5;padding:4px 9px;
    }
    .money-result button:hover,.money-result button:focus-visible,.money-result button[aria-pressed=true] {
      background:#3b82f629;color:#bae6fd;border-color:#60a5fa57;
    }
    .money-result .money-unit { font-size:11.5px;color:var(--money-muted);margin-bottom:8px; }
    .money-result .money-scroll { width:100%;overflow:auto;max-height:390px;
      border:1px solid var(--money-line);border-radius:10px;scrollbar-color:#425c7e #0b1326; }
    .money-result .money-table {
      font:12px/1.5 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;
      border-collapse:separate;border-spacing:0;table-layout:fixed;font-variant-numeric:tabular-nums;
    }
    .money-table thead th,.money-table tbody td {
      border:0;border-bottom:1px solid #ffffff10;text-align:left;
      padding:8px 9px;white-space:pre-wrap;overflow-wrap:anywhere;vertical-align:top;
    }
    .money-table thead th,.money-table thead th:nth-child(n) {
      position:sticky;top:0;z-index:2;width:auto;color:#adc1dc;background:#17243d;
      font-size:11.5px;white-space:nowrap;font-weight:600;
    }
    .money-table tbody td { color:#e2e8f0;background:#101b30; }
    .money-table .money-even td { background:#132039; }
    .money-table tr[data-kind=gold] td { background:#1d1f3a;color:#d9d2ff; }
    .money-table th:first-child,.money-table td:first-child { position:sticky;left:0;
      border-right:1px solid #324866;z-index:1; }
    .money-table thead th:first-child { z-index:3; }
    .money-table td:first-child::before { content:attr(data-label);display:block;font-size:11px;
      color:#9dc5ff;white-space:nowrap;margin-bottom:3px; }
    .money-table tr[data-kind=gold] td:first-child::before { color:#c4b5fd; }
    .money-table tbody tr[data-kind] td.diff { background:#401f33;color:#fecdd3;box-shadow:inset 0 -2px #fb7185; }
    .money-table .money-used { display:block;color:#7dd3fc;font-size:11px; }
    .money-result .money-notes { display:grid;gap:6px;padding-top:8px;overflow-wrap:anywhere;font-size:12px; }
    .money-result .money-notes:empty {display:none;}
    .money-result .money-note { color:#a9bbd3;white-space:pre-wrap; }
    .money-result .money-note[data-status=failed] { color:#fda4af; }
    .money-result .money-note[data-status=passed] { color:#6ee7bd; }
    .money-result .money-note[data-status=excluded],.money-result .money-note[data-risk] { color:#fcd685; }
    .money-result .money-more { display:block;margin:10px auto 0; }
    #details .money-result { padding:12px 13px;border-radius:12px;background:#0c1526;border:1px solid var(--money-line); }
  `;

  const present = v => v != null && String(v).trim() !== '';
  const fields = columns.slice(firstField);
  // 旧快照仅有我方/对方标记时，按双方互为收发补齐展示，不回写原消息。
  const recipient = (sender, receiver) => present(receiver) ? receiver
    : sender === '我方' ? '对方' : sender === '对方' ? '我方' : '';
  // 跑批按实测列逐项展示。实时页的旧快照缺少逐行关联，原有报价沿用询价展示。
  function intentLabel(text, view) {
    const label = String(text ?? '').replace(/回购市场报价|市场行情/g, '行情');
    if (!view || !label.includes('行情')) return label;
    const rows = view.money_rows || [];
    const published = view.money_row_links?.length === rows.length && rows.some(r => r['意图'] === '行情');
    return published ? label : label.replace(/行情/g, '询价');
  }
  const hasData = values => fields.some(name => present(values[name]));
  function quoteRate(value) {
    // 仅补足两位小数，避免 toFixed 对精细报价舍入。
    const text = String(value).trim();
    if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(text)) return text;
    const [whole, fraction = ''] = text.split('.');
    return whole + '.' + fraction.padEnd(2, '0') + '%';
  }

  function ticketLabel(row) {
    if (row.ticket_label) return row.ticket_label;
    const condition = row.ticket_condition;
    if (condition?.field === 'single_amount_wan' && condition.unit === '万元') {
      const op = {gt:'>', gte:'≥', lt:'<', lte:'≤'}[condition.operator];
      const value = condition.value;
      if (typeof op === 'string' && Number.isFinite(value) && value > 0) {
        return '单笔' + op + (value >= 10000 ? value / 10000 + '亿' : value + '万');
      }
    }
    if (row.min_ticket_wan != null) {
      const value = Number(row.min_ticket_wan);
      if (Number.isFinite(value) && value > 0) {
        return '单笔≥' + (value >= 10000 ? value / 10000 + '亿' : value + '万');
      }
      return '单笔' + row.min_ticket_wan + '万起';
    }
    return row.independent_offer && row.amount_wan == null && !present(row['我方报量']) &&
      !present(row['对方报量']) && !row.ticket_condition ? '未设起量' : '';
  }

  const display = (field, value) => {
    if (!present(value)) return '—';
    if (field === '意图') return intentLabel(value);
    const text = String(value);
    return rates.has(field) && /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(text.trim()) ? text.trim() + '%' : text;
  };

  function make(tag, cls, text) {
    const el = document.createElement(tag);
    if (cls) el.className = cls;
    if (text != null) el.textContent = text;
    return el;
  }

  function styles(root) {
    const owner = root instanceof ShadowRoot ? root : document.head;
    if (!owner.querySelector('style[data-money-style]')) {
      const style = make('style','',css);
      style.dataset.moneyStyle = '';
      owner.append(style);
    }
  }

  function render(panel, details, {message, compare = false} = {}) {
    styles(panel.getRootNode());
    panel.classList.add('money-result');
    const bar = make('div','money-bar');
    const title = make('div','money-title','资金结果');
    title.append(make('span','','共 ' + details.length + ' 项'));
    const jumps = make('div','money-jumps');
    bar.append(title, jumps);
    const scroller = make('div','money-scroll');
    scroller.tabIndex = 0;
    scroller.setAttribute('role','region');
    scroller.setAttribute('aria-label','资金结果，横向滚动查看全部字段');
    // 实时页切换询价时复用表格节点，重建表头和明细，保持辅助技术和焦点的引用。
    const table = panel.id === 'mm-result-table' && panel.querySelector('.money-table') || make('table','money-table');
    table.replaceChildren();
    table.setAttribute('aria-label',compare ? '资金标注与实测结果' : '资金解析结果');
    const group = make('colgroup');
    for (const w of widths) {
      const col = make('col');
      col.style.width = w + 'px';
      group.append(col);
    }
    const tableWidth = widths.reduce((a,b) => a+b,0);
    table.style.width = tableWidth + 'px';
    table.append(group);
    const header = table.createTHead().insertRow();
    for (const name of columns) {
      const th = make('th','',name);
      th.scope = 'col';
      header.append(th);
    }
    const lastGroup = ranges[ranges.length - 1][1];
    const tailWidth = widths.slice(lastGroup).reduce((a,b) => a+b,0);
    for (const [name,index] of ranges) {
      const jump = make('button','',name);
      jump.type = 'button';
      jump.title = '定位至' + columns[index];
      jump.setAttribute('aria-pressed', String(!index));
      jump.onclick = () => {
        for (const other of jumps.children) other.setAttribute('aria-pressed', String(other === jump));
        // 末组铺满冻结列右侧，否则滚到最右还会露出上一个字段的一截。
        const extra = Math.max(0, scroller.clientWidth - widths[0] - tailWidth);
        table.style.width = tableWidth + extra + 'px';
        for (let i = lastGroup; i < widths.length; i++) {
          group.children[i].style.width = widths[i] + extra / (widths.length - lastGroup) + 'px';
        }
        let target = index;
        if (name === '量价' && panel.dataset.scope) {
          // 单笔详情已显示方向与期限，小屏优先定位有值的一方价量。
          // 整轮和跑批仍从“意图”开始，方便逐列比对同一档的实测与标注。
          const own = details.some(({actual:r}) => r && (present(r['我方报价']) || present(r['我方报量'])));
          const firstQuote = columns.indexOf(own ? '我方报价' : '对方报价');
          const required = widths[0] + widths.slice(index, firstQuote + 2).reduce((a,b) => a+b, 0);
          if (scroller.clientWidth < required) target = firstQuote;
        }
        const start = header.cells[target].getBoundingClientRect().left - table.getBoundingClientRect().left;
        scroller.scrollLeft = target ? start - header.cells[0].offsetWidth : 0;
      };
      jumps.append(jump);
    }
    scroller.append(table);
    const unit = make('div','money-unit','报价、成交价格和折扣以百分比显示，数量单位为万元。');
    const notes = make('div','money-notes');
    const more = make('button','money-more');
    more.type = 'button';
    panel.replaceChildren(bar, unit, scroller, notes);
    const meta = message && {'发送方':message.sender,'接收方':message.receiver,
                            '序号':message.seq,'消息时间':message.time,'消息内容':message.text};

    function append(item, index) {
      const {actual = {}, gold = {}, used = {}, bad = [], source, reason, status} = item;
      const body = table.createTBody();
      const different = new Set(bad);
      if (different.has('债券代码或简称')) {
        different.add('债券代码');
        different.add('债券简称');
      }
      const number = index + 1;
      function line(kind, values) {
        const row = body.insertRow();
        row.dataset.kind = kind;
        if (item.inquiryId) row.dataset.owner = item.inquiryId;
        row.setAttribute('aria-label','第 ' + number + ' 档' + (kind === 'gold' ? '行方标注' : '实测结果'));
        row.classList.toggle('money-even', index % 2 === 1);
        for (const [i,field] of columns.entries()) {
          const cell = row.insertCell();
          const origin = meta && i < firstField ? meta : values;
          const value = field === '接收方' ? recipient(origin['发送方'],origin[field]) : origin[field];
          const isQuoteCol = kind === 'actual' && (field === '我方报价' || field === '对方报价') && present(value);
          const offer = isQuoteCol && values.independent_offer;
          const hasTicket = isQuoteCol && Boolean(values.ticket_label || values.ticket_condition || values.min_ticket_wan != null);
          cell.textContent = offer ? quoteRate(value) : display(field, value);
          if (offer || hasTicket) {
            const label = ticketLabel(values);
            if (label) cell.append(make('span','money-used',label));
          }
          if (i === 0) cell.dataset.label = panel.dataset.scope && details.length === 1 ? '实测'
            : '#' + number + (kind === 'gold' ? ' 标注' : ' 实测');
          if (different.has(field)) cell.classList.add('diff');
          if (kind === 'actual' && Object.hasOwn(used,field) &&
              display(field, used[field]) !== display(field, value)) {
            cell.append(make('span','money-used','核对取值 ' + display(field,used[field])));
          }
        }
      }
      if (compare && (hasData(gold) || reason || status === 'empty')) line('gold',gold);
      const hasActual = hasData(actual);
      if (hasActual) line('actual',actual);
      const risk = actual._risk || actual['风险标记'];
      const info = [
        labels[status], status === 'failed' && !hasActual ? '无对应实测' : '',
        bad.length ? '差异字段 ' + bad.join('、') : '',
        reason ? '复核原因 ' + reason : '', source ? '核对来源 ' + source : '',
        risk ? '风险标记 ' + risk : ''
      ].filter(Boolean);
      if (info.length) {
        const note = make('div','money-note','#' + number + '　' + info.join('　·　'));
        note.dataset.status = status || '';
        if (risk) note.dataset.risk = '';
        notes.append(note);
      }
    }

    let offset = 0;
    function next() {
      const end = Math.min(details.length,offset + 20);
      while (offset < end) {
        append(details[offset], offset);
        offset++;
      }
      if (offset < details.length) {
        more.textContent = '继续查看（剩余 ' + (details.length - offset) + ' 项）';
        if (!more.parentElement) panel.append(more);
      } else more.remove();
    }
    more.onclick = next;
    next();
  }

  // 会话中的同一轮可能产生多笔询价，一笔询价也可能跨多轮。只按完整编号、
  // 会话代次和历史位置选取行，不拿相似的期限、价格或表格下标推断业务关联。
  function sameSnapshot(turn, anchor) {
    return turn?.domain === anchor?.domain && turn.session_id === anchor.session_id &&
      (turn.session_epoch || '') === (anchor.session_epoch || '') &&
      (turn === anchor || (Number.isInteger(turn.turn_no) && turn.turn_no <= anchor.turn_no));
  }

  function selectInquiry(anchor, item, history) {
    const id = item.inquiry_id;
    const quotes = new Set([item.quote_id, item.business_quote_id, ...(item.related_quote_ids || [])].filter(Boolean));
    const linked = row => row.inquiry_id ? row.inquiry_id === id : quotes.has(row.quote_id);
    const sources = new Set([item.created_message_id, item.updated_message_id, ...(item.source_message_ids || [])].filter(Boolean));
    let source, selectedRows;
    for (const turn of history) {
      if (!sameSnapshot(turn, anchor) || !turn.ui_view || (source && source.turn_no > turn.turn_no)) continue;
      const v = turn.ui_view;
      const entry = (v.money_inquiries || []).find(value => value.inquiry_id === id);
      if (entry?.version != null && item.version != null && entry.version !== item.version) continue;
      const links = v.money_row_links?.length === v.money_rows?.length ? v.money_row_links || [] : [];
      const rows = (v.money_rows || []).filter((_, i) => links[i] && linked(links[i]));
      const direct = sources.has(v.message_id) || entry?.is_current_turn;
      if (!rows.length && !direct) continue;
      // 没有明细的沟通轮次不能把上一笔无关询价带过来。
      if (!rows.length && source && selectedRows.length && !entry?.is_current_turn) continue;
      source = turn;
      selectedRows = rows;
    }
    const v = source?.ui_view || {};
    const deals = (v.repo_deals || []).filter(linked);
    const collaterals = (v.money_collaterals || []).filter(linked);
    const refs = new Set([id, ...quotes, ...deals.map(d => d.deal_id), ...collaterals.map(cc => cc.record_id)].filter(Boolean));
    const risk = list => (list || []).filter(f => !f.target_ref || refs.has(f.target_ref) ||
      refs.has(String(f.target_ref).split('#')[0]));
    const names = new Set([item.our_account_raw, item.counterparty_account_raw, item.counterparty_institution_raw,
      ...collaterals.flatMap(group => (group.bond_items || []).flatMap(b => [b.bond_code,b.bond_name_raw]))].filter(Boolean));
    const matches = (v.es_entities?.items || []).filter(hit =>
      [hit.raw_text,hit.matched_text,hit.raw_mention,hit.matched_value,hit.code,hit.short_name,hit.full_name].some(name => names.has(name)));
    return {
      ...source, domain: 'money_market', detailFor: item, anchorNo:anchor.turn_no,
      business_rows: (source?.business_rows || []).filter(linked),
      parser: {...source?.parser, risk_flags: risk(source?.parser?.risk_flags)},
      risk_flags: risk(source?.risk_flags), review_flags: risk(source?.review_flags),
      ui_view: {
        ...v, ...item, role_label:v.role_label, message_direction:v.message_direction,
        money_rows: selectedRows || [],
        money_row_links: selectedRows?.length ? (v.money_row_links || []).filter(linked) : [],
        money_collaterals: collaterals, repo_deals: deals,
        money_amendments: (v.money_amendments || []).filter(a => refs.has(a.target_id)),
        money_quotes: (v.money_quotes || []).filter(linked),
        es_entities: {...v.es_entities, count:matches.length, items:matches},
      },
    };
  }

  function showTurn(root, turn) {
    const v = turn?.ui_view;
    const rows = v?.money_rows;
    const item = turn?.detailFor;
    let panel = root.getElementById('mm-result-table');
    if (!rows?.length && !item) {
      panel?.remove();
      return;
    }
    if (!panel) {
      panel = make('section','inspector-card glass-panel');
      panel.id = 'mm-result-table';
      root.getElementById('mm-inquiry-detail').after(panel);
    }
    panel.dataset.scope = item?.inquiry_id || '';
    if (!rows?.length) {
      render(panel, []);
      panel.querySelector('.money-scroll').hidden = true;
      panel.querySelector('.money-jumps').hidden = true;
      panel.querySelector('.money-unit').textContent = '本笔询价暂无可核对的关联明细。返回本轮解析可查看整轮结果。';
      return;
    }
    const links = v.money_row_links?.length === rows.length ? v.money_row_links : [];
    render(panel, rows.map((actual, i) => ({
      actual: links.length ? actual : {...actual, '意图':intentLabel(actual['意图'], v)},
      inquiryId:links[i]?.inquiry_id
    })));
    if (item) {
      panel.querySelector('.money-title').firstChild.textContent =
        '第 ' + (item.seq_no ?? '—') + ' 笔资金结果 · 来源 #' + turn.turn_no;
      // 查看某一笔时先把它的价量（或本轮验券字段）放到用户眼前。
      const onlyBonds = rows.every(row => ['验券','对券'].includes(row['意图']));
      panel.querySelectorAll('.money-jumps button')[onlyBonds ? 3 : 1].click();
    }
  }

  window.TesterMoney = {render, showTurn, fields, recipient, intentLabel, selectInquiry, sameSnapshot,
                        quoteRate, ticketLabel};
})();
