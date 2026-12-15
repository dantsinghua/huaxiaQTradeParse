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
    .money-result button:hover,.money-result button:focus-visible {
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
  const intentLabel = text => String(text ?? '').replace(/回购市场报价|市场行情|行情/g, '询价');
  const hasData = values => fields.some(name => present(values[name]));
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
    const table = make('table','money-table');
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
      jump.onclick = () => {
        // 末组铺满冻结列右侧，否则滚到最右还会露出上一个字段的一截。
        const extra = Math.max(0, scroller.clientWidth - widths[0] - tailWidth);
        table.style.width = tableWidth + extra + 'px';
        for (let i = lastGroup; i < widths.length; i++) {
          group.children[i].style.width = widths[i] + extra / (widths.length - lastGroup) + 'px';
        }
        const start = header.cells[index].getBoundingClientRect().left - table.getBoundingClientRect().left;
        scroller.scrollLeft = index ? start - header.cells[0].offsetWidth : 0;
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
        row.setAttribute('aria-label','第 ' + number + ' 档' + (kind === 'gold' ? '行方标注' : '实测结果'));
        row.classList.toggle('money-even', index % 2 === 1);
        for (const [i,field] of columns.entries()) {
          const cell = row.insertCell();
          const origin = meta && i < firstField ? meta : values;
          const value = field === '接收方' ? recipient(origin['发送方'],origin[field]) : origin[field];
          cell.textContent = display(field, value);
          if (i === 0) cell.dataset.label = '#' + number + (kind === 'gold' ? ' 标注' : ' 实测');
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

  function showTurn(root, turn) {
    const rows = turn?.ui_view?.money_rows;
    let panel = root.getElementById('mm-result-table');
    if (!Array.isArray(rows) || !rows.length) {
      panel?.remove();
      return;
    }
    if (!panel) {
      panel = make('section','inspector-card glass-panel');
      panel.id = 'mm-result-table';
      root.getElementById('mm-inquiry-detail').after(panel);
    }
    render(panel, rows.map(actual => ({actual})));
  }

  window.TesterMoney = {render, showTurn, fields, recipient, intentLabel};
})();
