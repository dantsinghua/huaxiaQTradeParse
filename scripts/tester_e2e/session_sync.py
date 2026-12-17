"""双页共享本地会话、询价快照、跨域回查、导航和可见区域的独立浏览器验收。"""
from __future__ import annotations

import re
from urllib.parse import urlsplit

from playwright.sync_api import expect

from .checks import Checks
from .live import wait_record
from .local import history
from .recovery import STATUS, dropping
from .uploader import event, invoke

SPOT = 'spot_bond'
MONEY = 'money_market'
SAMPLES = {
    SPOT: ['240011.IB bid 1.81 3000万', '240012.IB bid 1.82 4000万', '240013.IB bid 1.83 5000万'],
    MONEY: ['我方借7D 5000万 1.60%', '我方借14D 6000万 1.70%', '我方借21D 7000万 1.80%'],
}
POST = ('POST', '/api/messages/parse')


def _session(c, domain, sid):
    c.p.bring_to_front()
    c.click('#tab-spot' if domain == SPOT else '#tab-money')
    c.get('#session-id').fill(sid)
    c.get('#session-id').press('Tab')
    c.p.wait_for_function('s => loadedSessionKey === s', arg=domain + '::' + sid)
    c.get('#auto-flip-role').uncheck()


def _send(c, text):
    c.p.bring_to_front()
    before = c.requests[POST]
    c.click('#radio-our')
    c.get('#msg-input').fill(text)
    c.click('#btn-primary-send')
    expect(c.get('#btn-primary-send')).to_be_enabled(timeout=30000)
    expect(c.get('#btn-parse-check')).to_be_hidden()
    assert c.requests[POST] == before + 1


def _compare(c, app, domain, sid, expected):
    turns = history(app, domain, sid)
    assert [t['turn_no'] for t in turns] == list(range(1, len(expected) + 1))
    assert [t['message']['raw_text'] for t in turns] == expected
    expect(c.get('#chat-list .msg-row:not(.pending)')).to_have_count(len(turns))
    assert c.get('#chat-list .msg-row .msg-bubble').all_text_contents() == expected
    current = c.p.evaluate('sessionTurns.map(t => [t.turn_no,t.message.message_id])')
    assert current == [[t['turn_no'], t['message']['message_id']] for t in turns]
    expect(c.get('#chat-list .msg-row.selected')).to_have_count(1)
    expect(c.get('#chat-list .msg-row.selected .msg-bubble')).to_have_text(expected[-1])


def _shared(c, other, app, domain, ident):
    sid = 'shared-' + ident
    texts = SAMPLES[domain]
    _session(c, domain, sid)
    _session(other, domain, sid)
    _send(c, texts[0])
    _send(other, texts[1])
    _compare(other, app, domain, sid, texts[:2])
    _send(c, texts[2])
    _compare(c, app, domain, sid, texts)
    c.shot(ident + '-three')
    other.p.bring_to_front()
    other.click('#btn-reset')
    expect(other.get('#btn-reset')).to_be_enabled()
    assert not history(app, domain, sid)
    _send(c, texts[1])
    _compare(c, app, domain, sid, [texts[1]])
    c.shot(ident + '-after-reset')


def _inquiries(c, app, domain, ident):
    money = domain == MONEY
    sid = 'cards-' + ident
    _session(c, domain, sid)
    texts = SAMPLES[domain]
    for text in texts:
        _send(c, text)
    _compare(c, app, domain, sid, texts)
    before = c.requests[POST]
    choices = c.get('#mm-inquiries-tbody tr' if money else '#spot-active-bonds-grid button')
    name = c.get('#mm-inquiry-id' if money else '#res-inquiry-id')
    price = c.get('#mm-rate' if money else '#res-bid-price')
    amount = c.get('#mm-amount' if money else '#res-bid-vol')
    source = c.get('#mm-inquiry-source' if money else '#spot-inquiry-source')
    reset = '#btn-focus-all-money' if money else '#btn-focus-all-bonds'
    expected = [('1.6%', '5000'), ('1.7%', '6000'), ('1.8%', '7000')] if money else [
        ('1.81%', '3000'), ('1.82%', '4000'), ('1.83%', '5000')]
    expect(choices).to_have_count(3)
    initial = name.text_content()
    ids = set()
    for i, (rate, quantity) in enumerate(expected):
        row = choices.nth(i)
        row.click()
        key = row.get_attribute('data-inquiry-id')
        assert key and key not in ids
        ids.add(key)
        expect(name).to_have_text(key)
        expect(price).to_have_text(rate)
        expect(amount).to_contain_text(quantity)
        expect(source).to_contain_text('#' + str(i + 1))
        expect(c.get('#chat-list .bond-focused')).to_have_count(1)
        expect(c.get('#chat-list .bond-focused .msg-bubble')).to_have_text(texts[i])
        expect(c.get('#chat-list .bond-dim')).to_have_count(2)
        if i == 1:
            c.shot(ident + '-second')
    c.click(reset)
    expect(name).to_have_text(initial)
    expect(c.get('#chat-list .bond-focused')).to_have_count(0)
    c.get('#chat-list .msg-row').first.click()
    expect(choices).to_have_count(1)
    expect(price).to_have_text(expected[0][0])
    c.shot(ident + '-first-turn')
    c.get('#chat-list .msg-row').last.click()
    expect(choices).to_have_count(3)
    assert c.requests[POST] == before


def _paused(c, other, app, domain, ident, clear):
    peer = '合成对手' + ident
    sid = '合成本方-' + peer
    one, two, three = SAMPLES[domain]
    _session(c, domain, sid)
    _session(other, domain, sid)
    c.p.bring_to_front()
    before = c.requests[POST]
    c.click('#import-open')
    c.get('#import-reset-chk').uncheck()
    c.get('#import-paste-text').fill('\n'.join('我方\t合成本方\t' + peer + '\t' + text for text in [one, three]))
    # 服务先正常受理，仅延迟浏览器首次收到的回执，确保两个平台都在第一条时点击暂停。
    first_request = []

    def delay_ack(route):
        if not first_request:
            first_request.append(route)
        else:
            route.continue_()

    pattern = '**/api/messages/parse?async=1'
    c.p.route(pattern, delay_ack)
    try:
        c.click('[onclick="submitPastedBatch()"]')
        expect(c.get('#pending-msg-row')).to_be_attached()
        for _ in range(80):
            if first_request:
                break
            c.p.wait_for_timeout(25)
        assert first_request
        held = first_request[0]
        reply = held.fetch()
        assert reply.status == 202
        c.click('#btn-pause-play')
        expect(c.get('#btn-pause-play')).to_contain_text('继续')
        with c.p.expect_response(pattern):
            held.fulfill(response=reply)
    finally:
        c.p.unroute(pattern, delay_ack)
    expect(c.get('#chat-list .msg-row:not(.pending)')).to_have_count(1)
    assert len(history(app, domain, sid)) == 1
    if clear:
        other.p.bring_to_front()
        other.click('#btn-reset')
        expect(other.get('#btn-reset')).to_be_enabled()
        assert not history(app, domain, sid)
    else:
        _send(other, two)
    assert c.requests[POST] == before + 1
    c.p.bring_to_front()
    c.click('#btn-pause-play')
    expect(c.get('#playback-bar')).to_be_hidden(timeout=20000)
    assert c.requests[POST] == before + 2
    _compare(c, app, domain, sid, [three] if clear else [one, two, three])
    c.shot(ident + '-resumed')


def _drafts(c, app):
    for dom in (SPOT, MONEY):
        _session(c, dom, 'draft-' + dom)
        c.click('#import-open')
        c.get('#import-paste-text').fill('paste-' + dom)
        c.p.keyboard.press('Escape')
    with dropping(c, STATUS):
        c.click('#radio-our')
        c.get('#msg-input').fill(SAMPLES[MONEY][0])
        c.click('#btn-primary-send')
        expect(c.get('#btn-parse-check')).to_be_visible(timeout=15000)
    before = c.requests[POST]
    c.get('#msg-input').fill('draft-funding')
    c.click('#tab-spot')
    expect(c.get('#session-id')).to_have_value('draft-' + SPOT)
    c.click('#radio-peer')
    c.get('#msg-input').fill('draft-bond')
    c.click('#btn-parse-check')
    expect(c.get('#send-hint')).to_contain_text('找回')
    for dom, draft, role in ((MONEY, 'draft-funding', 'our'), (SPOT, 'draft-bond', 'peer')):
        if dom == SPOT:
            c.click('#tab-spot')
        expect(c.get('#session-id')).to_have_value('draft-' + dom)
        expect(c.get('#msg-input')).to_have_value(draft)
        expect(c.get('#radio-' + role)).to_have_class(re.compile('active'))
        expect(c.get('#import-paste-text')).to_have_value('paste-' + dom)
        c.shot('S07-' + dom)
    assert c.requests[POST] == before
    assert len(history(app, MONEY, 'draft-' + MONEY)) == 1
    assert not history(app, SPOT, 'draft-' + SPOT)


def _navigation(c):
    c.click('#tab-money')
    expect(c.p).to_have_url(c.root + '/#money')
    c.p.wait_for_function("loadedSessionKey.startsWith('money_market::')")
    c.p.reload()
    expect(c.get('#tab-money')).to_have_attribute('aria-pressed', 'true')
    c.p.wait_for_function("loadedSessionKey.startsWith('money_market::')")
    c.p.goto(c.root + '/#spot')
    expect(c.get('#tab-spot')).to_have_attribute('aria-pressed', 'true')
    c.p.wait_for_function("loadedSessionKey.startsWith('spot_bond::')")
    c.p.goto(c.root + '/#live')
    expect(c.get('#live-host')).to_be_visible()
    expect(c.get('#live-lock')).to_have_text('仅对新消息生效')
    c.p.keyboard.press('Escape')
    expect(c.get('#live-enter')).to_be_focused()
    assert urlsplit(c.p.url).fragment != 'live'
    expect(c.get('#tab-spot')).to_have_attribute('aria-pressed', 'true')


def _layout(c):
    p = c.p
    p.set_viewport_size({'width': 320, 'height': 600})
    for sel in ('#btn-primary-send', '#btn-sim-round'):
        assert c.get(sel).evaluate('e=>{const r=e.getBoundingClientRect();return r.left>=0&&r.right<=innerWidth}')
    c.click('#tab-es')
    expect(c.get('#es-latency-badge')).to_contain_text('ms')
    c.get('#es-query-input').fill('中信证券 110066.IB')
    c.click('#btn-es-run')
    expect(c.get('#btn-es-run')).to_be_enabled()
    assert c.get('#btn-es-run').evaluate('e=>{const r=e.getBoundingClientRect();return r.left>=0&&r.right<=innerWidth}')
    c.shot('S09-narrow')
    p.set_viewport_size({'width': 1280, 'height': 720})
    c.click('[onclick="toggleEsConfigPanel()"]')
    box = c.get('#es-workspace .chat-column').bounding_box()
    # 防止 Playwright 的自动滚动掩盖容器 overflow:hidden，真实滚轮操作后再检查命中区域。
    p.mouse.move(box['x'] + box['width'] * .35, box['y'] + 32)
    p.mouse.wheel(0, 2000)
    p.wait_for_function("""() => {
        const btn = document.getElementById('btn-es-run'), r = btn.getBoundingClientRect();
        return r.bottom <= innerHeight && r.top >= 0 &&
          btn.contains(document.elementFromPoint(r.left+r.width/2,r.top+r.height/2));
    }""", timeout=4000)
    c.shot('S09-short-desktop')
    p.set_viewport_size({'width': 1440, 'height': 900})


def _online(c, app, domain, ident):
    money = domain == MONEY
    if not c.get('#live-host').count():
        c.click('#live-enter')
    get = c.get('#live-host').locator
    mode = get('#live-mode-' + domain)
    expect(mode).to_be_enabled(timeout=16000)
    if mode.get_attribute('aria-pressed') != 'true':
        mode.click()
    expect(mode).to_have_attribute('aria-pressed', 'true')
    peer = '993010' if money else '993011'
    sent = []
    for seq, text in enumerate(SAMPLES[domain], 1):
        ack = invoke(app, event(ident + '-' + str(seq), text, seq=seq, peer=peer))
        assert ack['http'] == 200 and ack['domain'] == domain and not ack['duplicate']
        sent.append(ack)
    events = [wait_record(app, ack) for ack in sent]
    assert [e['turn']['turn_no'] for e in events] == [1, 2, 3]
    cid = events[0]['conversation_id']
    assert all(e['conversation_id'] == cid for e in events)
    get('#live-conversation').select_option(value=cid)
    choices = get('#mm-inquiries-tbody tr' if money else '#spot-active-bonds-grid button')
    expected_price = '1.7%' if money else '1.82%'
    price = get('#mm-rate' if money else '#res-bid-price')
    detail = get('#mm-inquiry-id' if money else '#res-inquiry-id')
    expect(choices).to_have_count(3, timeout=10000)
    key = choices.nth(1).get_attribute('data-inquiry-id')
    choices.nth(1).click()
    expect(price).to_have_text(expected_price)
    expect(detail).to_have_text(key)
    expect(get('#chat-list .bond-focused')).to_have_attribute('data-message-id', ident + '-2')
    expect(get('#live-follow')).to_have_attribute('aria-pressed', 'true')
    last = invoke(app, event(ident + '-4', '我再确认一下', sent=False, seq=4, peer=peer))
    completed = wait_record(app, last)
    assert completed['turn']['turn_no'] == 4
    expect(get('#chat-list .msg-row')).to_have_count(4)
    expect(get('#chat-list .msg-row').last).to_have_attribute('data-sequence', str(completed['seq']))
    expect(get('#live-selected')).to_contain_text(ident + '-3')
    expect(price).to_have_text(expected_price)
    expect(detail).to_have_text(key)
    c.shot(ident + '-frozen')
    get('#btn-focus-all-money' if money else '#btn-focus-all-bonds').click()
    expect(get('#chat-list .bond-focused')).to_have_count(0)
    get('#live-follow').click()
    expect(get('#live-selected')).to_contain_text(ident + '-4')
    expect(get('#live-follow')).to_have_attribute('aria-pressed', 'false')
    get('#chat-list [data-message-id="' + ident + '-1"]').click()
    expect(choices).to_have_count(1)
    expect(price).to_have_text('1.6%' if money else '1.81%')
    c.shot(ident + '-first-turn')


def run(c, app):
    c.ready()
    other = Checks(c.p.context.new_page(), c.root, c.out)
    try:
        other.ready()
        for ident, dom, name in [('S01', SPOT, '现券'), ('S02', MONEY, '资金')]:
            other.active = ident
            with c.case(ident, name + '两页同会话交错发送 → 核对三轮 → 另一页重置 → 原页只应显示新一轮'):
                _shared(c, other, app, dom, ident)
                assert not other.errors
        for ident, dom, name in [('S03', SPOT, '现券'), ('S04', MONEY, '资金')]:
            with c.case(ident, name + '三笔询价 → 逐笔切换编号、价量和来源 → 返回本轮 → 首尾历史回看'):
                _inquiries(c, app, dom, ident)
        for ident, dom, clear, step in [('S05', SPOT, False, '另一页插入现券'),
                                        ('S06', MONEY, True, '另一页重置资金')]:
            other.active = ident
            with c.case(ident, '首条已保存后暂停播放 → ' + step + ' → 继续 → 页面与后端轮次和消息号一致'):
                _paused(c, other, app, dom, ident, clear)
                assert not other.errors
    finally:
        other.p.close()
        c.network.extend(other.network)
    with c.case('S07', '资金回查断网 → 现券填入另一草稿并切换方向 → 回查资金 → 双域文字、角色和粘贴框隔离') as result:
        _drafts(c, app)
        # 逐一匹配两个页签收到的请求号，防止网络故障注入本身制造第二次上报。
        client_ids = [r['request_id'] for r in c.network if (r['method'], r['path']) == POST]
        server_ids = re.findall(r'request_id=(\w+) method=POST operation=messages/parse ',
                                (app.out / 'msg_tester_web.log').read_text(encoding='utf-8'))
        assert len(client_ids) == len(set(client_ids)) == 20 and sorted(client_ids) == sorted(server_ids)
        result['matched_session_posts'] = len(client_ids)
    with c.case('S08', '业务页签切换 → 刷新 → 地址栏切回现券和联网 → Esc 恢复本地'):
        _navigation(c)
    with c.case('S09', '320 宽检查收发按钮边界 → 1280×720 展开模糊配置 → 用鼠标滚轮到达执行按钮'):
        _layout(c)
    for ident, dom, name in [('S10', MONEY, '资金'), ('S11', SPOT, '现券')]:
        with c.case(ident, '联网' + name + '三笔询价 → 查看第二笔 → 新消息不抢焦点 → 恢复跟随 → 回看首条'):
            _online(c, app, dom, ident)
    c.get('#live-host').locator('#live-exit').click()
