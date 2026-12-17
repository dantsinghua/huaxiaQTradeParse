"""联测私聊上传和历史回看。只用本地合成券，禁止连接正式下游。"""

from __future__ import annotations

import json
import time

from playwright.sync_api import expect

from .live import state, wait_record
from .uploader import event, invoke

FIRST = '2.50Y 990111.IB 26样品01 2.32/2.27 3000/1500 中债2.29'
SECOND = '2.18Y 990222.IB 26样品02 1.92/1.87 2000/1600 中债1.89'


def run(c, app):
    panel = c.p.locator('#live-host')
    get = panel.locator
    start = time.time_ns() // 1_000_000 - 10000

    def select(ack):
        record = wait_record(app, ack)
        picker = get('#live-conversation')
        cid = record['conversation_id']
        expect(picker.locator(f'option[value="{cid}"]')).to_have_count(1, timeout=16000)
        picker.select_option(value=cid)
        mid = ack['message_id']
        get('#chat-list').locator(f'[data-message-id="{mid}"]').click()
        expect(get('#live-selected')).to_contain_text(mid)
        # 消息被选中时，前端可能仍在等待下一次事件轮询。此时隐藏的详情仍属于前一轮。
        expect(get('#live-progress')).to_be_hidden(timeout=16000)
        expect(get('#spot-inspector-group')).to_be_visible(timeout=16000)

    def post(n, text, peer, sent=True):
        payload = event(f'spot-fix-{n:02d}', text, seq=n, sent=sent, peer=peer, stamp=start + n * 850)
        ack = invoke(app, payload)
        assert ack['http'] == 200 and ack['domain'] == 'spot_bond' and ack['accepted']
        select(ack)
        if n == 1:
            duplicate = invoke(app, payload)
            assert duplicate['http'] == 200 and duplicate['duplicate'] and duplicate['id'] == ack['id']
        return ack

    def check_info(count):
        expect(get('#res-intent-cn')).to_have_text('券信息')
        expect(get('#res-inquiry-id')).to_have_text('—')
        expect(get('#res-bond-name')).to_contain_text('990111.IB')
        expect(get('#batch-quotes-card')).to_be_hidden()
        for side in ('bid', 'ofr'):
            expect(get(f'#res-{side}-price')).to_have_text('—')
            expect(get(f'#res-{side}-vol')).to_contain_text('—')
        rows = get('#spot-biz-tbody tr')
        expect(rows).to_have_count(count)
        for idx, code in enumerate(('990111.IB', '990222.IB')[:count]):
            expect(rows.nth(idx)).to_contain_text(code)
            expect(rows.nth(idx)).to_contain_text('券信息')
        if get('#spot-es-entities-card').is_visible():
            expect(get('#spot-es-entities-card')).not_to_contain_text('原文识别')

    with c.case('SI01', '联网测试 → 现券解析 → 上传本方转发 → 重复上报 → 批量报价接口'):
        c.ready()
        c.click('#live-enter')
        mode = get('#live-mode-spot_bond')
        expect(mode).to_be_enabled(timeout=16000)
        if mode.get_attribute('aria-pressed') != 'true':
            mode.click()
        expect(mode).to_have_attribute('aria-pressed', 'true')
        assert state(app)['mode'] == 'spot_bond'
        first = post(1, FIRST, '991001')
        check_info(1)
        c.shot('SI01-bond')
        get('#rp-batch_quote').click()
        expect(get('#delivery-summary')).to_contain_text('未向正式下游投递')
        assert json.loads(get('#delivery-json').text_content()) == []
        c.shot('SI01-empty-mq')
        get('#spot-downstream-card button:not([id])').first.click()

    with c.case('SI02', '同券退价再出 → 查看方向、价量及业务表 → 回点原转发'):
        post(2, '退245 再出2000', '991001')
        expect(get('#res-ofr-price')).to_have_text('2.245%')
        expect(get('#res-ofr-vol')).to_contain_text('2000 万')
        expect(get('#res-bid-price')).to_have_text('—')
        expect(get('#spot-biz-tbody')).to_contain_text('2.245%')
        expect(get('#spot-biz-tbody')).to_contain_text('2000')
        c.shot('SI02-reoffer')
        select(first)
        check_info(1)
        c.shot('SI02-back')

    with c.case('SI03', '切换私聊 → 本方转发两行双边报价 → 按代码核对两行券信息'):
        multi = post(3, FIRST + '\n' + SECOND, '991002')
        check_info(2)
        c.shot('SI03-multiple')

    with c.case('SI04', '本方报价 → 对手说明可供量 → 对手补量 → 检查同笔议价且无成交'):
        post(4, '990111.IB 26样品01 2.25 bid', '991003')
        inquiry = get('#res-inquiry-id').inner_text()
        assert inquiry not in ('', '—')
        post(5, '这边有', '991003', sent=False)
        post(6, '1000', '991003', sent=False)
        expect(get('#res-inquiry-id')).to_have_text(inquiry)
        expect(get('#res-bid-price')).to_have_text('2.25%')
        expect(get('#res-ofr-price')).to_have_text('2.25%')
        expect(get('#res-ofr-vol')).to_contain_text('1000 万')
        expect(get('#spot-biz-tbody')).to_contain_text('1000')
        expect(get('#deal-detail-card')).to_be_hidden()
        expect(get('#batch-quotes-card')).to_be_hidden()
        if get('#spot-es-entities-card').is_visible():
            expect(get('#spot-es-entities-card')).not_to_contain_text('原文识别')
        c.shot('SI04-quantity')

    with c.case('SI05', '对手发送相同两行 → 核对每档收付两侧 → 切回本方历史消息'):
        post(7, FIRST + '\n' + SECOND, '991004', sent=False)
        rows = get('#batch-quotes-tbody tr')
        expect(get('#batch-quotes-card')).to_be_visible()
        expect(rows).to_have_count(2)
        for idx, tokens in enumerate((('990111.IB', '2.32%', '3000', '2.27%', '1500'),
                                      ('990222.IB', '1.92%', '2000', '1.87%', '1600'))):
            for token in tokens:
                expect(rows.nth(idx)).to_contain_text(token)
        c.shot('SI05-counter')
        select(multi)
        check_info(2)
        c.shot('SI05-back')
