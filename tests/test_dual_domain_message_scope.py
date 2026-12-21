"""开发回归。所有材料均为合成示例，不依赖服务或原始语料。"""
import copy
import json

import pytest

from huaxia import context_workflow as money, spot_bond_workflow as spot
from huaxia.workflow_wire import loads_workflow_object, loads_workflow_field


CALENDAR = ('12/08 周四存单到期日情况表\n【一级存单】\n1M 2026.12.09-2027.01.09 周六\n'
            '3M 2026.12.09-2027.03.09 周二\n【二级存单】\n不跨年21D/不跨春节57D')
BULLETIN = '12月8日 星期四\n1.逆回购到期875亿\n2.政府债券净缴款41.06亿\n3.存单今日工作日到期\n早上好'
NEWS = ('平安利顺 资金与存单日评（2026/12/08）\n资金市场：\n【公开市场操作】央行开展了123亿7天期逆回购操作，操作利率1.40%。\n'
        '【资金面】7D成交在1.5-1.7附近\n二级存单：\n【活跃券成交】\n'
        '25D 112615001 26甲行CD001 1.64 tkn\n31D 112615002 26甲行CD002 1.67 gvn')
OFFER = 'ofr 26示例02 257703.SH 2000万 2.05%'
FUND = '出 7D 2亿 1.75'


def message(text, seq=1, direction='received', **more):
    return dict(message_id=f'm{seq}', conversation_id='room', source_account_id='mine',
                sender_id='other' if direction == 'received' else 'self',
                message_direction=direction, message_time=f'2026-12-08T10:{seq:02}:00+08:00',
                raw_text=text, source_text_complete=True, content_type='text', **more)


def call(dom, msg, state=None, previous=None, *, with_images=False):
    start = spot.prepare_spot_context if dom == 'spot' else money.prepare_context
    ret = start(json.dumps(msg, ensure_ascii=False), json.dumps(state or {}, ensure_ascii=False),
                json.dumps(previous or [], ensure_ascii=False), images_present=with_images)
    return ret, loads_workflow_object(ret['result_json'], 'result'), loads_workflow_object(ret['state_json'], 'state')


@pytest.mark.parametrize('domain', ['spot', 'money'])
@pytest.mark.parametrize('text', [
    CALENDAR, BULLETIN, NEWS, '央行公告：开展中期借贷便利（MLF）操作3200亿元，利率1.88%',
    '央行公开市场今日净投放274亿元，7天逆回购利率1.5%', '[withdraw msg]' + OFFER,
    '[WITHDRAW MSG]' + FUND, '对方撤回了一条消息', '[/pic/aaa.png] ' + OFFER,
    '请看附件 报价.png  ' + FUND, 'https://example.invalid/files/a.jpg?b=1 ' + OFFER,
])
def test_ignored_before_market_and_model(domain, text):
    pack, out, state = call(domain, message(text))
    assert pack['fast'] == 'yes' and pack['image_mode'] == 'no'
    assert out['processing_status'] == 'ok'
    assert out['message_analysis']['ignored_reason']
    assert not any(out.get(k) for k in ('business_rows','quote_results','deal_results','changes',
                                        'withdrawn_results','entity_lookup_requests','amendment_results'))
    assert not any(state.get(k) for k in ('quotes','deals','inquiries'))
    assert state['seen_message_ids'].count('m1') == 1
    assert not state['sources']['m1'].get('raw_text')
    assert '1.64' not in json.dumps(state, ensure_ascii=False)
    _, _, again = call(domain, message(text), state)
    assert again['version'] == state['version']
    assert again['seen_message_ids'] == state['seen_message_ids']


@pytest.mark.parametrize(('domain', 'real'), [('spot', OFFER), ('money', FUND)])
def test_no_cancellation_from_retracted_copy_or_news(domain, real):
    _, out, st = call(domain, message(real))
    assert st['quotes']
    old = copy.deepcopy(st)
    for sequence, txt in enumerate(('[withdraw msg]'+real, NEWS, '[/pic/test.jpg] '+real), 2):
        p, res, st = call(domain, message(txt, sequence), st)
        assert p['fast'] == 'yes' and not res['changes']
        assert st['quotes'] == old['quotes']
        assert st['inquiries'] == old['inquiries']
        assert not res.get('business_rows') and not res.get('deal_results')
    assert st['sources']['m2']['ignored_reason']
    assert not st.get('pending_deal_product_question')


@pytest.mark.parametrize(('domain', 'real'), [('spot', OFFER), ('money', FUND)])
def test_isolated_business_outside_news_keeps_only_its_prices(domain, real):
    for raw in [real+'\n\n'+NEWS, NEWS+'\n\n另报：\n'+real]:
        p, out, st = call(domain, message(raw))
        assert p['fast'] == 'yes'
        assert len(st['quotes']) == 1 and not st.get('deals')
        assert '1.64' not in st['sources']['m1']['raw_text']
        assert real in st['sources']['m1']['raw_text']
        assert out['message_analysis']['business_ranges']


def test_only_attachment_caption_is_skipped_when_real_ocr_is_present():
    from huaxia.message_scope import message_scope
    assert message_scope(message('ofr 26PIC01 2.10 2000万'), 'spot')[1] == ''
    assert message_scope(message('撤回上一笔报价'), 'spot')[1] == ''
    assert message_scope(message('请撤销上一笔询价'), 'money')[1] == ''
    assert message_scope(message('今天出 7D 2亿 1.75'), 'money')[1] == ''
    assert message_scope(message('对券 112615001.IB'), 'money')[1] == ''
    for body in (OFFER, FUND, '好', OFFER + '\n' + OFFER, '国利 1) '+OFFER,
                 '报价记录\n' + '\n'.join([OFFER] * 10)):
        assert message_scope(message(body), 'spot')[1] == ''
    raw = '[/pic/a.png] ' + OFFER
    msg, tag = message_scope(message(raw), 'spot', images_present=True)
    assert not tag and msg['raw_text'] == OFFER and msg['source_raw_text'] == raw
    assert msg['content_type'] == 'mixed'


def test_caption_and_ocr_are_combined_once_or_discarded_together():
    """图文消息必须等到有效转录，转录丢失时正文也不得触发交易。"""
    import json

    from huaxia.context_workflow import prepare_context, prepare_prompt
    from huaxia.spot_bond_workflow import prepare_spot_context, prepare_spot_prompt

    for start, prompt, body, text in (
        (prepare_context, prepare_prompt, '华夏合盈46号出7D 5000万 1.81%', '对方补充说明'),
        (prepare_spot_context, prepare_spot_prompt, 'ofr 25示例01 2.10% 5000万', '明日交割'),
    ):
        original = body + '\n[/pic/document.png]'
        packet = json.dumps(dict(message(original), content_type='mixed'), ensure_ascii=False)
        pre = start(packet, images_present=True)
        assert pre['fast'] == 'no' and pre['image_mode'] == 'yes'
        sent = loads_workflow_field(pre['message_json'], 'message')
        assert sent['raw_text'] == body and sent['source_raw_text'] == original
        fields = dict(message_json=pre['message_json'], state_json=pre['state_json'],
                      history_json=pre['history_json'], security_base_state_json=pre['security_base_state_json'])
        valid = prompt(**fields, ocr_output=json.dumps({'transcription': text}, ensure_ascii=False))
        assert valid['security_blocked'] == 'no'
        combined = loads_workflow_field(valid['message_json'], 'message')
        assert combined['raw_text'] == body + '\n' + text
        assert combined['source_raw_text'] == original
        for bad in ('', '{}', '{"transcription":"   "}', 'not-json'):
            rejected = prompt(**fields, ocr_output=bad)
            assert rejected['security_blocked'] == 'yes' and not rejected['payload_json']
            result = loads_workflow_object(rejected['result_json'], 'result')
            assert (result.get('message_analysis') or {}).get('ignored_reason') == 'MEDIA_CAPTION'
            assert not any(result.get(key) for key in ('changes', 'quote_results', 'deal_results', 'business_rows'))
        no_image = start(packet, images_present=False)
        assert no_image['fast'] == 'yes'
        result = loads_workflow_object(no_image['result_json'], 'result')
        assert (result.get('message_analysis') or {}).get('ignored_reason') == 'MEDIA_CAPTION'
        assert not any(result.get(key) for key in ('changes', 'quote_results', 'deal_results', 'business_rows'))


@pytest.mark.parametrize('domain', ['spot', 'money'])
def test_historical_report_cannot_reach_prompt_or_prepopulate_quote(domain):
    past = [message(NEWS)]
    _, _, state = call(domain, message('收到', 2), previous=past)
    assert not state['quotes']
    source = state['sources'].get('m1', {})
    assert not source.get('raw_text') and not state.get('deals')


def test_ignored_message_ends_spot_ack_reach():
    from huaxia.spot_bond_context import process_spot_message, _resolve_ack_context_with_source
    st = process_spot_message(message(OFFER))['state']
    _, _, st = call('spot', message(NEWS, 2), st)
    assert _resolve_ack_context_with_source(st, 'm3')[0] == 'OTHER'


def test_scope_contains_no_soft_volume_or_rate_from_discarded_lines():
    from huaxia.message_scope import message_scope
    for domain in ('spot', 'money'):
        for text in (NEWS, CALENDAR, BULLETIN, NEWS+'\n'+NEWS):
            masked, category = message_scope(message(text), domain)
            assert category and not masked.get('raw_text')
