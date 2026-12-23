"""自造中文数量回归，直接调用规则、证据和私聊流程，不读取案例或连接服务。"""
import json

import pytest

from huaxia.amount_expression import amount_expression_spans, amount_token_view, parse_amount_expression
from huaxia.context_workflow import prepare_context
from huaxia.source_evidence import numeric_source_values, tokenize_financial, verify_repo_source
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import parse_deal_tickets
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.spot_turn import spot_edit_program


def _message(text, seq=1):
    return {
        'message_id': str(seq), 'conversation_id': 'cn-amount', 'source_account_id': 'local',
        'sender_id': 'local', 'message_time': f'2026-12-22T09:00:{seq:02d}+08:00',
        'message_direction': 'sent', 'conversation_type': 'private', 'raw_text': text,
    }


@pytest.mark.parametrize(('word', 'wan'), [
    ('五千万', 5000), ('一亿', 10000), ('三千万', 3000), ('两千五百万', 2500),
    ('五百万', 500), ('一千五百万', 1500), ('三千万元', 3000),
])
def test_chinese_amount_is_exact_and_keeps_source_offsets(word, wan):
    text = f'260001.IB bid 2.18 {word}'
    begin = text.index(word)
    assert len(amount_token_view(text)) == len(text)
    for domain in ('spot', 'money'):
        assert parse_amount_expression(word, domain=domain) == (wan, [wan])
        assert amount_expression_spans(text, domain=domain) == ([(begin, len(text), wan, [wan])], [])
    segments = []
    state = process_spot_message(_message(text), segment_sink=segments)['state']
    row, = state['inquiries']
    assert row['fields']['volume_wan'] == wan
    assert row['fields']['yield_pct'] == 2.18
    assert row['fields']['our_direction'] == 'bid'
    assert not state.get('deals')
    assert state['sources']['1']['raw_text'] == text
    consumed, = [c for seg in segments if seg['kind'] == 'segment'
                 for c in seg['consumed'] if c['kind'] == 'volume']
    assert text[consumed['start']:consumed['end']] == word


@pytest.mark.parametrize(('text', 'word', 'wan'), [
    ('春江1号 借隔夜 五百万 1.75%', '五百万', 500),
    ('春江1号 借隔夜 1.75% 两千五百万', '两千五百万', 2500),
    ('春江1号 借隔夜 八千两百万元 1.75%', '八千两百万元', 8200),
])
def test_funding_keeps_named_account_and_typed_evidence(text, word, wan):
    token, = [t for t in tokenize_financial(text) if t['type'] == 'amount']
    assert token['text'] == text[token['start']:token['end']] == word
    assert token['value_wan'] == wan
    assert numeric_source_values(text, 'rate_pct') == [1.75]
    assert verify_repo_source({'amount_wan': wan, 'rate_pct': 1.75}, text)['status'] == 'grounded'
    assert verify_repo_source({'amount_wan': wan + 1}, text)['status'] == 'rejected'
    result = prepare_context(json.dumps(_message(text)))
    assert result['fast'] == 'yes'
    state = json.loads(result['state_json'])
    row, = state['inquiries']
    assert row['fields']['our_account_raw'] == '春江1号'
    assert row['fields']['amount_wan'] == wan
    assert row['fields']['rate_pct'] == 1.75
    assert state['sources']['1']['raw_text'] == text
    assert not state.get('deals')


def test_ticket_keeps_chinese_amount_and_settlement():
    text = '260001.IB 26国债01 2.18% 三千万元 今天+0 华夏理财 买自 甲方银行'
    deals, _ = parse_deal_tickets(text, message_direction='sent')
    deal, = deals
    assert deal['volume_wan'] == 3000
    assert deal['yield_pct'] == 2.18
    assert deal['settlement_raw'] == '今天+0'
    assert deal['evidence_text'] == text


def test_spot_edit_keeps_original_chinese_token():
    assert spot_edit_program('改量五千万')['clauses'][0]['token'] == '五千万'
    seed = process_spot_message(_message('260001.IB bid 2.18 8000万'))['state']
    result = process_spot_message(_message('量从8000万改为五千万', 2), seed)
    amendment, = result['amendment_results']
    op, = amendment['operations']
    assert (op['old_value'], op['new_value'], op['raw_token']) == (8000, 5000, '五千万')
    assert not result['state'].get('deals')


@pytest.mark.parametrize(('expr', 'parts'), [
    ('一亿++两千五百万', [10000, 2500]),
    ('五百万＋2,000万＋三千万', [500, 2000, 3000]),
    ('五百万++1kw', [500, 1000]),
])
def test_chinese_amount_parts_do_not_change_thousands_or_units(expr, parts):
    assert parse_amount_expression(expr) == (sum(parts), parts)
    assert amount_expression_spans(expr) == ([(0, len(expr), sum(parts), parts)], [])


@pytest.mark.parametrize('text', [
    '26百万01', '长江2百万号', '华夏五百万1号', '2026年一月一日',
    '一亿五千万', '2+五百万', '五千万 盎司', '三千元',
])
def test_names_calendar_and_incomplete_amounts_do_not_supply_amount_tokens(text):
    assert amount_token_view(text) == text
    assert parse_amount_expression(text) == (None, [])
    assert not amount_expression_spans(text)[0]
    assert not [t for t in tokenize_financial(text) if t['type'] == 'amount']


@pytest.mark.parametrize('text', [
    '市场成交五千万 2.15', '市场成交 2.15 五千万', '如果明天价格不变，成交五千万',
    '先别给我五千万', '成交五千万吗？', '量改成约 五千万', '产品改为五千万',
])
def test_unsafe_chinese_quantity_does_not_change_either_open_inquiry(text):
    for prepare, initial, size, price, rate in [
        (prepare_context, '春江1号 借隔夜 8000万 1.75%', 'amount_wan', 'rate_pct', 1.75),
        (prepare_spot_context, '260001.IB bid 2.18 8000万', 'volume_wan', 'yield_pct', 2.18),
    ]:
        seed = prepare(json.dumps(_message(initial)))
        response = prepare(json.dumps(_message(text, 2)), seed['state_json'])
        state = json.loads(response['state_json'])
        row, = state['inquiries']
        assert row['fields'][size] == 8000
        assert row['fields'][price] == rate
        assert row['status'] not in ('matched', 'filled', 'confirmed')
        assert not state.get('deals')
