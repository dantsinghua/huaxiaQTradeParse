"""合成行情筛选与询价字段。测试原始行情、混合行和卡片的分界。"""
import json
from copy import deepcopy

import pytest

from huaxia.msg_receiver_service import build_spot_ui_view
from huaxia.spot_bond_workflow import prepare_spot_context, finalize_spot_context
from huaxia.workflow_wire import loads_workflow_object

SHEET = ('236D+2Y+3Y(休1)   130623.SZ   示例2优  私募含权(调整票面利率,赎回)绿色   '
         '─/2.0600   ─/--(* 行权)   ─/中介   主/债-/AAAsf   昨日中债2.1410/2.7630   16:31:12')
OFFER = 'ofr 26海风02 2.02 2000'


def send(text, n=1, state=None, role='received', **extra):
    msg = dict(message_id=f'm{n}', message_time=f'2026-12-21T09:{n:02}:00+08:00', conversation_type='single',
               sender_id=role, message_direction=role, conversation_id='room', raw_text=text, **extra)
    p = prepare_spot_context(json.dumps(msg), json.dumps(state or {}))
    fast = p['fast']
    if fast == 'no':
        p = finalize_spot_context('{"events":[]}', p['message_json'], p['state_json'], p['master_data_json'],
                                  p['security_base_state_json'])
    result = loads_workflow_object(p['result_json'], 'result')
    result['state'] = loads_workflow_object(p['state_json'], 'state')
    return fast, result, build_spot_ui_view(msg, result, 0)


@pytest.mark.parametrize('line', [SHEET, SHEET.replace('─', '--').replace('   ', '\t'),
                                  SHEET.replace('─/2.0600', '2.08*/2.06*'), SHEET + '\n' + SHEET])
def test_counterparty_terminal_board_is_filtered(line):
    fast, result, view = send(line)
    assert fast == 'yes'
    assert view['ignored_reason'] == 'MARKET_SCREEN'
    assert not any(result.get(k) for k in ('business_rows', 'quote_results', 'entity_lookup_requests', 'changes'))
    assert not any(result['state'].get(k) for k in ('quotes', 'deals', 'inquiries', 'bond_anchors'))


def test_sent_board_remains_available():
    # 本方发出的资料继续按原规则独立判断，禁止套用对方制式行过滤。
    assert not send(SHEET, role='sent')[2]['ignored_reason']


@pytest.mark.parametrize('suffix', [' 你们有需求吗', '\n您这边能拿吗', ' 老板有兴趣吗', '\n你们还要这只吗？'])
def test_terminal_board_accompanying_direct_request_stays_visible(suffix):
    _, result, view = send(SHEET + suffix)
    assert not view['ignored_reason']
    assert 'MARKET_SCREEN' not in (result['message_analysis'].get('gate_reasons') or [])


def test_single_offer_updates_same_inquiry_and_market_fields():
    previous = None
    for n, (y, amount) in enumerate([(2.02, 2000), (2.04, 2600)], 1):
        _, result, view = send(f'ofr 26海风02 {y} {amount}', n, previous)
        assert result['message_analysis']['quote_scope'] == 'directed'
        rows = result['state']['inquiries']
        assert len(rows) == 1
        fields = rows[0]['fields']
        assert fields['our_direction'] == 'bid'
        assert fields['counter_yield_pct'] == fields['counter_market_ofr_yield_pct'] == view['ofr_yield_pct'] == y
        assert fields['counter_volume_wan'] == fields['counter_market_ofr_volume_wan'] == view['ofr_volume_wan'] == amount
        assert fields['counter_market_quote_id'] == result['quote_results'][0]['quote_id']
        assert fields['counter_market_source_message_id'] == f'm{n}'
        for card in (view, view['active_inquiries'][0]):
            assert card['counter_market_ofr_yield_pct'] == y
            assert card['counter_market_ofr_volume_wan'] == amount
            assert card['counter_market_quote_id'] == fields['counter_market_quote_id']
        assert view['bid_yield_pct'] is None and view['bid_volume_wan'] is None
        assert fields.get('yield_pct') is None and fields.get('volume_wan') is None
        assert result['business_rows'][0]['counter_market_ofr_price'] == y
        assert result['business_rows'][0]['counter_market_ofr_volume_wan'] == amount
        previous = deepcopy(result['state'])


@pytest.mark.parametrize('text', [SHEET+'\n'+OFFER, OFFER+'\n'+SHEET])
def test_ignore_only_screen_lines(text):
    _, result, view = send(text)
    assert view['ofr_yield_pct'] == 2.02 and view['ofr_volume_wan'] == 2000
    assert len(result['quote_results']) == len(result['state']['inquiries']) == 1
    assert not any('130623' in str(q) for q in result['quote_results'])
