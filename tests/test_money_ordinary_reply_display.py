"""用独立合成的资金工作流回执核对展示。保留历史账本，按当前消息判定展示。"""

from copy import deepcopy

import pytest

from huaxia.msg_receiver_service import build_money_ui_view


def _display(analysis, *, raw_text='收到', historical=False, rows=(), issues=(), kind='text'):
    message = {
        'message_id': 'm-display',
        'message_time': '2026-12-21T09:10:08+08:00',
        'conversation_id': 'private-display',
        'conversation_type': 'single',
        'message_direction': 'received',
        'content_type': kind,
        'raw_text': raw_text,
    }
    prior = [{
        'record_id': 'c-prior',
        'source_message_id': 'm-earlier',
        'source_message_ids': ['m-earlier'],
        'kind': 'request',
        'bond_items': [{'bond_code': '257812', 'bond_name_raw': '26辰池02'}],
    }] if historical else []
    result = {
        'message_id': message['message_id'],
        'message_analysis': {'intent': 'OTHER', 'observation_only': True, **analysis},
        'processing_status': 'needs_clarification' if issues else 'ok',
        'issues': [{'message_id': message['message_id'], 'code': code} for code in issues],
        'money_rows': list(rows),
        'collateral_results': deepcopy(prior),
        'state': {'collateral_records': prior, 'pending_question': None},
    }
    before = deepcopy(result)
    view = build_money_ui_view(message, result, 1.0)
    assert result == before
    return view


@pytest.mark.parametrize('historical', [False, True])
@pytest.mark.parametrize('raw_text', ['收到', '我再问问看'])
def test_explicit_ordinary_reply_has_no_review_or_historical_pledge_card(historical, raw_text):
    view = _display({'ordinary_reply': True}, raw_text=raw_text, historical=historical)
    assert view['intent_cn'] == view['primary_intent_cn'] == '普通应答'
    assert '待核' not in view['summary_badge'] and '待核' not in view['inquiry_status_cn']
    assert not view['issues'] and not view['pending_question']
    assert not view['money_collaterals'] and not view['money_inquiries']
    assert not view['money_rows'] and not view['money_quotes'] and not view['repo_deals']


@pytest.mark.parametrize('flag', [{}, {'ordinary_reply': False}, {'ordinary_reply': 'true'}])
def test_unmarked_observation_keeps_previous_review_label(flag):
    view = _display(flag, historical=True)
    assert view['intent_cn'] == view['primary_intent_cn'] == '待核对'
    assert '待核对' in view['summary_badge']
    assert not view['money_collaterals']


@pytest.mark.parametrize('flag', [{}, {'ordinary_reply': True}])
def test_market_observation_with_review_stays_one_unpriced_market_row(flag):
    view = _display(
        {**flag, 'fact_warning': '行情待核对'},
        raw_text='隔夜市场利率待核实',
        rows=[{'intent': '行情', 'our_rate': None, 'counter_rate': None, 'deal_rate': None}],
        issues=['UNCONFIRMED_RATE_SHORTHAND'],
    )
    row, = view['money_rows']
    assert row['意图'] == view['intent_cn'] == '行情'
    assert all(row[key] in (None, '', '—', '--') for key in ('我方报价', '对方报价', '成交价格'))
    assert view['rate_pct'] is None and not view['repo_deals']
    assert '待核' in view['summary_badge']
    assert [x['code'] for x in view['issues']] == ['UNCONFIRMED_RATE_SHORTHAND']


@pytest.mark.parametrize('flag', [{}, {'ordinary_reply': True}])
def test_missing_image_warning_must_survive_an_ordinary_reply_hint(flag):
    view = _display(
        {**flag, 'fact_kind': 'MISSING_IMAGE'},
        raw_text='',
        kind='image',
        historical=True,
        issues=['IMAGE_ORIGINAL_MISSING'],
    )
    assert view['intent_cn'] == '待核对' and '待核' in view['summary_badge']
    assert [x['code'] for x in view['issues']] == ['IMAGE_ORIGINAL_MISSING']
    assert not view['money_rows'] and not view['money_collaterals']
