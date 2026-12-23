"""Public entrypoint contracts and cross-turn safety for private chats."""
import json

import pytest

from huaxia.context_workflow import _money_prompt_json, prepare_context
from huaxia.repo_parser.contracts import RepoContractError, parse_repo_request
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_candidates import workflow_candidates
from huaxia.workflow_wire import restore_workflow_object


def message(text, n=1, side='sent', **kw):
    return dict(message_id=f'v{n}', source_account_id='local', conversation_id='dual',
                sender_id='local' if side == 'sent' else 'external', message_direction=side,
                content_type='text', conversation_type='single', source_text_complete=True,
                message_time=f'2026-12-22T10:00:{n:02d}+08:00', raw_text=text,
                our_trader_name='本方交易员甲', counterparty_name='对手联系人乙', **kw)


def run_turn(msg, prev=None):
    res = prepare_context(json.dumps(msg), json.dumps(prev or {}))
    assert res['fast'] == 'yes'
    parsed = restore_workflow_object(json.loads(res['result_json']), 'result')
    parsed['state'] = restore_workflow_object(json.loads(res['state_json']), 'state')
    return parsed


@pytest.mark.parametrize('raw', ['昨天那笔加2k', '昨天那笔，利率加2bp', '昨天那笔，成交', '前天那笔减100万'])
def test_no_prior_day_delta_or_ack_on_current_deal(raw):
    old = run_turn(message('华夏合盈27号出7D 4000万 1.8%'))
    new = run_turn(message(raw, 2), old['state'])
    assert 'HISTORICAL_REFERENCE_REQUIRED' in [x['code'] for x in new['issues']]
    assert new['state']['deals'] == old['state']['deals']
    assert not new['deal_results'] and not new['changes']


@pytest.mark.parametrize('role', ['received', 'broker', '对方', '中介'])
def test_role_is_not_defaulted_to_our_side(role):
    req = parse_repo_request({'message': {'role': role, 'message_id': 't', 'raw_text': '出7D 3000万'}})
    assert req.message['message_direction'] == 'received'


def test_unknown_role_cannot_create_our_side():
    with pytest.raises(RepoContractError):
        parse_repo_request({'message': {'role': 'invalid-side', 'message_id': 't', 'raw_text': '出7D'}})


def test_pledges_sharing_digits_keep_distinct_markets_on_one_line():
    r = run_turn(message('验券\n989876.IB 3KW；989876.SH 3KW'))
    items = [b for x in r['state']['collateral_records'] for b in x['bond_items']]
    assert [(b['market'], b['face_amount_wan']) for b in items] == [('IB', 3000), ('SH', 3000)]


@pytest.mark.parametrize('fn,text', [(prepare_context, '出7D 1.63 3000万'),
                                      (prepare_spot_context, '250201.IB 25国开01 ofr 2.18 2000万')])
@pytest.mark.parametrize('has_image', [False, True])
def test_caption_alone_cannot_generate_orders(fn, text, has_image):
    msg = dict(message(text), content_type='image', vision_mode='off', llm_enabled=False)
    res = fn(json.dumps(msg), images_present=has_image)
    assert res['fast'] == 'yes'
    obj = json.loads(res['result_json'])
    assert obj['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'
    assert not obj['changes'] and not obj['deal_results']


class Lookup:
    def __init__(self):
        self.calls = []

    def fuzzy_match_cached(self, request, **_):
        self.calls.append((tuple(request['entity_types']), request['text']))
        return {'matches': []}


@pytest.mark.parametrize('domain', ['money_market', 'spot_bond'])
@pytest.mark.parametrize('label', ['对方', '对手', '交易对手'])
def test_unqualified_peer_label_ends_the_plan_search(domain, label):
    spy = Lookup()
    msg = message(f'本方账户：华夏合盈43号 {label}：星湖资管2号')
    workflow_candidates(spy, domain, msg, [])
    assert [v for k,v in spy.calls if k == ('plan',)] == ['华夏合盈43号']
    assert not any('星湖资管' in v for _,v in spy.calls)


@pytest.mark.parametrize('institution', ['星湖银行', ''])
def test_quote_institution_cannot_be_a_contact(institution):
    msg = message('出7D 5000万 1.62%', side='received', counterparty_institution=institution)
    obj = run_turn(msg)
    events = build_repo_mq_messages(obj, message=msg, session_id='dual', workflow_authoritative=True)
    quote, = [e['payload']['data'] for e in events if e['payload']['eventType'] == 'quote.created']
    assert quote['institution'] == institution


@pytest.mark.parametrize('by_reply', [False, True])
def test_context_budget_keeps_the_source_quote_of_a_pinned_inquiry(by_reply):
    msg = message('这个价格还行吗', 3)
    if by_reply:
        msg['reply_to_message_id'] = 'v2'
    iq = {'inquiry_id': 'i-0', 'source_quote_id': 'q-0', 'business_quote_id': 'qi-0'}
    state = {'inquiries': [iq], 'message_quote_links': {'v2': ['qi-0']},
             'focus_id': 'i-1' if by_reply else 'i-0'}
    data = {'inquiries': [{'inquiry_id': 'i-0'}],
            'business_records': [{'quote_id': 'q-0','entity_id': 'q-0'}, {'quote_id': 'qi-0','entity_id':'i-0'}],
            'quotes': [{'quote_id': f'q-{i}', 'fields': {'x': 'A' * 180}} for i in range(22)]}
    trimmed = json.loads(_money_prompt_json(data, state, msg, limit=1200))
    assert 'q-0' in [q['quote_id'] for q in trimmed['quotes']]
    assert 'q-0' in [q['quote_id'] for q in trimmed['business_records']]


def test_deal_settlement_default_and_display_have_separate_contracts():
    r = run_turn(message('华夏合盈27号出7D 4000万 1.8%'))
    deal, = r['state']['deals']
    assert deal['fields']['effective_settlement_speed'] == 'T+0'
    assert deal['fields']['settlement_speed'] is None
    assert not r['state']['inquiries'][0]['fields'].get('settlement_speed')
    assert all(not row.get('settle') for row in r['money_rows'])


def test_amended_partitions_are_not_lost_from_deal():
    result = run_turn(message('华夏合盈27号出隔夜 1K+3K 1.63'))
    assert result['state']['deals'][0]['fields']['amount_parts_wan'] == [1000, 3000]
    state = run_turn(message('金额改为2k+3k',2), result['state'])['state']
    assert state['deals'][0]['fields']['amount_parts_wan'] == [2000, 3000]
    assert state['deals'][0]['fields']['amount_wan'] == 5000
    final = run_turn(message('金额改为6k',3), state)['state']['deals'][0]['fields']
    assert final['amount_wan'] == 6000 and not final.get('amount_parts_wan')
