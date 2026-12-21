"""复核独立审计发现的重复产品标识与改户回执投影。"""
import pytest

from huaxia.msg_receiver_service import build_spot_ui_view
from huaxia.spot_bond_context import _deal_products, _confirm_deal_revision
from huaxia.message_scope import message_scope
from huaxia.spot_bond_workflow import _product_resolver


def deal():
    return {
        'deal_id': 'bd-demo', 'version': 2, 'status': 'confirmed',
        'fields': {'our_direction': 'bid', 'our_account_raw': '测试理财稳健二号',
                   'yield_pct': 2.45, 'volume_wan': 900},
        'product_evidence': {'our_account_raw': {
            'raw_token': '稳健二号', 'match_source': 'es', 'product_id': 'A'}},
        'last_revision': {'version': 2, 'source_message_id': 'm1',
                          'operations': [{'field': 'our_account_raw'}]},
    }


@pytest.mark.parametrize('name', ['测试理财稳健二号', '另一理财稳健二号'])
def test_same_alias_different_product_id_cannot_confirm(name):
    item = deal()
    issues = []
    state = {'sources': {'m2': {}}}
    msg = {'message_id': 'm2', 'raw_text': '稳健二号',
           '_product_resolver': lambda *_: {'match_source': 'es', 'standard_name': name, 'product_id': 'B'}}
    terms = {'our_account_raw': '稳健二号'}
    evidence = _deal_products(msg, terms, item, issues)
    _confirm_deal_revision(state, item, 'm2', evidence)
    assert [i['code'] for i in issues] == ['DEAL_PRODUCT_AMBIGUOUS']
    assert not state['sources']['m2'].get('confirmed_deals')
    assert item == deal()
    assert 'our_account_raw' not in terms


def test_same_product_id_confirmation_still_supported():
    item = deal()
    issues = []
    msg = {'message_id': 'm2', 'raw_text': '稳健二号',
           '_product_resolver': lambda *_: {'match_source': 'es', 'standard_name': '测试理财稳健二号', 'product_id': 'A'}}
    terms = {'our_account_raw': '稳健二号'}
    evidence = _deal_products(msg, terms, item, issues)
    assert not issues
    assert evidence['our_account_raw']['confirmation']['product_id'] == 'A'


@pytest.mark.parametrize('prefix', ['', '  ofr 26示例K1 2.30 3000万  \n'])
def test_news_product_candidate_cannot_win_after_splitting(prefix):
    original = prefix + '资金市场日评\n稳健二号\n  另报价：  本方产品稳健二号 约定号T08   \n'
    msg = {'message_id': 'm1', 'raw_text': original}
    scoped, reason = message_scope(msg, 'spot')
    assert not reason and scoped['raw_text'] != original
    rows = [{'entity_type': 'product', 'message_id': 'm1', 'primary_key': key, 'start': pos, 'end': pos + 4,
             'text': '稳健二号', 'standard_name': '示例稳健二号', 'score': score}
            for key, pos, score in [('news', original.index('稳健二号'), 100),
                                     ('live', original.rindex('稳健二号'), 83)]]
    scoped['_product_resolver'] = _product_resolver(({}, {}, {}, rows), scoped)
    proof = _deal_products(scoped, {'our_account_raw': '稳健二号', 'our_direction': 'bid'}, None, [])
    hit = proof['our_account_raw']
    assert hit['start'] == original.rindex('稳健二号')
    assert hit['end'] == hit['start'] + len('稳健二号')
    assert hit['product_id'] == 'live'


@pytest.mark.parametrize('side', ['bid', 'ofr'])
def test_unlinked_deal_does_not_synthesize_mirror_quote(side):
    item = deal()
    item['fields']['our_direction'] = side
    result = {'message_analysis': {'intents': ['DEAL_AMEND']}, 'deal_results': [item]}
    ui = build_spot_ui_view({'message_id': 'm2', 'message_direction': 'sent', 'raw_text': ''}, result, 0)
    opposite = 'ofr' if side == 'bid' else 'bid'
    assert ui[opposite + '_yield_pct'] is None and ui[opposite + '_volume_wan'] is None
    assert ui[side + '_yield_pct'] == 2.45 and ui[side + '_volume_wan'] == 900
