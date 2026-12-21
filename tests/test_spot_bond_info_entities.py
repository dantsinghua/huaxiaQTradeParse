"""合成行情的券信息、补量和真实代码查询需保持各自的检索范围。"""

from unittest.mock import Mock, patch

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.spot_bond_context import process_spot_message
from scripts.spot_eval.fields import message


def _event(body, n=1, direction='sent'):
    return message(f'm{n}', 'synthetic', '甲' if direction == 'sent' else '乙', '甲', '乙',
                   direction, f'2026-12-16T10:00:0{n}+08:00', body, n)


def _hit(text, kind='product'):
    return {
        'text': text, 'entity_type': kind, 'entity_type_label': '债券' if kind == 'bond' else '产品',
        'entity_id': f'test-{text}', 'primary_key': text, 'code': text, 'full_name': '合成主数据',
        'short_name': '合成', 'score': 99, 'matched_on': 'code', 'matched_field_label': '代码',
        'matched_value': text, 'match_stage': 'exact', 'match_stage_label': '精确', 'start': 0, 'end': len(text),
    }


def _resolve(msg, out, match):
    service = Mock(es_base_url='', es_index='fixture')
    service.fuzzy_match.return_value = {'matches': [match]}
    with patch('huaxia.es_sync_fuzzy.resolve_bond_identity',
               side_effect=lambda _, code, venue, name: (_hit(f'{code}.{venue}', 'bond'), None)):
        result = EsFuzzyService.resolve_corpus_entities(service, 'spot_bond', msg, out)
    return service, result


def test_only_current_bonds_not_price_or_old_orders_are_looked_up():
    previous = process_spot_message(_event('990333.IB 26样品03 2.23 bid 2000'), {})
    msg = _event('990111.IB 26样品01 2.31/2.29 3000/1500\n990222.IB 26样品02 2.28/2.24 2000/1800', 2)
    out = process_spot_message(msg, previous['state'])
    service, resolved = _resolve(msg, out, _hit('3000'))
    assert [(x['entity_type'], x['code']) for x in resolved['items']] == [
        ('bond', '990111.IB'), ('bond', '990222.IB'),
    ]
    assert resolved['slots']['focus_bond']['code'] == '990111.IB'
    service.fuzzy_match.assert_not_called()


def test_amount_cannot_be_an_unrelated_product_but_real_queries_still_work():
    previous = process_spot_message(_event('990111.IB 26样品01 2.25 bid'), {})
    msg = _event('1000', 2, 'received')
    out = process_spot_message(msg, previous['state'])
    _, result = _resolve(msg, out, _hit('1000'))
    assert result['counts_by_type']['product'] == 0
    assert result['counts_by_type']['bond'] == 1
    _, free = _resolve(_event('查产品1000'), {}, _hit('1000'))
    assert free['counts_by_type']['product'] == 0
    assert free['counts_by_type']['plan'] == 0


def test_different_party_does_not_run_the_previous_partys_search():
    state = process_spot_message(_event('990111.IB 26样品01 2.25 bid'), {})['state']
    msg = {**_event('1000', 2, 'received'), 'counterparty_name': '其他'}
    out = process_spot_message(msg, state)
    service, resolved = _resolve(msg, out, _hit('1000'))
    assert not resolved['items']
    service.fuzzy_match.assert_not_called()
