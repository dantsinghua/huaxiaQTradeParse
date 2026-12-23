"""并列单价多档仅共用原始来源，不把已承价的分档当作新报价来源。"""
import json

import pytest

from huaxia.context_workflow import prepare_context
from huaxia.workflow_wire import loads_workflow_object


def _quoted(text, side):
    msg = dict(message_id='parallel-1', source_account_id='self', conversation_id='parallel',
               sender_id='self' if side == 'sent' else 'peer', message_direction=side,
               message_time='2026-12-23T10:00:00+08:00', raw_text=text)
    response = prepare_context(json.dumps(msg))
    assert response['fast'] == 'yes'
    return (loads_workflow_object(response['result_json'], 'result'),
            loads_workflow_object(response['state_json'], 'state'))


@pytest.mark.parametrize('side', ['sent', 'received'])
@pytest.mark.parametrize('separator', [',', '，', ' ', '、'])
@pytest.mark.parametrize('verb', ['出', '借'])
@pytest.mark.parametrize('count', [3, 4])
def test_shared_rate_all_explicit_terms(side, separator, verb, count):
    terms = ['隔夜', '7D', '14D', '21D'][:count]
    out, state = _quoted('1.82%' + separator.join(verb + tenor for tenor in terms) + ' 整量', side)
    expected = '出' if (verb == '出') == (side == 'sent') else '借'
    assert len(state['quotes']) == len(out['quote_results']) == len(out['money_rows']) == count
    assert not state['inquiries'] and not out['deal_results']
    for records in (state['quotes'], out['quote_results']):
        assert len({r['quote_id'] for r in records}) == count
        assert [r['fields']['tenor'] for r in records] == ['1D', *terms[1:]]
        for q in records:
            assert q['fields']['funding_direction'] == expected
            assert q['fields']['rate_pct'] == 1.82
            assert q['fields'].get('amount_wan') is None
            assert q['field_sources']['rate_pct']['message_ids'] == ['parallel-1']
    assert all(1.82 in (row['our_rate'], row['counter_rate']) for row in out['money_rows'])


@pytest.mark.parametrize('separator', ['；', '\n'])
def test_independently_priced_terms_never_repriced(separator):
    out, state = _quoted(separator.join(['出隔夜 1.75', '出7D 1.79', '出14D 1.86']), 'sent')
    assert [q['fields']['rate_pct'] for q in state['quotes']] == [1.75, 1.79, 1.86]
    assert len(out['money_rows']) == 3
