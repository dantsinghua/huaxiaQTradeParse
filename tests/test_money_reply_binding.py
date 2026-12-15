"""用本地资金工作流和虚构主数据检查逐券回复的跨轮归属。"""

from copy import deepcopy
import unittest

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.master_db_source import MasterDataDbSource
from huaxia.tester_batch import MoneyWorkflowParser, _LocalDslClient
from scripts.spot_eval.fields import message


_A = '8375123'
_B = '8375124'
_A_NAME = '26雪岭合成01'
_B_NAME = '26星渊合成02'
_LIST = f'对券 {_A}\n{_B}'


def _parser(*, missing_b=False, same_code_second_market=False):
    terms = [f'模拟债券甲\t{_A_NAME}\t{_A}\tIB']
    if not missing_b:
        terms.append(f'模拟债券乙\t{_B_NAME}\t{_B}\tSH')
    if same_code_second_market:
        terms.append(f'另一市场模拟甲\t{_A_NAME}\t{_A}\tSH')
    service = EsFuzzyService(use_env_credentials=False, db_source=MasterDataDbSource())
    service.sync_files_payload(
        [{'filename': 'hx_yingmi_bond_es_sync_20261215.txt', 'content': '\n'.join(terms)}],
        push_remote=False,
    )
    return MoneyWorkflowParser(_LocalDslClient('money_market'), fuzzy_service=service)


def _turn(parser, seq, text, direction='received'):
    sender = '我方' if direction == 'sent' else '对方'
    msg = message(f'm{seq}', 'qa-peer', sender, '我方', '对方', direction,
                  f'2026-12-15T09:00:{seq:02d}+08:00', text, seq)
    rows, _ = parser(msg)
    ((state, _),) = parser.sessions.values()
    return rows, state['collateral_records']


def _conclusions(records, code):
    return [bond.get('eligibility') for record in records for bond in record.get('bond_items', ())
            if str(bond.get('bond_code')).partition('.')[0] == code]


class MoneyReplyBindingTests(unittest.TestCase):
    def test_partial_reply_only_shows_its_bond_and_merges_into_original_ticket(self):
        for form, reply in enumerate((f'验券 {_A} 不通过', f'验券 {_A_NAME} 不通过', f'{_A_NAME} 不通过')):
            with self.subTest(form=form):
                parser = _parser()
                request, before = _turn(parser, 1, _LIST, 'sent')
                snapshot = deepcopy((request, before))
                self.assertEqual([r['bond_code'] for r in request], [_A + '.IB', _B + '.SH'])
                self.assertEqual(len(before), 1)
                rows, after = _turn(parser, 2, reply)
                self.assertEqual([(r['bond_code'], r['eligible']) for r in rows], [(_A + '.IB', '不通过')])
                self.assertEqual([r['record_id'] for r in after], [before[0]['record_id']])
                self.assertEqual(_conclusions(after, _A), ['不通过'])
                self.assertEqual(len(_conclusions(after, _B)), 1)
                self.assertNotIn(_conclusions(after, _B)[0], ('通过', '不通过'))
                self.assertTrue({'m1', 'm2'} <= set(after[0]['source_message_ids']))
                self.assertEqual((request, before), snapshot)

    def test_later_group_reply_does_not_overwrite_explicit_rejection(self):
        for form, reply in enumerate((f'验券 {_A} 不通过', f'{_A_NAME} 不通过', f'{_A} 不通过')):
            with self.subTest(form=form):
                parser = _parser()
                _turn(parser, 1, _LIST, 'sent')
                denied, records = _turn(parser, 2, reply)
                self.assertEqual([r['eligible'] for r in denied], ['不通过'])
                previous = deepcopy((denied, records))
                rows, final = _turn(parser, 3, '都通过')
                self.assertFalse(any(r.get('bond_code') == _A + '.IB' and r.get('eligible') == '通过'
                                     for r in rows))
                self.assertEqual(_conclusions(final, _A), ['不通过'])
                self.assertEqual((denied, records), previous)

    def test_unmatched_second_request_does_not_make_first_request_a_safe_target(self):
        parser = _parser(missing_b=True)
        first, _ = _turn(parser, 1, f'对券 {_A}', 'sent')
        missing, _ = _turn(parser, 2, f'对券 {_B}', 'sent')
        self.assertEqual(first[0]['bond_code'], _A + '.IB')
        self.assertEqual(missing[0]['bond_code'], _B)
        rows, records = _turn(parser, 3, '都通过')
        self.assertNotIn('通过', _conclusions(records, _A))
        self.assertFalse(any(r.get('eligible') == '通过' for r in rows))
        self.assertTrue(any(r.get('_risk') for r in rows))

    def test_single_complete_request_allows_successful_bulk_confirmation(self):
        parser = _parser()
        _turn(parser, 1, _LIST, 'sent')
        rows, records = _turn(parser, 2, '都通过')
        self.assertEqual([(r['bond_code'], r['eligible']) for r in rows],
                         [(_A + '.IB', '通过'), (_B + '.SH', '通过')])
        self.assertEqual(_conclusions(records, _A), ['通过'])
        self.assertEqual(_conclusions(records, _B), ['通过'])

    def test_same_digits_but_conflicting_markets_cannot_mutate_the_original_bond(self):
        parser = _parser(same_code_second_market=True)
        _, initial = _turn(parser, 1, f'对券 {_A}.IB', 'sent')
        rid = initial[0]['record_id']
        _, records = _turn(parser, 2, f'验券 {_A}.SH 不通过')
        original = [r for r in records if r['record_id'] == rid]
        self.assertEqual(len(original), 1)
        self.assertEqual(_conclusions(original, _A), _conclusions(initial, _A))
        self.assertEqual(len(_conclusions(original, _A)), 1)
        self.assertNotIn('不通过', _conclusions(original, _A))

    def test_multiple_matching_requests_do_not_consume_a_reply_by_list_order(self):
        parser = _parser()
        _turn(parser, 1, f'对券 {_A}', 'sent')
        _, pending = _turn(parser, 2, f'对券 {_A}', 'sent')
        prior = {r['record_id']: _conclusions([r], _A) for r in pending}
        self.assertEqual(len(prior), 2)
        _, final = _turn(parser, 3, f'验券 {_A} 不通过')
        self.assertEqual({r['record_id']: _conclusions([r], _A)
                          for r in final if r['record_id'] in prior}, prior)
