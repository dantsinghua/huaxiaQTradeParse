"""仅用合成记录验证账本、检索降级和同权逐档配对。"""
import random
import unittest
from unittest.mock import patch

from huaxia.bond_identity import resolve_bond_identity
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from scripts.spot_eval import bank_review, original, project, scoring


class QuoteSlots(unittest.TestCase):
    def setUp(self):
        self.state = {}

    def emit(self, mid, qid, tenor, *, reply='', **changes):
        quote = dict(quote_id=qid, funding_direction='出', tenor=tenor, **changes)
        message = dict(message_id=mid, reply_to_message_id=reply, message_direction='sent',
                       message_time='2026-12-18 10:00:00', our_trader_name='synthetic')
        items = build_repo_mq_messages({'state': self.state, 'quote_results': [quote]},
                                       message=message, session_id='synthetic')
        return [item['payload'] for item in items]

    def test_tenor_collision_releases_old_slot_and_keeps_both_ids(self):
        a = self.emit('m1', 'a', '1D', rate_pct=1, amount_wan=5)[0]['data']['quoteId']
        b = self.emit('m2', 'b', '7D', rate_pct=2)[0]['data']['quoteId']
        moved = self.emit('m3', 'a', '7D')[0]['data']
        self.assertEqual((moved['quoteId'], moved['ratePct'], moved['amountWan']), (a, None, None))
        c = self.emit('m4', 'c', '1D', rate_pct=3)[0]
        self.assertEqual(c['eventType'], 'quote.created')
        self.assertEqual(len({a, b, c['data']['quoteId']}), 3)
        self.assertEqual(self.emit('m5', 'a', '7D', rate_pct=4)[0]['data']['quoteId'], a)
        self.assertEqual(self.emit('m6', '', '7D', reply='m2', rate_pct=5)[0]['data']['quoteId'], b)
        self.assertEqual(self.emit('m7', '', '7D', status='cancelled'), [])
        independent = self.emit('m8', 'd', '7D', rate_pct=6)[0]
        self.assertEqual(independent['eventType'], 'quote.created')
        self.assertNotIn(independent['data']['quoteId'], (a, b))

    def test_snapshot_alias_and_old_slot_after_reload(self):
        a = self.emit('m1', 'a', '1D', quote_snapshot_id='snapshot', amount_wan=3)[0]['data']['quoteId']
        ledger = self.state['_repo_mq_ledger']
        ledger['quotes'] = {'synthetic|出|1D': next(iter(ledger['quotes'].values()))}
        b = self.emit('m2', 'b', '7D', rate_pct=1)[0]['data']['quoteId']
        moved = self.emit('m3', 'a2', '7D', quote_snapshot_id='snapshot')[0]['data']
        self.assertEqual(moved['quoteId'], a)
        self.assertNotEqual(moved['quoteId'], b)
        self.assertEqual(set(ledger['quotes']), {a, b})
        self.assertEqual(self.emit('m4', 'c', '1D')[0]['eventType'], 'quote.created')
        self.assertEqual(self.emit('m5', 'b', '7D', status='cancelled')[0]['data']['quoteId'], b)
        self.assertEqual(self.emit('m6', '', '7D', rate_pct=3)[0]['data']['quoteId'], a)

    def test_multiple_slots_in_one_message_require_unambiguous_reference(self):
        quotes = [dict(quote_id=k, funding_direction='出', tenor='7D', rate_pct=i)
                  for i, k in enumerate(('a', 'b', 'c'), 1)]
        items = build_repo_mq_messages(
            {'state': self.state, 'quote_results': quotes}, session_id='synthetic',
            message=dict(message_id='m1', message_time='2026-12-18 10:00:00', our_trader_name='synthetic'),
        )
        ids = [item['payload']['data']['quoteId'] for item in items]
        self.assertEqual(len(set(ids)), 3)
        self.assertEqual(self.emit('m2', '', '7D', reply='m1', rate_pct=9), [])
        update = self.emit('m3', 'b', '14D', reply='m1', rate_pct=9)[0]
        self.assertEqual(update['data']['quoteId'], ids[1])
        self.assertEqual(self.emit('m4', '', '7D', status='cancelled'), [])
        self.assertEqual(self.emit('m5', 'c', '7D', rate_pct=4)[0]['data']['quoteId'], ids[2])


class _Lookup:
    def __init__(self, response):
        self.response = response
        self.calls = 0

    def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=True):
        self.calls += 1
        if isinstance(self.response, Exception):
            raise self.response
        return self.response

    def fuzzy_match(self, payload):
        raise AssertionError('unexpected retry')


class SearchDegradation(unittest.TestCase):
    def test_type_error_and_invalid_response_are_not_cache_misses(self):
        for response, reason in (
            (TypeError('private-backend-value'), 'BOND_SEARCH_TYPE_ERROR'),
            (None, 'ES_INVALID_RESPONSE'), ({}, 'ES_INVALID_RESPONSE'),
            ({'matches': {}}, 'ES_INVALID_RESPONSE'), ({'matches': [None]}, 'ES_INVALID_RESPONSE'),
        ):
            with self.subTest(reason=reason):
                service = _Lookup(response)
                warnings = []
                self.assertEqual(resolve_bond_identity(service, '810001', 'IB', warnings=warnings), (None, None))
                self.assertEqual([w['code'] for w in warnings], [reason])
                self.assertEqual(service.calls, 1)
                self.assertNotIn('private-backend-value', str(warnings))
                rows = project_money_rows({'message_id': 'm'}, {'collateral_results': [
                    {'kind': 'BOND_LIST', 'bond_items': [{'bond_code': '810001', 'market': 'IB'}]},
                ]}, fuzzy_service=service)
                self.assertEqual(rows[0]['bond_code'], '810001.IB')
                self.assertIn(reason, rows[0]['_risk'])
                self.assertEqual(service.calls, 2)

    def test_empty_result_and_legacy_lookup_remain_valid(self):
        warnings = []
        self.assertEqual(resolve_bond_identity(_Lookup({'matches': []}), '810001', warnings=warnings),
                         (None, None))
        self.assertEqual(warnings, [])

        class Legacy:
            def fuzzy_match(self, payload):
                return {'matches': [{'code': payload['text'], 'short_name': 'synthetic'}]}

        hit, warning = resolve_bond_identity(Legacy(), '810001')
        self.assertEqual(hit['short_name'], 'synthetic')
        self.assertIsNone(warning)


def _tied_slots(seed):
    # 12 个唯一标的与 4 个同权候选穿插。逐档位置和判分固定为 65e27be 的完整矩形结果。
    rng = random.Random(seed)
    repeated = rng.sample(range(16), 4)
    order = list(range(16))
    rng.shuffle(order)
    gold = [dict(code=str(810000 + i), intent='询价', own_price=1, own_qty=1) for i in range(16)]
    actual = [dict(gold[i]) for i in order]
    for row in [*gold, *actual]:
        if int(row['code']) - 810000 in repeated:
            row.update(code=str(819000 + rng.randrange(2)), own_price=rng.randrange(2),
                       own_qty=rng.randrange(2), side=rng.choice(['bid', 'ofr']))
    return gold, actual


class OrderedScores(unittest.TestCase):
    def test_exclusions_and_per_slot_scores(self):
        gold, actual = _tied_slots(168)
        rows = scoring.score_message(dict(gold=gold, mid='m', tab='s'), {'records': actual},
                                     review={'m/7': 'excluded'})
        self.assertEqual([r['actual']['original_position'] for r in rows],
                         [4, 2, 1, 3, 7, 16, 15, 9, 14, 5, 10, 8, 12, 11, 13, 6])
        self.assertEqual([(r['id'], r['status']) for r in rows if r['status'] != 'passed'],
                         [('m/4', 'failed'), ('m/6', 'failed'), ('m/7', 'excluded')])

    def test_original_detail_ids_and_failures(self):
        rows = list(original.pair_details(*_tied_slots(35)))
        self.assertEqual([r['actual_slot'] for r in rows],
                         [9, 3, 11, 2, 13, 7, 12, 5, 4, 10, 14, 16, 1, 15, 6, 8])
        self.assertEqual([r['slot'] for r in rows if r['bad']], [3, 11, 12, 13])

    def test_bank_matching_keeps_original_tie_order_and_drops_unrelated_pair(self):
        gold, actual = _tied_slots(11)
        pairs = bank_review._match_slots([(i, row, '') for i, row in enumerate(gold)], actual)
        self.assertEqual([pairs.get(i) for i in range(16)],
                         [6, 3, 10, 11, 1, 0, 2, 14, 13, 12, 7, 5, 15, None, 4, 8])

    def test_unique_and_single_column_fast_paths(self):
        rows = [dict(code=str(810000 + i), intent='询价') for i in range(500)]
        with patch.object(project, 'rank', wraps=project.rank) as rank:
            self.assertEqual(project.assign(rows[:300], rows[299::-1]), [(r, r) for r in rows[:300]])
            self.assertEqual(rank.call_count, 0)
            self.assertEqual(project.assign(rows, rows[:1])[0], (rows[0], rows[0]))
            self.assertEqual(rank.call_count, 500)
