"""本方与对手议价、行方复核及配对边界的独立合成回归。"""

import json
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from scripts.spot_eval.project import evaluate, inquiry_ids
from scripts.spot_eval.scoring import load_review, score_message, score_rows, summary


def inquiry(**kwargs):
    return {
        'intent': '询价',
        'inq_id': 'si-demo',
        'verified_inquiry': True,
        'name': '合成甲',
        'side': 'bid',
        'ofr': 2.99,
        'ofr_qty': 8000,
        'bid': 2.02,
        'bid_qty': 6500,
        'counter_price': 2.06,
        'counter_qty': 3000,
        **kwargs,
    }


class NegotiatedValuesTest(TestCase):
    def test_only_real_same_session_inquiry_proves_identity(self):
        result = {
            'current_results': [
                {'inquiry_id': 'deal-only', 'deal_id': 'd'},
                {'inquiry_id': 'quote-only', 'quote_id': 'q'},
                {'inquiry_id': 'different', 'conversation_id': 's2'},
                {'inquiry_id': 'current', 'conversation_id': 's1'},
            ]
        }
        state = {'conversation_id': 's1', 'inquiries': [{'inquiry_id': 'si-demo'}]}
        self.assertEqual(inquiry_ids(result, state, 's1'), {'si-demo', 'current'})
        self.assertEqual(inquiry_ids({}, state, 's2'), set())

    def test_use_opposite_negotiated_values_without_mutating_original_book(self):
        for direction, market, preserved in [('bid', 'ofr', 'bid'), ('ofr', 'bid', 'ofr')]:
            rec = inquiry(side=direction)
            saved = deepcopy(rec)
            checks, view = evaluate({market: 2.06, market + '_qty': 3000}, rec)
            self.assertTrue(all(checks.values()))
            self.assertEqual(view[preserved], rec[preserved])
            self.assertEqual(view[preserved + '_qty'], rec[preserved + '_qty'])
            self.assertEqual(rec, saved)

    def test_unverified_unknown_or_display_only_records_keep_book(self):
        for fields in [
            {'verified_inquiry': False},
            {'inq_id': ''},
            {'side': ''},
            {'intent': '行情'},
            {'intent': '成交'},
            {'counter_price': None, 'counter_qty': None},
        ]:
            flags, _ = evaluate({'ofr': 2.99, 'ofr_qty': 8000}, inquiry(**fields))
            self.assertTrue(all(flags.values()))

    def test_partial_negotiation_never_borrows_price_or_size_from_previous_book(self):
        for price, qty in [(None, 3000), (2.06, None), (2.06, 0)]:
            row = inquiry(counter_price=price, counter_qty=qty, tail=True, prior={'ofr': 2.99, 'ofr_qty': 8000})
            flags, view = evaluate({'ofr': 2.99, 'ofr_qty': 8000}, row)
            self.assertEqual((view.get('ofr'), view.get('ofr_qty')), (price, qty))
            self.assertFalse(any(flags.values()))

    def test_mixed_review_does_not_consume_a_scored_lot(self):
        item = {
            'mid': 'm',
            'tab': 2,
            'gold': [
                {'name': '合成甲', 'intent': '询价', 'ofr': 2.06, 'ofr_qty': 3000},
                {'name': '合成甲', 'intent': '行情', 'ofr': 2.06},
                {'intent': '成交'},
            ],
        }
        measured = {'records': [inquiry()]}
        rows = score_message(item, measured, review={'m/1': '复核量'})
        self.assertEqual([x['status'] for x in rows], ['excluded', 'passed', 'empty'])
        self.assertFalse(rows[0]['flags'])
        self.assertIsNone(rows[0]['actual'])
        self.assertEqual(rows[1]['actual']['original_position'], 1)
        self.assertEqual(rows[1]['conditions']['ofr'], '询价对手议价')
        counts = summary(rows)
        self.assertEqual([counts[k] for k in ('graded', 'excluded', 'empty', 'fields')], [1, 1, 1, 2])

    def test_pairing_still_requires_distinct_measured_records(self):
        item = {'mid': 'm', 'tab': 3, 'gold': [{'intent': '行情', 'ofr': 2.06}] * 2}
        observed = {'m': {'records': [inquiry()]}}
        vals = summary(score_rows([item], observed))
        self.assertEqual((vals['graded'], vals['passed'], vals['failed'], vals['failed_messages']), (2, 1, 1, 1))

    def test_frozen_review_rejects_unknown_duplicate_or_empty_annotation(self):
        item = {'mid': 'm', 'gold': [{'name': '合成甲'}]}
        with TemporaryDirectory() as folder:
            p = Path(folder) / 'review.json'
            for content in ['{"m/1":"A","m/1":"B"}', '{"m/2":"A"}', '{"m/1":" "}']:
                p.write_text(content, encoding='utf-8')
                with self.assertRaises(ValueError):
                    load_review(p, [item])
            ok = {'m/1': '待复核'}
            p.write_text(json.dumps(ok), encoding='utf-8')
            self.assertEqual(load_review(p, [item]), ok)
