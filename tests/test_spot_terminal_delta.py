"""新版与旧版终端的对比按每条消息做一对一配对。"""

from copy import deepcopy
from unittest import TestCase

from scripts.spot_eval.terminal_delta import align, changes, summarize


def level(price=2.1, qty=2000, code='110101.IB', row=1):
    return {'intent': '行情', 'code': code, 'ofr': price, 'ofr_qty': qty, 'row': row}


class TerminalDeltaTest(TestCase):
    def test_distinct_order_is_not_a_price_change(self):
        old = [level(row=3), level(2.2, row=4)]
        new = [level(2.2, row=11), level(row=12)]
        info = changes(old, new)
        self.assertTrue(info['reordered'])
        self.assertFalse(info['diffs'])

    def test_equal_duplicate_rows_do_not_disappear(self):
        old = [level(row=4), level(row=5)]
        new = [level(row=6)]
        info = changes(old, new)
        self.assertEqual([(left['row'], right) for left, right, _ in info['diffs']], [(5, None)])
        self.assertFalse(info['reordered'])

    def test_existing_equal_row_is_not_reused_by_the_modified_lot(self):
        old = [level(row=5), level(2.2, row=6)]
        new = [level(2.2, row=7), level(qty=3000, row=8)]
        saved = deepcopy((old, new))
        ((left, right, fields),) = changes(old, new)['diffs']
        self.assertEqual((left['row'], right['row'], fields), (5, 8, ['ofr_qty']))
        self.assertEqual(saved, (old, new))

    def test_additions_removals_and_zero_vs_missing_are_independent(self):
        old = [level(qty=None)]
        new = [level(qty=0), level(code='110102.IB')]
        deltas = changes(old, new)['diffs']
        self.assertEqual(deltas[0][2], ['ofr_qty'])
        self.assertIsNone(deltas[1][0])
        self.assertEqual(len(align([], [])), 0)
        self.assertFalse(changes([], [])['diffs'])

    def test_no_entity_is_fabricated_when_multiple_unrelated_bonds_change(self):
        old = [level(), level(code='110102.IB')]
        new = [level(code='110103.IB'), level(code='110104.IB')]
        self.assertTrue(all(a is None or b is None for a, b in align(old, new)))

    def test_identity_or_intent_changes_are_visible_to_terminal_user(self):
        a = level()
        b = {**a, 'code': '110102.IB', 'intent': '询价'}
        self.assertEqual(changes([a], [b])['diffs'][0][2], ['intent', 'code'])

    def test_summary_counts_changed_messages_once(self):
        m1 = changes([level(), level(2.3)], [level(2.12), level(2.5)])
        m2 = changes([], [])
        result = summarize([m1, m2])
        self.assertEqual((result['messages'], result['changed'], result['edited']), (2, 1, 2))
