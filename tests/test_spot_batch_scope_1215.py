"""批量承接的否定、引用和作用范围。全部使用本地合成消息。"""

import unittest

from huaxia.spot_bond_context import process_spot_message


def book(number):
    return f'1.1Y 12060{number}.IB 26合成MTN00{number} 1.95 ofr 2000 AAA'


def turn(state, text, sent=False, **fields):
    n = state.get('turn_seq', 0) + 1
    message = {
        'conversation_id': 'scope',
        'message_id': f'scope-{n}',
        'message_time': f'2026-12-01T09:{n:02d}:00+08:00',
        'message_direction': 'sent' if sent else 'received',
        'sender_id': 'me' if sent else 'peer',
        'content_type': 'text',
        'raw_text': text,
        **fields,
    }
    return process_spot_message(message, state)


class BatchScopeTest(unittest.TestCase):
    def setUp(self):
        self.market = turn({}, book(1) + '\n' + book(2))['state']

    def test_rejection_question_and_condition_do_not_take_offers(self):
        for line in ('这两个都拿不了', '这几个都要吗', '如果这两个都给我吧', '这俩都拿？'):
            with self.subTest(case=len(line)):
                result = turn(self.market, line, True)
                self.assertFalse(result['state']['inquiries'])
                self.assertFalse(result['state']['recent_batch_inquiry_ids'])

    def test_new_consecutive_quotes_supersede_an_older_batch_as_the_scope(self):
        state = turn(self.market, book(3))['state']
        state = turn(state, book(4))['state']
        result = turn(state, '这几只都给我吧', True)
        self.assertEqual({i['fields']['bond_code'] for i in result['state']['inquiries']}, {'120603', '120604'})
        self.assertEqual([i['status'] for i in result['message_items'] if i.get('inquiry_id')], ['matched'] * 2)

    def test_explicit_batch_reply_is_not_replaced_by_the_newer_group(self):
        state = turn(self.market, book(3) + '\n' + book(4))['state']
        result = turn(state, '这两个都给我吧', True, reply_to_message_id='scope-1')
        done = turn(result['state'], 'done')
        self.assertEqual({d['fields']['bond_code'] for d in done['deal_results']}, {'120601', '120602'})

    def test_batch_confirmation_prefixes_and_suffixes_are_equivalent(self):
        for line in ('done', 'done all', 'ttl done', 'all done', 'done ttl'):
            with self.subTest(line=line):
                accepted = turn(self.market, '这两个都给我吧', True)
                done = turn(accepted['state'], line)
                self.assertEqual(len(done['deal_results']), 2)
                self.assertEqual(len(turn(done['state'], 'done')['state']['deals']), 2)

    def test_a_single_amount_does_not_multiply_across_the_batch(self):
        accepted = turn(self.market, '这两个都给我吧', True)
        done = turn(accepted['state'], 'done 1500')
        self.assertFalse(done['deal_results'])
        self.assertEqual(done['processing_status'], 'needs_clarification')
        self.assertFalse(done['message_analysis']['llm_patch_allowed'])

    def test_unknown_explicit_reference_cannot_fall_back_to_any_other_order(self):
        accepted = turn(self.market, '这两个都给我吧', True)
        done = turn(accepted['state'], 'done', target_quote_id='sq-invalid')
        self.assertFalse(done['state']['deals'])
        self.assertEqual(done['processing_status'], 'needs_clarification')

    def test_unreferenced_batch_cannot_reopen_a_month_old_book(self):
        result = turn(self.market, '这两个都给我吧', True, message_time='2027-01-05T11:12:00+08:00')
        self.assertFalse(result['state']['inquiries'])
        self.assertFalse(result['deal_results'])

    def test_refreshed_group_has_its_own_last_seen_time(self):
        fresh = turn(self.market, book(1) + '\n' + book(2), message_time='2027-01-05T11:12:00+08:00')
        result = turn(fresh['state'], '这两个都给我吧', True, message_time='2027-01-05T11:13:00+08:00')
        self.assertEqual(len(result['state']['recent_batch_inquiry_ids']), 2)

    def test_counter_group_after_stale_market_reuses_active_orders_only(self):
        state = self.market
        for number in (3, 4):
            state = turn(
                state,
                f'26合成MTN00{number} 1.99 bid 1000',
                True,
                message_time=f'2027-01-05T11:0{number}:00+08:00',
            )['state']
            state = turn(
                state,
                f'26合成MTN00{number} 1.97 给你 2k',
                message_time=f'2027-01-05T11:0{number}:40+08:00',
            )['state']
        accepted = turn(state, '这两个都给我吧', True, message_time='2027-01-05T11:10:00+08:00')
        self.assertEqual(len(accepted['state']['inquiries']), 2)
        done = turn(accepted['state'], 'done', message_time='2027-01-05T11:11:00+08:00')
        self.assertEqual(len(done['deal_results']), 2)
        self.assertEqual(
            {(t['fields']['yield_pct'], t['fields']['volume_wan']) for t in done['deal_results']},
            {(1.97, 2000)},
        )

    def test_cancelled_and_renewed_quotes_cannot_reuse_an_already_closed_ticket(self):
        accepted = turn(self.market, '这两个都给我吧', True)
        original = turn(accepted['state'], 'done')
        repeated = turn(original['state'], '这两个都给我吧', True)
        self.assertEqual(repeated['state']['deals'], original['state']['deals'])
        self.assertEqual(len(repeated['state']['inquiries']), 2)
        self.assertFalse(repeated['state']['recent_batch_inquiry_ids'])
