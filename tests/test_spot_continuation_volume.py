"""合成对话：纯量只能续接本笔明确议价，不能自动拍板、录入行情或改成交。"""

import unittest
from copy import deepcopy

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.spot_bond_context import process_spot_message
from scripts.spot_eval.original import business_rows, projection_context
from scripts.spot_eval.project import convert, inquiry_ids


def send(index, text, *, direction='received', state=None, **values):
    message = {
        'message_id': f's{index}',
        'session_id': 'dealers',
        'conversation_id': 'dealers',
        'source_account_id': 'portfolio-a',
        'our_trader_name': '本方甲',
        'counterparty_name': '对方乙',
        'message_time': '2026-12-15T15:53:00+08:00',
        'message_direction': direction,
        'sender_id': 'trader-a' if direction == 'sent' else 'trader-b',
        'raw_text': text,
        **values,
    }
    return process_spot_message(message, state)


def offer(text='240289.IB 2.31 bid'):
    return send(1, text, direction='sent')['state']


class SpotVolumeContinuationTests(unittest.TestCase):
    def test_fresh_bid_then_short_counter_fragment_and_only_volume(self):
        state = offer('240289.IB\n2.31 bid可以')
        hold = send(2, '这边有', state=state)
        self.assertEqual(hold['message_analysis']['primary_intent'], 'CHAT')
        out = send(3, '3000', state=hold['state'])
        current = out['state']['inquiries'][0]
        f = current['fields']
        self.assertEqual(out['message_analysis']['primary_intent'], 'COUNTER_QUOTE')
        self.assertEqual(current['status'], 'negotiating')
        self.assertFalse(out['quote_results'] or out['deal_results'] or out['state']['deals'])
        self.assertEqual(f['counter_volume_wan'], 3000)
        self.assertEqual(f['counter_yield_pct'], 2.31)
        self.assertEqual(f['ofr_yield_pct'], 2.31)
        self.assertIsNone(f['volume_wan'])
        self.assertIsNone(f.get('counter_market_ofr_yield_pct'))
        self.assertIsNone(current.get('firm_counter_yield_pct'))
        self.assertEqual(f['counter_price_form'], '收益率')
        self.assertIsNone(hold['state']['inquiries'][0]['fields']['counter_yield_pct'])

    def test_direct_sell_symmetric_and_idempotent(self):
        state = offer('240289.IB 2.43 ofr')
        out = send(2, '5k', state=state, message_time='2026-12-15T15:54:00+08:00')
        f = out['state']['inquiries'][0]['fields']
        self.assertEqual((f['bid_yield_pct'], f['bid_volume_wan']), (2.43, 5000))
        self.assertEqual((f['ofr_yield_pct'], f['ofr_volume_wan']), (2.43, None))
        self.assertEqual(out['deal_results'], [])
        again = send(2, '5k', state=out['state'])
        self.assertEqual(again['state'], out['state'])

    def test_no_formal_market_quote_but_original_view_has_counter_size_and_price(self):
        builder = SpotBusinessSheetBuilder()
        state = {}
        for i, text in enumerate(('240289.IB 2.31 bid', '这边有', '3000')):
            message = {
                'message_id': f'x{i}',
                'session_id': 'demo',
                'conversation_id': 'demo',
                'message_direction': 'received' if i else 'sent',
                'source_account_id': 'portfolio-a',
                'our_trader_name': '甲',
                'sender_id': '乙' if i else '甲',
                'sender_name': '乙' if i else '甲',
                'counterparty_name': '乙',
                'message_time': '2026-12-15T15:53:00+08:00',
                'raw_text': text,
            }
            out = process_spot_message(message, state)
            state = out.pop('state')
            builder.add_message(
                message,
                out,
                state=state,
                session_key='demo',
                session_seq=i + 1,
                session_pair='demo',
                source_kind='合成验收',
            )
        ids = inquiry_ids(out, state, 'demo')
        lines = builder.finalize()
        self.assertEqual(lines['quote_rows'], [])
        self.assertEqual(lines['deal_rows'], [])
        records = []
        for row in lines['inquiry_rows']:
            if row['message_id'] == message['message_id']:
                rec = convert(row, '询价')
                rec['verified_inquiry'] = rec['inq_id'] in ids
                records.append(rec)
        self.assertEqual(len(records), 1)
        self.assertIsNone(records[0]['ofr'])
        self.assertEqual((records[0]['counter_price'], records[0]['counter_qty']), (2.31, 3000))
        final = business_rows({'records': records, **projection_context(message, out, state, ids)})
        self.assertEqual(len(final), 1)
        self.assertEqual((final[0]['ofr'], final[0]['ofr_qty']), (2.31, 3000))

    def test_rapid_split_reply_handles_milliseconds_but_not_late_replies(self):
        lead = send(2, '这边有', state=offer(), message_time='2026-12-15T15:53:00.721+08:00')
        for stamp, expected in [('15:53:01.118', 2.31), ('15:53:00.000', None), ('15:54:10', None)]:
            with self.subTest(stamp=stamp):
                out = send(3, '1200', state=lead['state'], message_time=f'2026-12-15T{stamp}+08:00')
                self.assertEqual(out['state']['inquiries'][0]['fields']['counter_yield_pct'], expected)

    def test_existing_counter_terms_protected(self):
        state = send(2, '2.38', state=offer())['state']
        self.assertEqual(state['inquiries'][0]['fields']['counter_yield_pct'], 2.38)
        out = send(3, '1000', state=state)
        self.assertEqual(out['state']['inquiries'][0]['fields']['counter_yield_pct'], 2.38)

    def test_explicit_new_price_wins(self):
        out = send(2, '2.38 1000', state=offer())
        f = out['state']['inquiries'][0]['fields']
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.38, 1000))

    def test_reject_disconnected_conversations(self):
        for extra in (
            {'counterparty_name': '对方丙'},
            {'source_account_id': 'portfolio-b'},
            {'message_time': '2026-12-16T00:01:00+08:00'},
            {'message_time': '2026-12-15T15:51:00+08:00'},
            {'message_time': '2026-12-15T23:51:00+08:00'},
            {'message_time': ''},
        ):
            with self.subTest(extra=extra):
                out = send(2, '3000', state=offer(), **extra)
                self.assertIsNone(out['state']['inquiries'][0]['fields']['counter_yield_pct'])

    def test_reject_intervening_messages(self):
        for bridge in (
            '今天天气很好',
            '去吃午饭',
            '不要了',
            '等我改价',
            '撤单',
            '另外一只呢',
            '还聊这个吗',
            '改天再说',
            '240290.IB',
            '这个价不行',
            '量可以吗',
            '价格OK',
            '卖完了',
            '已出完',
            '无余量',
            '已经卖光',
            '今天有雪',
            '出去吃饭',
            '出差了',
            '给客户发邮件',
            '是否有量',
            '如果有',
            '有事',
            '部分可以吗',
        ):
            with self.subTest(bridge=bridge):
                hold = send(2, bridge, state=offer())
                out = send(3, '3000', state=hold['state'])
                self.assertFalse(out['deal_results'])
                self.assertFalse(
                    any(i['fields'].get('counter_yield_pct') == 2.31 for i in out['state']['inquiries'])
                )

    def test_supply_phrase_must_describe_available_quantity(self):
        for lead in ('我这边能给', '有一些', '还有量', '可供数量', '这边有'):
            with self.subTest(lead=lead):
                partial = send(2, lead, state=offer())
                out = send(3, '2000', state=partial['state'])
                fields = out['state']['inquiries'][0]['fields']
                self.assertEqual((fields.get('counter_yield_pct'), fields.get('counter_volume_wan')), (2.31, 2000))
                self.assertFalse(out['quote_results'] or out['deal_results'])

    def test_reject_ambiguous_stale_quoted_and_closed(self):
        for mode in (
            'quote',
            'partial_book',
            'stale',
            'foreign_leg',
            'broadcast',
            'same_bond',
            'locked',
            'negated',
            'unpriced',
            'other_side',
            'partial',
            'matched',
            'previous_volume',
            'declined',
            'reference',
            'sender_change',
        ):
            with self.subTest(mode=mode):
                state = offer()
                item = state['inquiries'][0]
                f = item['fields']
                if mode == 'quote':
                    f['counter_market_quote_id'] = 'sq-expired'
                elif mode == 'partial_book':
                    f['counter_market_ofr_yield_pct'] = 2.4
                elif mode == 'stale':
                    item['updated_message_id'] = 's0'
                elif mode == 'foreign_leg':
                    f['counter_net_price'] = 101.61
                elif mode == 'broadcast':
                    state['message_quote_links']['s1'].append('sq-second')
                elif mode == 'same_bond':
                    other = deepcopy(item)
                    other['inquiry_id'] = 'si-pending'
                    state['inquiries'].append(other)
                elif mode == 'locked':
                    item['deal_locked'] = True
                elif mode == 'negated':
                    state['sources']['s1']['raw_text'] = '240289.IB 2.31 bid 不做了'
                elif mode == 'unpriced':
                    state['sources']['s1']['raw_text'] = '240289.IB bid'
                elif mode == 'other_side':
                    state['sources']['s1']['raw_text'] = '240289.IB 2.31 ofr'
                elif mode == 'partial':
                    f['filled_volume_wan'] = 100
                elif mode == 'matched':
                    item['status'] = 'matched'
                elif mode == 'previous_volume':
                    f['volume_wan'] = 2000
                elif mode == 'declined':
                    item['last_proposer'] = 'counter'
                elif mode == 'reference':
                    state['sources']['s1']['reference_price_only'] = True
                else:
                    state = send(2, '还有', state=state, sender_id='trader-c')['state']
                out = send(3, '3000', state=state)
                self.assertFalse(
                    any(i['fields'].get('counter_yield_pct') == 2.31 for i in out['state']['inquiries'])
                )

    def test_reject_other_forms_and_without_direction(self):
        for src in (
            '240289.IB 净价101.5 bid',
            '240289.IB 全价103.6 bid',
            '240289.IB 2.31',
            '240289.IB 2.31 bid 2000',
            '240289.IB 2.31 bid\n240290.IB 2.32 bid',
        ):
            with self.subTest(src=src):
                out = send(2, '2000', state=offer(src))
                self.assertFalse(
                    any(i['fields'].get('counter_yield_pct') is not None for i in out['state']['inquiries'])
                )
