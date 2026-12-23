"""分别验证明确总供给、成交确认、原挂单和本次新增可供量。"""
import unittest

from huaxia.spot_bond_context import process_spot_message

BOND = '250201.IB 25国开01'
START = BOND + ' bid 2.18 2000万'
OFFER = BOND + ' ofr 2.18 2000万'
TICKET = BOND + ' 2.18 2000万 星湖银行出给华夏理财'


def flow(*turns):
    state = {}
    for i, rec in enumerate(turns, 1):
        sent, text, *opts = rec
        msg = dict(source_account_id="test", conversation_type="single", conversation_id="test-supply",
                   message_direction="sent" if sent else "received", sender_id="me" if sent else "you",
                   message_id='t'+str(i), message_time=f'2026-12-16T10:01:{i:02d}+08:00',
                   our_trader_name='华夏理财', counterparty_name='星湖银行', llm_enabled=False,
                   content_type="text", source_text_complete=True, raw_text=text)
        out = process_spot_message(dict(msg, **(opts[0] if opts else {})), state)
        state = out["state"]
    return out


def first_lot(total='一共5000万', confirm='2k先done'):
    return [(True, START), (False, total), (False, TICKET), (False, confirm)]


class TestSupply(unittest.TestCase):
    def test_first_amount_on_the_next_day_keeps_its_original_zero_credit(self):
        for side,parties in [('bid','星湖银行出给华夏理财'),('ofr','华夏理财出给星湖银行')]:
            with self.subTest(side=side):
                start = [(True,BOND+' '+side+' 2.18'),(False,'成交')]
                ticket = BOND+' 2.18 2000万 '+parties
                def quoted(text,seq):
                    return (False,text,{'message_time':f'2026-12-17T09:02:{seq:02d}+08:00','reply_to_message_id':'t2'})
                prev = flow(*start)['state']
                old, = prev['deals']
                self.assertFalse(old['fields'].get('volume_wan'))
                series = [*start,quoted(ticket,1)]
                current = flow(*series)['state']
                deal, = current['deals']
                self.assertEqual(old['deal_id'],deal['deal_id'])
                self.assertEqual(deal.get('credited_volume_wan'),2000)
                self.assertEqual(current['inquiries'][0]['fields']['filled_volume_wan'],2000)
                series.append(quoted(ticket,2))
                repeated = flow(*series)
                self.assertEqual(repeated['state']['inquiries'][0]['fields']['filled_volume_wan'],2000)
                self.assertFalse(repeated['deal_results'])
                series.append(quoted('撤销成交',3))
                withdrawn = flow(*series)['state']
                self.assertEqual(withdrawn['inquiries'][0]['fields']['filled_volume_wan'],0)
                self.assertEqual(withdrawn['deals'][0]['status'],'withdrawn')

    def test_partial_size_reply_uses_only_the_negotiated_rate(self):
        for reply in ('只有一笔1000万', '有个1k', '只剩下1000万', '有1000万的量', '只有1k能出',
                      '他那边只有1000万', '客户只有1k', '他就剩一笔1k'):
            with self.subTest(reply=reply):
                dialog = [(True, START), (False, '收到'), (False, reply)]
                out = flow(*dialog)
                q, = out['state']['inquiries']
                self.assertEqual(q['fields']['counter_volume_wan'], 1000)
                self.assertEqual(q['fields']['counter_yield_pct'], 2.18)
                self.assertEqual(q['fields']['volume_wan'], 2000)
                self.assertIsNone(q.get('firm_counter_yield_pct'))
                self.assertFalse(out['quote_results'])
                self.assertFalse(out['deal_results'])
                self.assertFalse(flow(*dialog, (False,'done'))['deal_results'])

    def test_partial_size_reply_has_no_cross_side_or_conditional_price(self):
        for reply in ('可能只有一笔1000万', '有个1k吗', '老板再看，我问问', '有1k的量就好了', '价格再议，有个1k',
                      '其他家只有1k', '客户可能有1k', '他只有3000万', '客户问还有1k吗'):
            with self.subTest(reply=reply):
                out = flow((True,START), (False,'收到'), (False,reply))
                self.assertFalse(out['deal_results'])
                self.assertFalse(any(q.get('counter_price_basis') for q in out['state']['inquiries']))

    def test_offer_total_gets_only_one_credit(self):
        for confirm in ('2k先done', '先2k done', '2000万先成交'):
            for phrase in ('可以5000', '5000可以', '可以5k'):
                with self.subTest(confirm=confirm, phrase=phrase):
                    chain = first_lot(confirm=confirm)
                    before = flow(*chain)['state']
                    self.assertEqual(len(before['inquiries']), 1)
                    self.assertEqual(len(before['deals']), 1)
                    out = flow(*chain, (True, phrase))
                    self.assertFalse(out['deal_results'])
                    old, new = out['state']['inquiries']
                    self.assertNotEqual(old['inquiry_id'], new['inquiry_id'])
                    self.assertEqual(old['fields']['counter_volume_wan'], 5000)
                    self.assertEqual(old['fields']['remaining_volume_wan'], 0)
                    self.assertEqual(new['fields']['volume_wan'], 5000)
                    self.assertEqual(new['fields']['remaining_volume_wan'], 5000)
                    self.assertEqual(new['fields']['filled_volume_wan'], 0)
                    self.assertEqual(new['fields']['yield_pct'], 2.18)
                    self.assertEqual(new['fields']['our_direction'], 'bid')
                    self.assertNotIn('supply_basis', new)
                    self.assertEqual(new['created_message_id'], out['message_id'])
                    self.assertEqual(new['source_message_ids'], [out['message_id']])
                    self.assertEqual(old, before['inquiries'][0])
                    self.assertEqual(before['deals'][0]['credited_volume_wan'], 2000)
                    self.assertFalse(new['fields'].get('our_account_raw'))
                    self.assertEqual(out['state']['deals'], before['deals'])

    def test_after_second_report_no_phantom_balance(self):
        out = flow(*first_lot(), (True, '可以5000'), (False, TICKET.replace('2000万', '3000万')))
        old, new = out['state']['inquiries']
        x, y = out['state']['deals']
        self.assertEqual(x['inquiry_id'], old['inquiry_id'])
        self.assertEqual(y['inquiry_id'], new['inquiry_id'])
        self.assertEqual(x['credited_volume_wan']+y['credited_volume_wan'], 5000)
        self.assertEqual(new['fields']['remaining_volume_wan'], 0)

    def test_equal_size_alone_is_not_a_total(self):
        for total, request in [('还有5000万', '可以5000'), ('5000万', '可以5000'),
                               ('一共5000万', '可以4000'), ('一共5000万', '再来5000万'),
                               ('一共5000万', '另外可以5000'), ('共计5000万', '我可以5000吗')]:
            with self.subTest(total=total, request=request):
                state = flow(*first_lot(total=total), (True, request))['state']
                self.assertFalse(any(q.get('supply_basis') for q in state['inquiries']))
                self.assertEqual(len(state['deals']), 1)
                self.assertEqual(state['deals'][0]['credited_volume_wan'], 2000)

    def test_extra_offer_is_opposite_speaker_only(self):
        for addition, expected in [('还有1000万', 3000), ('另有2k', 4000), ('还有3,500.5万', 5500.5)]:
            with self.subTest(addition=addition):
                out = flow((False, OFFER), (False, addition))
                q, = out['state']['inquiries']
                quote, = out['state']['quotes']
                self.assertEqual(q['fields']['counter_volume_wan'], expected)
                self.assertEqual(q['fields']['counter_volume_parts_wan'], [2000, expected - 2000])
                self.assertEqual(q['fields']['counter_yield_pct'], 2.18)
                self.assertEqual(q['fields']['counter_market_ofr_volume_wan'], expected)
                self.assertEqual(quote['fields']['ofr_volume_wan'], expected)
                self.assertIsNone(q['fields']['volume_wan'])
                self.assertEqual(q['version'], 2)
                self.assertEqual(quote['version'], 2)
                self.assertEqual(q['source_quote_version'], quote['version'])
                self.assertFalse(out['deal_results'])

    def test_not_all_followup_volume_is_additive(self):
        for sent, text in [(False, '改成1000万'), (False,'还有1000万吗'), (False,'一共1000万'),
                           (False, '1000万'), (True,'还有1000万'), (False,'还有1000万 2.23'),
                           (False, '只剩1000万'), (False, '还有1000万的话再谈')]:
            with self.subTest(sent=sent,text=text):
                state = flow((False, OFFER), (sent, text))['state']
                self.assertFalse(any(q['fields'].get('counter_volume_wan')==3000 for q in state['inquiries']))
                self.assertFalse(any(q['fields'].get('ofr_volume_wan')==3000 for q in state['quotes']))
                self.assertFalse(state['deals'])
