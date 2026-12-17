"""合成数据验证消息核对、对齐和原始业务投影。"""
import unittest

from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_io import associate
from scripts.spot_eval.original import business_rows, compare_messages
from scripts.spot_eval.project import inquiry_ids


class OriginalMessageAccuracy(unittest.TestCase):
    def test_distinct_session_and_conversation(self):
        state = {'conversation_id': 'im', 'inquiries': [{'inquiry_id': 'ok'}, {'inquiry_id': 'x', 'session_id': 'else'}]}
        self.assertEqual(inquiry_ids({}, state, 'case', conversation='im'), {'ok'})
        self.assertEqual(inquiry_ids({}, state, 'case', conversation='different'), set())

    def test_unlabelled_pass_doubts_count_and_corrected_fields_only(self):
        messages = [dict(mid=str(i), session='case') for i in range(5)]
        actual = {m['mid']: [dict(intent='询价', side='bid', own_qty=1000)] for m in messages}
        labels = [dict(**m, index=i, gold=[]) for i, m in enumerate(messages, 1)]
        labels[1]['gold'] = [dict(own_qty=0, review='uncertain')]
        labels[2]['gold'] = [dict(own_qty=200, side='ofr', exclude_fields=['own_qty'])]
        labels[3]['gold'] = [dict(own_qty=300, exclude_fields=['own_qty'])]
        labels[4]['gold'] = [dict(own_qty=1000), dict(own_qty=1000)]
        details, totals = compare_messages(messages, actual, labels)
        self.assertEqual((totals['passed'], totals['failed'], totals['excluded']), (1, 3, 1))
        self.assertEqual(details[2]['bad'], ['side'])
        self.assertEqual(details[4]['bad'], ['own_qty'])

    def test_deal_is_not_inquiry_size_and_market_legs_keep_their_type(self):
        event = {'records': [dict(intent='成交', name='国开测试', side='bid', price=2.1, own_qty=300,
                                  deal_qty=300, linked_inquiry='a')],
                 'targets': {'a': dict(our_direction='bid', volume_wan=800, yield_pct=2.09, bond_name='国开测试',
                                       counter_yield_pct=2.1, counter_volume_wan=300,
                                       counter_market_prices={'bid': {'kind': 'N', 'value': 99.3}})}}
        row, = business_rows(event)
        self.assertEqual((row['own_price'], row['own_qty'], row['deal_qty']), (2.09, 800, 300))
        self.assertEqual((row['bid_type'], row['ofr_type']), ('净价', '收益率'))
        self.assertEqual((row['bid'], row['ofr']), (99.3, 2.1))

    def test_organisation_and_group_protect_same_name_and_body(self):
        def entry(mid, org, group):
            return dict(mid=mid, sender='甲', receiver='乙', sender_org=org, receiver_org='丙',
                        group=group, text='相同')
        data = [entry('1', 'A', '1'), entry('2', 'B', '1'), entry('3', 'A', '2')]
        links, missing = associate(data, list(reversed(data)))
        self.assertFalse(missing)
        self.assertEqual({k: v['mid'] for k, v in links.items()}, {'1': '1', '2': '2', '3': '3'})
        links, missing = associate(data, [entry('4', '', '')])
        self.assertFalse(links)
        self.assertEqual(len(missing), 1)

    def test_same_turn_directed_offer_only_projects_the_unique_linked_leg(self):
        from scripts.spot_eval.original import bind_counter_offers
        latest = {'inquiries': [dict(inquiry_id='i', related_quote_ids=['qa'], updated_message_id='m')]}
        result = {'message_analysis': {'target_inquiry_ids': ['i']}, 'quote_results': [{'quote_id': 'qa'}]}
        m = dict(message_id='m', message_direction='received', raw_text='盘口\n2.33 给你 1500')
        quotes = [dict(intent='行情', quote_id='qa', name='甲', bid=2.4, ofr=2.2, ofr_qty=1000),
                  dict(intent='行情', quote_id='qb', name='乙', ofr=2.8)]
        inq = dict(intent='询价', inq_id='i', name='甲', side='bid', verified_inquiry=True,
                   counter_price=2.33, counter_qty=1500, counter_price_type='收益率')
        rows = business_rows(dict(records=[*quotes, inq], bindings=bind_counter_offers(m, result, latest)))
        self.assertEqual([(r.get('bid'), r.get('ofr'), r.get('ofr_qty')) for r in rows if r['intent'] == '行情'],
                         [(2.4, 2.33, 1500), (None, 2.8, None)])
        self.assertEqual(quotes[0]['ofr'], 2.2)
        self.assertFalse(bind_counter_offers({**m, 'message_direction': 'sent'}, result, latest))
        self.assertFalse(bind_counter_offers({**m, 'raw_text': '问一下可以给你吗？'}, result, latest))

    def test_app_reports_all_original_messages_on_attach(self):
        items = [dict(mid=str(i), tab=0, sheet='sheet', row=i+1, sender='甲', receiver='乙',
                      seq=i+1, time='', direction='sent', text=f'内容{i}', session='case') for i in range(4)]
        job = BatchJob('raw', items)
        job.phase = 'completed'
        job.finished = 4
        job.results = {it['mid']: [dict(intent='询价', own_price=2)] for it in items}
        job.attach([{**items[0], 'gold': [dict(intent='询价', own_price=3, reason='存疑')]},
                    {**items[1], 'gold': [dict(intent='询价', own_price=3, reason='明确错标')]},
                    {**items[2], 'gold': [dict(intent='询价', own_price=2)]}])
        m = job._metrics()
        self.assertEqual((m['original_passed'], m['original_counted'], m['original_excluded']), (2, 3, 1))
        self.assertEqual(m['original_accuracy'], 2/3)
