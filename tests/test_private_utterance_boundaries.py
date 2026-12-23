"""业务字段、方向和主数据均不参与决定句界。"""
import ast
from pathlib import Path
import unittest


class TextBoundaries(unittest.TestCase):
    def test_adjacent_offers_keep_their_own_predicate_and_group(self):
        from huaxia.spot_bond_context import process_spot_message
        for gap in ('，',',','；','\n',' 同时 ',' '):
            raw='ofr 25衡建02 2.02 2000'+gap+'bid 25淮新Y2 2.05 3000'
            m = dict(message_id='m',raw_text=raw,conversation_type='single',sender_id='other',
                     source_account_id='self',message_direction='received',conversation_id='room',
                     message_time='2026-12-23T10:00:00+08:00')
            r=process_spot_message(m)
            q=r['quote_results']
            self.assertEqual([(x['fields']['bond_name'],x['fields']['quote_side']) for x in q],
                             [('25衡建02','ofr'),('25淮新Y2','bid')])
            self.assertEqual(q[0]['fields']['ofr_volume_wan'],2000)
            self.assertEqual(q[1]['fields']['bid_volume_wan'],3000)
            deal_state = r['state']
            legs = deal_state['inquiries']
            self.assertEqual(len(legs), 2)
            self.assertFalse(deal_state['deals'])
            qids = [row['quote_id'] for row in q]
            order_ids = [row['inquiry_id'] for row in legs]
            self.assertEqual(len(set(qids + order_ids)), 4)
            self.assertEqual(len({row['root_quote_key'] for row in legs}), 2)
            focus = deal_state['conversation_focus']
            self.assertEqual(focus['stage'], 'inquiry')
            self.assertEqual(focus['ids'], order_ids)
            self.assertEqual(focus['group_ids'], order_ids)
            changes = r['message_analysis']['context_delta']
            self.assertEqual(changes['focus'], focus)
            self.assertEqual(len(changes['segments']), 2)
            expected_terms = [('ofr', 'bid', 2.02, 2000), ('bid', 'ofr', 2.05, 3000)]
            for quote_row, inquiry_row, segment, terms in zip(q, legs, changes['segments'], expected_terms):
                market_side, own_side, rate, amount = terms
                quoted = quote_row['fields']
                market = inquiry_row['fields']
                self.assertEqual((quoted[market_side + '_yield_pct'], quoted[market_side + '_volume_wan']), (rate, amount))
                self.assertEqual(market['bond_name'], quoted['bond_name'])
                self.assertEqual(market['our_direction'], own_side)
                self.assertEqual(market['counter_market_quote_side'], market_side)
                self.assertEqual((market['counter_yield_pct'], market['counter_volume_wan']), (rate, amount))
                paired = 'counter_market_' + market_side
                self.assertEqual((market[paired + '_yield_pct'], market[paired + '_volume_wan']), (rate, amount))
                for suffix in ('_yield_pct', '_volume_wan'):
                    self.assertIsNone(quoted.get(own_side + suffix))
                    self.assertIsNone(market.get('counter_market_' + own_side + suffix))
                self.assertEqual(inquiry_row['related_quote_ids'], [quote_row['quote_id']])
                self.assertEqual(market['counter_market_quote_id'], quote_row['quote_id'])
                self.assertEqual(inquiry_row['root_quote_key'], quote_row['root_quote_key'])
                self.assertEqual(inquiry_row['source_quote_version'], quote_row['version'])
                self.assertEqual((segment['action'], segment['status']), ('quote', 'applied'))
                self.assertCountEqual(segment['target_ids'], [quote_row['quote_id'], inquiry_row['inquiry_id']])

    def test_text_only(self):
        from huaxia import utterance
        module = ast.parse(Path(utterance.__file__).read_text(encoding='utf-8'))
        for node in ast.walk(module):
            if isinstance(node, ast.Import):
                self.assertEqual([i.name for i in node.names], ['re'])
            self.assertNotIsInstance(node, ast.ImportFrom)
        for raw, expected in (
                ('招行不改农行改3000', ['招行不改', '农行改3000']),
                ('农行改3,500.25万 并且 招行不改', ['农行改3,500.25万', '招行不改']),
                ('农行改3000  招行改4000', ['农行改3000','招行改4000']),
                ('先成交3000剩下的再退245出3000', ['先成交3000','剩下的再退245出3000']),
                ('只要领导同意，成交3000', ['只要领导同意，成交3000']),
                ('量从2000万改为3,500.25万，价不变', ['量从2000万改为3,500.25万，价不变'])):
            for domain in ('spot', 'money'):
                units = utterance.segment_utterance(raw,domain)
                self.assertEqual([raw[u['start']:u['end']] for u in units],expected)
                self.assertEqual([u['text'] for u in units],expected)

    def test_do_not_create_a_price_or_direction_in_the_language_layer(self):
        from huaxia.utterance import segment_utterance
        for who in ('农行','招行','乙行','项目甲'):
            units = segment_utterance(who+'改3000，甲行不改','spot')
            self.assertEqual([p['action'] for p in units], ['amend','hold'])
            for p in units:
                self.assertFalse(set(p) & {'our_direction','price','bond_name','amount','inquiry_id'})

    def test_scope_is_kept_and_an_embedded_document_is_not_shattered(self):
        from huaxia.utterance import segment_utterance
        for raw, domain in (
                ('1.38e+8000隔夜1.48','money'),
                ('1.49 7D来不来 单笔5E\n14d 1.51\n7d正常出1.5','money'),
                ('7月2日+0，26农行01 (257722.SH)，面值2000万，净价101.287元，约定号【211】\n'
                 '卖出方：示例银行\n买入方：测试理财','spot'),
                ('除了乙行，其余都改3000','spot')):
            self.assertEqual([p['text'] for p in segment_utterance(raw,domain)], [raw])

    def test_repeated_leading_modifiers_stay_with_the_next_predicate(self):
        from huaxia.utterance import segment_utterance
        from huaxia.spot_bond_parser import parse_market_quotes
        raw=('2.11 ofr 2621011 26农行永续03A 2000 2.32 ofr 2621022 26招商永续02B 3000 '
             '2.43 ofr 2621033 26工行永续03B 4000')
        for suffix in ('','\n7月2日+0，26农行01 (257722.SH)，面值2000万，净价101.287元，约定号【211】\n'
                        '卖出方：示例银行\n买入方：测试理财'):
            first=segment_utterance(raw+suffix,'spot')[0]
            self.assertTrue(first['text'].startswith(raw))
            self.assertFalse(first.get('members'))
            qs,_=parse_market_quotes(first['text'].splitlines()[0])
            self.assertEqual([(q['bond_code'],q['ofr_yield_pct']) for q in qs],
                             [('2621011',2.11),('2621022',2.32),('2621033',2.43)])

    def test_preserving_terms_does_not_replace_pending_modification(self):
        import json
        from huaxia.context_workflow import prepare_context
        from huaxia.workflow_wire import loads_workflow_object
        msg = dict(message_id='m1',conversation_id='c',source_account_id='a',sender_id='a',
                   message_direction='sent',message_time='2026-12-23T10:00:00+08:00',raw_text='出隔夜2亿1.65')
        base = prepare_context(json.dumps(msg),'{}')['state_json']
        for text in ('利率改为1.59；其他不变','利率改为1.59；金额不变'):
            current = dict(msg,message_id='m2',message_time='2026-12-23T10:00:09+08:00',raw_text=text)
            result=prepare_context(json.dumps(current),base)
            state=loads_workflow_object(result['state_json'],'state')
            self.assertEqual(state['last_content']['kind'],'modification')
            self.assertTrue(state['last_content']['quote_id'])
