"""动作边界和执行时序。每条消息仅占一个会话轮次。"""
import json
import unittest

from huaxia.spot_bond_context import process_spot_message


SECURITY = '2621011.IB 26农行永续03A'
OTHER = '2621022.IB 26招商永续02B'


def record(n, text, sender='sent', **kwargs):
    return dict(message_id=f't{n}', source_account_id='private', conversation_id='clause',
                sender_id='us' if sender=='sent' else 'other', message_direction=sender,
                conversation_type='single', raw_text=text, counterparty_name='向阳银行',
                our_trader_name='交易员甲', content_type='text',
                message_time=f'2026-12-23T10:10:{n:02d}+08:00', llm_enabled=False, **kwargs)


class Program(unittest.TestCase):
    def test_model_can_only_locate_complete_independent_actions(self):
        from huaxia.conversation_state import conversation_plan
        raw='农行改3000  招行改4000'
        msg=record(1,raw)
        pieces=['农行改3000','招行改4000']
        units = conversation_plan(msg, 'spot')
        self.assertEqual([x['text'] for x in units], pieces)
        self.assertEqual([raw[p['start']:p['end']] for p in units], pieces)
        self.assertTrue(all(p.get('boundary_source') != 'model_verified' for p in units))
        self.assertEqual(conversation_plan(dict(msg, message_direction='received', clauses=pieces), 'spot'), units)
        for forbidden in (['农行改300','0  招行改4000'],['农行改2000','招行改4000'],pieces[::-1],
                          ['改3000','招行改4000'],['农行改3000','招行改4000',''],{},[{}, '改3000']):
            self.assertEqual(conversation_plan(dict(msg, clauses=forbidden), 'spot'), units)
        self.assertEqual(msg['raw_text'], raw)
        gated=record(1,'如果同意 农行改3000  招行改4000')
        self.assertEqual(len(conversation_plan(gated, 'spot')), 1)
        self.assertEqual(conversation_plan(dict(gated, clauses=['如果同意 农行改3000', '招行改4000']), 'spot'), conversation_plan(gated, 'spot'))

    def test_spot_pre_and_final_have_the_same_ordered_business_rows(self):
        from huaxia.spot_bond_workflow import prepare_spot_context, finalize_spot_context
        from huaxia.workflow_wire import loads_workflow_object
        old=prepare_spot_context(json.dumps(record(1,SECURITY+' 2.24 9000万 bid','received')),'{}')
        msg=record(2,'先成交3000，剩下的再退245出3000')
        msg['llm_enabled']=True
        prepared=prepare_spot_context(json.dumps(msg),old['state_json'])
        self.assertEqual(prepared['fast'],'yes')
        attacked=finalize_spot_context(json.dumps({'clauses':['成交9000','农行撤单'],'events':[]}),
                                       json.dumps(msg),old['state_json'])
        for response in (prepared,attacked):
            result=loads_workflow_object(response['result_json'],'result')
            rows=result['business_rows']
            self.assertEqual([r['intent_category']for r in rows],['成交','询价'])
            self.assertEqual([(r['our_price'],r['our_volume_wan'])for r in rows],[(2.24,3000),(2.245,3000)])

    def test_compound_condition_does_not_consume_a_separate_valid_instruction(self):
        from huaxia.conversation_state import conversation_plan
        text = '出7D 2亿 1.65%；如果对方同意，成交'
        self.assertEqual([u['text']for u in conversation_plan(record(1,text),'money')],
                         ['出7D 2亿 1.65%','如果对方同意，成交'])
        self.assertEqual([u['action']for u in conversation_plan(record(1,'出隔夜2亿1.65；拿7D3亿1.78'),'money')],
                         ['quote','take'])
    def test_finish_then_reoffer_is_one_message_and_two_ordered_actions(self):
        before = process_spot_message(record(1, SECURITY + ' 2.24 9000万 bid', 'received'))['state']
        for sep in ('，', ',', '。', '；', ';', '\n', '\r\n', ' ', ''):
            with self.subTest(separator=repr(sep)):
                raw = '先成交3000' + sep + '剩下的再退245出3000'
                msg = record(2, raw)
                result = process_spot_message(msg, before)
                s = result['state']
                self.assertEqual(result['issues'], [])
                self.assertEqual(s['seen_message_ids'], ['t1', 't2'])
                self.assertEqual(s['turn_seq'], 2)
                self.assertEqual(s['version'], before['version'] + 1)
                self.assertEqual(s['sources']['t2']['raw_text'], raw)
                self.assertEqual(set(s['sources']), {'t1', 't2'})
                self.assertNotIn('hxclause-', json.dumps(result))
                order, next_order = s['inquiries']
                deal, = result['deal_results']
                self.assertEqual(deal['inquiry_id'], order['inquiry_id'])
                self.assertEqual((deal['fields']['yield_pct'], deal['fields']['volume_wan']), (2.24, 3000))
                f = next_order['fields']
                self.assertEqual((f['bond_code'], f['our_direction'], f['yield_pct'], f['volume_wan']),
                                 ('2621011', 'ofr', 2.245, 3000))
                self.assertNotEqual(next_order['inquiry_id'], order['inquiry_id'])
                self.assertNotEqual(next_order['root_quote_key'], order['root_quote_key'])
                self.assertFalse(f.get('counter_market_quote_id'))
                self.assertNotIn('source_quote_version', next_order)
                self.assertEqual(next_order['created_message_id'], 't2')
                self.assertEqual(deal['source_message_id'], 't2')
                self.assertTrue(order['deal_locked'])
                self.assertEqual(s['conversation_focus']['ids'], [next_order['inquiry_id']])
                units=result['message_analysis']['context_delta']['segments']
                self.assertEqual([raw[x['start']:x['end']] for x in units], ['先成交3000', '剩下的再退245出3000'])
                self.assertIn(deal['deal_id'], units[0]['target_ids'])
                self.assertIn(next_order['inquiry_id'], units[1]['target_ids'])
                self.assertEqual(process_spot_message(msg, s)['state']['deals'], s['deals'])
                after = process_spot_message(record(3,'改3500'),s)['state']
                self.assertEqual(after['deals'], s['deals'])
                self.assertEqual(after['inquiries'][-1]['fields']['volume_wan'],3500)

    def test_connector_is_not_a_bond_or_a_new_authorization(self):
        before=process_spot_message(record(1,SECURITY+' 2.24 9000万 bid','received'))['state']
        for suffix in ('然后退245再出3000','接着退245再出3000','然后农行退245再出3k'):
            with self.subTest(suffix=suffix):
                r=process_spot_message(record(2,'先成交3000 '+suffix),before)
                old, fresh = r['state']['inquiries']
                self.assertEqual(fresh['fields']['yield_pct'],2.245)
                self.assertEqual(fresh['fields']['volume_wan'],3000)
                self.assertNotEqual(old['root_quote_key'], fresh['root_quote_key'])
                self.assertNotIn('hxclause-',json.dumps(r))

    def test_model_boundary_does_not_apply_invented_fields(self):
        from huaxia.spot_bond_workflow import prepare_spot_context,finalize_spot_context
        from huaxia.workflow_wire import loads_workflow_object
        data = (f'1) {SECURITY} 2.41 2000万 明天+0 华夏理财 出给 向阳银行\n'
                f'2) {OTHER} 2.13 7000万 明天+0 华夏理财 出给 向阳银行')
        s=prepare_spot_context(json.dumps(record(1,data,'received')),'{}')['state_json']
        m=record(2,'农行改3000  招行改4000')
        m['llm_enabled']=True
        raw=json.dumps(m)
        direct = prepare_spot_context(raw, s)
        self.assertEqual(direct['fast'], 'yes')
        before = loads_workflow_object(s, 'state')
        original_ids = [row['deal_id'] for row in before['deals']]
        self.assertEqual(len(set(original_ids)), 2)
        expected_text = m['raw_text']
        original_versions = [row['version'] for row in before['deals']]

        def verify_execution(output):
            state = loads_workflow_object(output['state_json'], 'state')
            deals = state['deals']
            self.assertEqual([row['deal_id'] for row in deals], original_ids)
            self.assertEqual([row['version'] for row in deals], [v + 1 for v in original_versions])
            self.assertEqual([row['fields']['volume_wan'] for row in deals], [3000, 4000])
            self.assertEqual(state['sources'][m['message_id']]['raw_text'], expected_text)
            result = loads_workflow_object(output['result_json'], 'result')
            segments = result['message_analysis']['context_delta']['segments']
            self.assertEqual([s['target_ids'] for s in segments], [[key] for key in original_ids])
            self.assertEqual([expected_text[s['start']:s['end']].strip() for s in segments], expected_text.split())
            return deals, segments

        expected = verify_execution(direct)
        for parts in (['农行改3000', '招行改4000'], ['农行改5000', '招行改4000'], [], None):
            model={'clauses':parts,'events':[{'intent':'MODIFY','fields':{'volume_wan':9999}}]}
            out=finalize_spot_context(json.dumps(model),raw,s)
            self.assertEqual(verify_execution(out), expected)

    def test_named_no_change_has_its_own_target(self):
        raw = (f'1) {SECURITY} 2.41 2000万 明天+0 华夏理财 出给 向阳银行\n'
               f'2) {OTHER} 2.13 7000万 明天+0 华夏理财 出给 向阳银行')
        s = process_spot_message(record(1,raw,'received'))['state']
        first, second = s['deals']
        for instruction in ('农行改3000，招行不改','农行改3000招行不改','招行不改；农行改3000',
                            '农行改3000 招行不改','招行不改农行改3000','招行不改 农行改3000',
                            '农行改3000并且招行不改','农行改3000万 招行不动','农行改3k 招行不改'):
            with self.subTest(instruction=instruction):
                r = process_spot_message(record(2,instruction),s)
                a,b=r['state']['deals']
                self.assertEqual((a['deal_id'],a['fields']['volume_wan']),(first['deal_id'],3000))
                self.assertEqual(second,b)
                units=r['message_analysis']['context_delta']['segments']
                self.assertEqual(len(units),2)
                hold,=[x for x in units if x['action']=='keep']
                self.assertEqual(hold['intent'], 'hold')
                self.assertEqual(hold['status'], 'unchanged')
                self.assertEqual(hold['target_ids'],[second['deal_id']])
                self.assertEqual(units[0]['action']=='keep',instruction.startswith('招行'))

    def test_reply_to_reoffer_cannot_reuse_old_deal_verb(self):
        s=process_spot_message(record(1,SECURITY+' 2.24 9000万 bid','received'))['state']
        s=process_spot_message(record(2,'先成交3000，剩下的再退245出3000'),s)['state']
        for sender in ('sent','received'):
            out=process_spot_message(record(3,'好',sender),s)
            self.assertEqual(out['state']['deals'],s['deals'])
            self.assertFalse(out['deal_results'])
            self.assertEqual(out['state']['inquiries'][-1],s['inquiries'][-1])
            self.assertNotIn('MATCH_CONFIRM',out['message_intents'])

    def test_multiple_identical_actions_are_kept_in_source_order(self):
        state = process_spot_message(record(1, SECURITY+' BID 2.31 3000万'))['state']
        text='量改成3,500万，量改成4,500万'
        r=process_spot_message(record(2,text),state)
        order,=r['state']['inquiries']
        self.assertEqual((order['fields']['yield_pct'], order['fields']['volume_wan']),(2.31,4500))
        units = r['message_analysis']['context_delta']['segments']
        self.assertEqual([text[u['start']:u['end']]for u in units],['量改成3,500万','量改成4,500万'])

    def test_do_not_promote_a_condition_or_use_bond_suffix_as_price(self):
        state=process_spot_message(record(1,SECURITY+' BID 2.31 3000万'))['state']
        for raw in ('只要领导同意，3000万成交', '如果价格不变，先成交3000，剩下的再退245出3000'):
            result=process_spot_message(record(2,raw,'received'),state)
            self.assertFalse(result['deal_results'])
            self.assertEqual(result['state']['inquiries'],state['inquiries'])
