"""私聊交易生命周期。只对业务含义和允许的字段做断言，不靠历史消息编号。"""
import copy
import json
import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


A = '250201.IB 25国开01 bid 2.18 2000万'
B = '250202.IB 25国开02 ofr 2.23 3000万'
TICKET = '250203.IB 25国开03 2.26 1500万 星湖银行出给华夏理财'
ABC = '25农行永续01BC 242580045.IB 2.24 2000万 星湖银行出给华夏理财'
CMB = '25招商永续02B 242580047.IB 2.35 1000万 星湖银行出给华夏理财'


def msg(raw, n, incoming=False, ref=None, **overrides):
    m = dict(source_account_id='T', conversation_id='unit-pv', conversation_type='single',
             message_id='m'+str(n), sender_id='X' if incoming else 'T', content_type='text',
             message_direction='received' if incoming else 'sent', source_text_complete=True,
             message_time=f'2026-12-16T09:{n//60:02d}:{n%60:02d}+08:00',
             llm_enabled=False, raw_text=raw, counterparty_name='对手乙', our_trader_name='本方甲')
    if ref:
        m['reply_to_message_id'] = 'm'+str(ref)
    return dict(m, **overrides)


def run(*turns):
    state = {}
    for i, entry in enumerate(turns, 1):
        m = entry if isinstance(entry, dict) else msg(entry, i)
        out = process_spot_message(m, state)
        state = out['state']
    return out


def volumes(state):
    return [z['fields']['volume_wan'] for z in state['deals']]


def values(state):
    return {key:state.get(key, []) for key in ('inquiries', 'quotes', 'deals')}


class PrivateSpotState(unittest.TestCase):
    def test_explicit_fresh_order_does_not_mutate_live_order_of_same_bond(self):
        old='2621011.IB 26农行永续03A OFR 2.35 2700万'
        for text in ('另报 2621011.IB 26农行永续03A OFR 2.33 3600万','另起一笔 26农行永续03A OFR 2.33 3600万',
                     '26农行永续03A OFR 2.33 3600万，另报','26农行永续03A 再出 2.33 3600万',
                     '同券另报 2.33 3600万'):
            for incoming in (False,True):
                with self.subTest(text=text,incoming=incoming):
                    one=msg(old,1,incoming)
                    before=run(one)['state']
                    z=run(one,msg(text,2,incoming))
                    left,right=z['state']['inquiries']
                    self.assertEqual(left,before['inquiries'][0])
                    self.assertNotEqual(left['root_quote_key'],right['root_quote_key'])
                    v=right['fields']
                    pre='counter_' if incoming else ''
                    self.assertEqual((v[pre+'yield_pct'],v[pre+'volume_wan']),(2.33,3600))
                    self.assertEqual(v['our_direction'],'bid'if incoming else 'ofr')
                    self.assertFalse(z['state']['deals'])
        y=run(old,'26农行永续03A 价格改为2.33')['state']
        self.assertEqual(len(y['inquiries']),1)
        self.assertEqual(y['inquiries'][0]['fields']['yield_pct'],2.33)
        z=run(old,'另报 26农行永续03A OFR 2.35 2700万')
        self.assertEqual(len(z['state']['inquiries']),2)
        self.assertEqual(len({j['root_quote_key'] for j in z['state']['inquiries']}),2)

    def test_old_quantity_cannot_change_bond_in_new_topic(self):
        before=run(A,B)['state']
        z=run(A,B,'2000万改成1500万')
        self.assertEqual(values(z['state']),values(before))
        self.assertTrue(z['issues'])
        yy=run(A,B,'3000万改成1500万')['state']
        self.assertEqual([o['fields']['volume_wan']for o in yy['inquiries']],[2000,1500])
        zz=run(A,B,msg('2000万改成1500万',3,False,1))['state']
        self.assertEqual([o['fields']['volume_wan']for o in zz['inquiries']],[1500,3000])

    def test_price_and_size_must_match_every_explicit_identifier(self):
        original='2621011.IB 26农行永续03A OFR 2.35 2700万'
        before=run(original)['state']
        for evidence in ('2621011.SH 26农行永续03A','2621099.IB 26农行永续03A','2621011.IB 26农行永续03B'):
            for change in ('2700万改1900万','量改1900万','价格改2.31'):
                with self.subTest(evidence=evidence,change=change):
                    z=run(original,evidence+' '+change)
                    self.assertEqual(values(z['state']),values(before))
                    self.assertTrue(z['issues'])
        for change in ('2700万改1900万','量改1900万'):
            z=run(original,'2621011.IB 26农行永续03A '+change)
            self.assertEqual(z['state']['inquiries'][0]['fields']['volume_wan'],1900)
            self.assertEqual(z['state']['inquiries'][0]['fields']['yield_pct'],2.35)

    def test_replacement_on_named_bond_never_uses_the_last_other_bond(self):
        a='2621011.IB 26农行永续03A OFR 2.35 2700万'
        b='2621012.IB 26农行永续05A OFR 2.27 3600万'
        for text in ('26农行永续03A 2700万改1900万','2621011.IB 26农行永续03A 2700万改1900万'):
            with self.subTest(text=text):
                s=run(a,b,text)['state']
                self.assertEqual([(row['fields']['volume_wan'],row['fields']['yield_pct'])for row in s['inquiries']],[(1900,2.35),(3600,2.27)])
        self.assertEqual(values(run(a,b,'26农行永续05A 2700万改1900万')['state']),values(run(a,b)['state']))

    def test_trade_noun_followed_by_particle_is_not_a_bond_name(self):
        for t in ('这笔成交的量改为1550万','成交的量改为1550万','这笔成交单的量改为1550万'):
            with self.subTest(text=t):
                self.assertEqual(volumes(run(msg(ABC,1,True),t)['state']),[1550])
                self.assertEqual(volumes(run(msg(ABC+'\n'+CMB,1,True),t)['state']),[2000,1000])

    def test_relative_date_without_speed_preserves_missing_speed(self):
        for token,day in (('明天','2026-12-17'),('今天','2026-12-16')):
            s=run(A,'清算改为'+token,msg('好的',3,True))['state']
            f=s['inquiries'][0]['fields']
            self.assertEqual((f['settlement_raw'],f['delivery_date'],f.get('clearing_offset_days')),(token,day,None))
            self.assertEqual(f['yield_pct'],2.18)

    def test_first_binding_of_an_institution_is_not_product_negotiation(self):
        seq=[A,msg('成交',2,True)]
        old=run(*seq)['state']
        f0=old['inquiries'][0]['fields']
        self.assertTrue(f0['counterparty_institution_from_session'])
        s=run(*seq,msg('对手机构改为向阳银行',3,True))['state']
        f=s['inquiries'][0]['fields']
        self.assertEqual(f['counterparty_institution_raw'],'向阳银行')
        self.assertFalse(f['counterparty_institution_from_session'])
        self.assertEqual(f['filled_volume_wan'],f0['filled_volume_wan'])
        self.assertEqual(s['deals'][0]['fields']['counterparty_name'],'向阳银行')
        after=run(*seq,msg('对手机构改为向阳银行',3,True),msg('对手机构改为星湖银行',4,True))
        self.assertEqual(after['state']['deals'][0]['fields']['counterparty_name'],'向阳银行')

    def test_receipt_reports_business_intent_without_emitting_again(self):
        from huaxia.bond_parser.quebee import build_quebee_mq_messages
        seq=[msg(TICKET+' 明天+0 约定号202',1,True),msg(TICKET+' 明天+0 约定号202',2,True)]
        observed=run(*seq)
        m=observed['message_analysis']
        self.assertEqual(m['primary_intent_cn'],'成交')
        self.assertTrue(m['observation_only'])
        self.assertFalse(m['counts_as_deal'])
        receipt=m['receipt_confirmations'][0]
        self.assertEqual(receipt['deal_id'],observed['state']['deals'][0]['deal_id'])
        self.assertEqual(receipt['version'],1)
        self.assertEqual(receipt['fields']['yield_pct'],2.26)
        self.assertEqual(receipt['fields']['volume_wan'],1500)
        self.assertEqual(observed['state']['deals'][0]['version'],1)
        self.assertEqual(m['deal_count_in_message'],0)
        self.assertFalse(observed['deal_results'])
        self.assertFalse(build_quebee_mq_messages(observed,message=seq[-1],session_id='unit-pv'))

    def test_batch_rejects_missing_identifier_without_reusing_last_receipt(self):
        from huaxia.tester_batch import MoneyWorkflowParser
        class NeverCall:
            def parse(self, *args, **kwargs):
                raise AssertionError('invalid envelope sent to workflow')
        parser=MoneyWorkflowParser(NeverCall())
        for val in (None,'',[],{},'  ',False):
            body=msg('出隔夜 1.45% 1亿',1,message_id=val)
            if val is None:
                body.pop('message_id')
            with self.subTest(kind=type(val).__name__):
                with self.assertRaisesRegex(RuntimeError,'MESSAGE_ID_REQUIRED'):
                    parser(body)
                self.assertFalse(parser.receipts)
                self.assertFalse(parser.sessions)
                self.assertFalse(parser.last_workflow_id)
                self.assertIsNone(parser.last_used_llm)

    def test_unbound_reference_never_counts_as_a_quote(self):
        from huaxia.bond_parser.business_view import build_bond_business_rows
        fwd=msg('2Y 250201.IB 25国开01 2.21/2.18 2000/3000 AAA 昨日中债2.20 09:30:00',1)
        initial=run(fwd)
        self.assertEqual(initial['message_intents'],['BOND_INFO'])
        self.assertFalse(initial['quote_results'])
        self.assertFalse(initial['state']['quotes'])
        self.assertFalse(initial['state']['inquiries'])
        self.assertEqual(initial['message_analysis']['reference_quote_count'],1)
        self.assertEqual(initial['message_analysis']['reference_quotes'][0]['ofr_volume_wan'],3000)
        row,=build_bond_business_rows(initial,message=fwd)
        self.assertEqual(row['intent_category'],'券信息')
        self.assertEqual(row['bid_price'],2.21)
        self.assertEqual(row['ofr_volume_wan'],3000)
        self.assertTrue(row['reference_only'])
        self.assertFalse(run(fwd,msg('成交',2,True))['deal_results'])

    def test_restating_active_market_does_not_approve_an_unknown_size(self):
        from huaxia.bond_parser.quebee import build_quebee_mq_messages
        our='250201.IB 25国开01 2.20'
        board=msg('2Y 250201.IB 25国开01 2.21/2.18 --/-- AAA 昨日中债2.20 09:30:00',2,True)
        first=run(our,board)
        m=msg('不动了',3,True)
        z=run(our,board,m)
        self.assertEqual(z['message_analysis']['reference_quote_count'],1)
        self.assertEqual(len(z['quote_results']),1)
        self.assertTrue(z['quote_results'][0]['reference_only'])
        self.assertEqual(z['quote_results'][0]['fields']['ofr_yield_pct'],2.18)
        self.assertFalse(z['quote_results'][0]['fields']['ofr_volume_wan'])
        self.assertFalse(z['message_analysis']['quote_count_in_message'])
        self.assertFalse(z['deal_results'])
        self.assertEqual(values(z['state']),values(first['state']))
        self.assertFalse(build_quebee_mq_messages(z,message=m,session_id='unit-pv'))
        cancelled=run(our,board,msg('撤销报价',3,True,2),msg('不动了',4,True))
        self.assertFalse(cancelled['quote_results'])

    def test_reference_status_and_nested_idempotency(self):
        base=run(A)['state']
        for status in ('cancelled','expired','superseded','invalid','deleted','withdrawn'):
            q=run(A,msg('先成1000',2,True,1,reply_snapshot=dict(message_id='m1',status=status)))
            self.assertFalse(q['state']['deals'])
            self.assertTrue(q['issues'])
        iid=base['inquiries'][0]['inquiry_id']
        action=msg('量改1500万',2,False,1,reply_snapshot=dict(message_id='m1',target_quote_id=iid))
        first=run(A,action)
        self.assertFalse(first['issues'])
        again=run(A,action,copy.deepcopy(action))
        self.assertEqual(values(again['state']),values(first['state']))
        self.assertFalse(again['issues'])

    def test_derived_parent_is_valid_evidence_but_not_additional_authority(self):
        seq=[A,msg('先成1000',2,True),'改1200']
        prior=run(*seq)['state'];d=prior['deals'][0]
        ctx=dict(message_id='m3',raw_text='改1200',message_direction='sent',
                 inquiries=[dict(inquiry_id=d['inquiry_id'])],deals=[dict(deal_id=d['deal_id'])])
        x=run(*seq,msg('改1500',4,False,3,reply_context=ctx))
        self.assertEqual(volumes(x['state']),[1500])
        self.assertEqual(x['state']['inquiries'][0]['fields']['volume_wan'], 1000)
        self.assertEqual(x['state']['inquiries'][0]['fields']['remaining_volume_wan'], 0)
        self.assertEqual(x['state']['deals'][0]['proposal_before_confirmation']['volume_wan'], 2000)
        self.assertEqual(x['state']['deals'][0]['deal_id'], d['deal_id'])
        y=run(*seq,msg('改1500',4,False,3,reply_context=dict(ctx,inquiries=[dict(inquiry_id='another')])))
        self.assertTrue(y['issues'])
        self.assertEqual(values(y['state']),values(prior))

    def test_stale_price_revision_does_not_leak_quantity_into_a_fill(self):
        first=msg('26津城MTN001 2.36 ofr 5000',1,True)
        change=msg('报价改量1000',2,True,1)
        old=run(first)['state']
        now=run(first,change)['state']
        self.assertEqual(now['quotes'][0]['version'],2)
        self.assertEqual(now['inquiries'][0]['source_quote_version'],2)
        self.assertEqual(now['turn_links']['m1'][0][2],1)
        self.assertEqual(old['inquiries'][0]['fields']['counter_volume_wan'],5000)
        self.assertFalse(run(first,change,msg('先成2500',3,False,2))['state']['deals'])
        self.assertEqual(volumes(run(first,change,msg('成交',3,False,2))['state']),[1000])
        # 明确续成是新的确认，不能以旧笔账面余量拦截。
        additional = run(first,change,msg('先成1000',3,False,2),'再成2500')['state']
        self.assertEqual(volumes(additional), [1000, 2500])
        self.assertEqual(len({d['deal_id'] for d in additional['deals']}), 2)
        self.assertEqual(len({d['inquiry_id'] for d in additional['deals']}), 2)
        self.assertEqual([d['credited_volume_wan'] for d in additional['deals']], [1000, 2500])
        self.assertEqual([o['fields']['remaining_volume_wan'] for o in additional['inquiries']], [0, 0])
        self.assertEqual(additional['quotes'], now['quotes'])
        result=run(first,'我只要2000',msg('报价改量1000',3,True,1),msg('好的',4,True,2))
        self.assertFalse(result['state']['deals'])
        for info in ['不接受','不行，太少了','拿不了','先等一下']:
            with self.subTest(info=info):
                self.assertFalse(run(A,'我只要1000',msg(info,3,True),msg('好的',4,True,2))['state']['deals'])

    def test_reference_nested_target_must_agree(self):
        start=run(A,B)['state']
        wrong=start['inquiries'][1]['inquiry_id']
        for kind in ('reply_snapshot','reply_reference','reply_context'):
            z=run(A,B,msg('先成1000',3,True,1,**{kind:dict(message_id='m1',raw_text=A,target_quote_id=wrong)}))
            self.assertTrue(z['issues'])
            self.assertEqual(values(z['state']),values(start))

    def test_all_reference_envelopes_check_time_and_parties_before_replay(self):
        source=dict(message_id='m1',raw_text=A,message_direction='sent',sender_id='T',
                    source_account_id='T',conversation_id='unit-pv',counterparty_id='X')
        for changes in (dict(counterparty_id='Y'),dict(message_time='2026-12-16T12:00:00+08:00'),
                        dict(message_time='2026-12-17T12:00:00+08:00'),dict(status='ambiguous'),
                        dict(source_text_complete=False), dict(message_time='bad')):
            with self.subTest(changes=changes):
                q=run(msg('先成1000',2,True,1,counterparty_id='X',reply_snapshot=dict(source,**changes)))
                self.assertEqual(len(q['state']['deals'])+len(q['state']['inquiries']),0)
                self.assertTrue(q['issues'])
                self.assertEqual(q['state']['business_date'],'2026-12-16')
        legit=run(msg('先成1000',2,True,1,counterparty_id='X',reply_snapshot=source))
        self.assertEqual(volumes(legit['state']),[1000])
        before=run(A,B)['state']
        for envelope in ('reply_reference','reply_context','reply_snapshot'):
            for mismatch in (dict(raw_text=B),dict(raw_text=A,message_direction='received'),
                             dict(raw_text=A,sender_id='Z'),dict(raw_text=A,message_time='2026-12-16T08:30:00+08:00')):
                with self.subTest(envelope=envelope,mismatch=mismatch):
                    q=run(A,B,msg('先成1000',3,True,1,**{envelope:dict(message_id='m1',**mismatch)}))
                    self.assertEqual(values(q['state']),values(before))
                    self.assertEqual(q['processing_status'],'needs_clarification')
        bad=dict(message_id='m1',inquiries=[dict(inquiry_id=before['inquiries'][1]['inquiry_id'])])
        self.assertEqual(values(run(A,B,msg('先成1000',3,True,1,reply_context=bad))['state']),values(before))

    def test_display_board_is_a_hard_boundary_for_implicit_edits(self):
        seq=['26津城MTN001 2.36 bid 5000',msg('先成1000',2,True),'26海城MTN001 2.54/2.51']
        before=run(*seq)['state']
        for text in ('我方户改为桐花一号','1000改为2000','清算改为明天+0','撤单','撤销报价','改1500','成交撤销'):
            with self.subTest(t=text):
                r=run(*seq,text)
                self.assertEqual(values(r['state']),values(before))
                self.assertTrue(r['issues'])
        r=run(*seq,msg('量改为1200万',4,False,2))
        self.assertEqual(volumes(r['state']),[1200])

    def test_passive_snapshot_and_explicit_quote_do_not_share_a_price(self):
        seq=[A,msg('先成1000',2,True),'25国开02 2.54/2.51','25国开02 BID 2.50 2000万']
        s=run(*seq)['state']
        self.assertEqual(volumes(s),[1000])
        self.assertEqual(s['inquiries'][-1]['fields']['yield_pct'],2.50)
        self.assertEqual(s['inquiries'][-1]['fields']['volume_wan'],2000)
        self.assertNotEqual(s['inquiries'][-1]['root_quote_key'],s['inquiries'][0]['root_quote_key'])

    def test_withdrawn_trade_cannot_be_reopened_by_its_old_confirmation(self):
        seq=[A,msg('先成1000',2,True),msg('撤销成交',3,True)]
        base=run(*seq)['state']
        self.assertEqual(base['deals'][0]['status'],'withdrawn')
        for word in ('先成交1000','再成1000','成交','好的','改1800万'):
            with self.subTest(word=word):
                again=run(*seq,msg(word,4,True,2))
                self.assertEqual(values(again['state']),values(base))
                self.assertFalse(again.get('deal_results'))
        for word in ('先成1000','成交'):
            again=run(*seq,msg(word,4,True,1))
            self.assertEqual(values(again['state']),values(base))
            self.assertFalse(again.get('deal_results'))
        new=run(*seq,'250201.IB 25国开01 bid 2.19 2000万')
        self.assertEqual(len(new['state']['inquiries']),2)
        self.assertEqual(new['state']['inquiries'][1]['fields']['yield_pct'],2.19)

    def test_old_offer_references_and_declined_limits_cannot_revive(self):
        for text in ('先成1000万','先成交1000万'):
            z=run(A,'价改成2.46',msg(text,3,True,1))
            self.assertFalse(z['state']['deals'])
        seq=[A,'我只要1000万']
        for rejection in ('不行','不给了','暂时不能成交','我问一下再说'):
            z=run(*seq,msg(rejection,3,True),msg('好的',4,True,2))
            self.assertFalse(z['state']['deals'])
        a=run(*seq,'你看看',msg('好的',4,True))
        self.assertEqual(volumes(a['state']),[1000])
        self.assertFalse(run(A,'改量到3000万',msg('先成2800万',3,True,1))['state']['deals'])

    def test_relative_volume_uses_available_counter_order_limit(self):
        full=msg('26津城MTN001 2.36 ofr 5000',1,True)
        steps=[full,'先成1000','再成1000']
        s=run(*steps)['state']
        self.assertEqual(volumes(s),[1000,1000])
        # 对手报量用于追溯来源。明确改量后按实际合计核销，原两侧报价保持不变。
        change = msg('改8000',4,True,2)
        changed = run(*steps, change)
        self.assertFalse(changed['issues'])
        larger = changed['state']
        self.assertEqual(volumes(larger), [8000, 1000])
        self.assertEqual(larger['quotes'], s['quotes'])
        self.assertEqual(larger['deals'][1], s['deals'][1])
        self.assertEqual(larger['deals'][0]['deal_id'], s['deals'][0]['deal_id'])
        self.assertEqual([d['credited_volume_wan'] for d in larger['deals']], [8000, 1000])
        order = larger['inquiries'][0]
        self.assertEqual(order['inquiry_id'], s['inquiries'][0]['inquiry_id'])
        self.assertEqual(order['status'], 'matched')
        self.assertTrue(order['deal_locked'])
        self.assertEqual(len(larger['inquiries']), 2)
        self.assertNotEqual(larger['deals'][0]['inquiry_id'], larger['deals'][1]['inquiry_id'])
        self.assertEqual(larger['inquiries'][1], s['inquiries'][1])
        f = order['fields']
        self.assertEqual(f['volume_wan'], 1000)
        self.assertEqual((f['counter_volume_wan'], f['filled_volume_wan'], f['remaining_volume_wan']), (5000, 8000, 0))
        self.assertEqual(larger['inquiries'][1]['fields']['filled_volume_wan'], 1000)
        original = s['deals'][0]['fields']
        ticket = f"{original['bond_name']} {original['yield_pct']} 8000万 明天+0 向阳银行 出给 华夏理财"
        chain = [*steps, change, msg(ticket, 5, True)]
        booked = run(*chain)['state']
        self.assertEqual(booked['deals'][0]['confirmation_stage'], 'broker_ticket')
        self.assertEqual(booked['deals'][0]['deal_id'], s['deals'][0]['deal_id'])
        self.assertEqual(booked['deals'][1], s['deals'][1])
        chain.append(msg(ticket, 6, True))
        repeat = run(*chain)['state']
        self.assertEqual(repeat['deals'], booked['deals'])
        self.assertEqual([o['fields']['filled_volume_wan'] for o in repeat['inquiries']], [8000, 1000])
        self.assertTrue(all(o['fields']['remaining_volume_wan'] == 0 for o in repeat['inquiries']))
        withdrawn = run(*chain, msg('撤销成交', 7, False, 4))['state']
        self.assertEqual(withdrawn['deals'][0]['status'], 'withdrawn')
        self.assertEqual(withdrawn['deals'][1], s['deals'][1])
        rest = withdrawn['inquiries'][0]['fields']
        self.assertEqual((rest['counter_volume_wan'], rest['filled_volume_wan'], rest['remaining_volume_wan']), (5000, 0, 0))
        self.assertEqual(withdrawn['inquiries'][1], s['inquiries'][1])
        correct=run(*steps,msg('改3000',4,True,2))
        self.assertEqual(volumes(correct['state']),[3000,1000])
        self.assertEqual(correct['state']['inquiries'][0]['fields']['remaining_volume_wan'], 0)
        self.assertEqual(correct['state']['inquiries'][1], s['inquiries'][1])
        group = run(*steps,'两笔都改为3000万')['state']
        self.assertEqual(volumes(group), [3000, 3000])
        self.assertEqual([d['deal_id'] for d in group['deals']], [d['deal_id'] for d in s['deals']])
        self.assertEqual([d['credited_volume_wan'] for d in group['deals']], [3000, 3000])
        self.assertEqual(group['quotes'], s['quotes'])
        f = group['inquiries'][0]['fields']
        self.assertEqual((f['counter_volume_wan'], f['filled_volume_wan'], f['remaining_volume_wan']), (5000, 3000, 0))
        self.assertEqual(group['inquiries'][1]['fields']['filled_volume_wan'], 3000)
        self.assertEqual(group['inquiries'][1]['fields']['remaining_volume_wan'], 0)

    def test_partial_proposal_reply_binds_proposed_price_and_quantity_together(self):
        our='26津城MTN001 2.36 bid 5000'
        peer=msg('26津城MTN001 2.36 ofr 5000',1,True)
        for start in (our,peer):
            for proposal,rate in [('我只要1000，按2.46',2.46),('我只要1000',2.36)]:
                with self.subTest(who=type(start).__name__,rate=rate):
                    before=run(start,proposal)['state']
                    self.assertFalse(before['deals'])
                    s=run(start,proposal,msg('好的',3,True))['state']
                    self.assertEqual(volumes(s),[1000])
                    self.assertEqual(s['deals'][0]['fields']['yield_pct'],rate)
                    self.assertEqual((s['inquiries'][0]['fields']['volume_wan'], s['inquiries'][0]['fields']['remaining_volume_wan']), (1000, 0))
                    self.assertEqual(s['deals'][0]['inquiry_id'], s['inquiries'][0]['inquiry_id'])
                    self.assertTrue(s['inquiries'][0]['deal_locked'])
                    self.assertFalse(run(start,proposal,'好的')['state']['deals'])
                    self.assertFalse(run(start,proposal,msg('就这1000万，2.38成交',3,True))['state']['deals'])
        self.assertFalse(run(our,'我只要1000，按2.46','价格改成2.48',msg('好的',4,True,2))['state']['deals'])
        self.assertFalse(run(our,'我只要1000，按2.46',msg('领导说还要等下',3,True),msg('好的',4,True))['state']['deals'])

    def test_old_choice_must_be_resolved_before_bare_amendment(self):
        start=[msg(ABC,1,True),B,'成交量改为1200万']
        before=run(*start)
        self.assertTrue(before['issues'])
        changed=run(*start,'改1500')
        self.assertEqual(values(changed['state']),values(before['state']))
        self.assertTrue(changed['issues'])
        revised=run(*start,'改1500',msg('就改上面这张成交到1200万',5,False,1),'清算改成明天+0')
        self.assertEqual(volumes(revised['state']),[1200])
        self.assertEqual(revised['state']['deals'][0]['fields']['settlement_raw'],'明天+0')
        self.assertEqual(revised['state']['inquiries'][0]['fields']['volume_wan'],3000)

    def test_ordinal_binds_to_message_order_and_excluded_ordinal_is_unchanged(self):
        base=msg(CMB+'\n'+ABC,1,True)
        r=run(base,'第一笔改2200万，第二笔不改')
        self.assertEqual(volumes(r['state']),[2200,2000])
        self.assertEqual(r['state']['deals'][1]['version'],1)
        self.assertEqual(volumes(run(base,'第二笔改1800万')['state']),[1000,1800])
        for wrong in ('第四笔改1100万','第0笔改1500','除了第三笔，其余都改成1500万'):
            with self.subTest(wrong=wrong):
                a=run(base,wrong)
                self.assertEqual(volumes(a['state']),[1000,2000])
                self.assertTrue(a['issues'])

    def test_structural_volume_hints_are_indicative_and_do_not_change_our_quantity(self):
        for t in ('只剩1200万给您了','他那边还可以给1200万','还可以给您1200万哈'):
            z=run(A,msg('好',2,True),msg(t,3,True))
            f=z['state']['inquiries'][0]['fields']
            self.assertEqual((f['counter_yield_pct'],f['volume_wan']),(2.18,2000))
            self.assertFalse(z['state']['deals'])
            self.assertFalse(z['state']['inquiries'][0].get('firm_counter_yield_pct'))
        z=run(A,msg('好',2,True),msg('我还可以给您1200万吗',3,True))
        self.assertFalse(z['state']['inquiries'][0]['fields'].get('counter_yield_pct'))

    def test_forward_quoted_spread_is_a_nontrading_market_snapshot(self):
        from huaxia.bond_parser.business_view import build_bond_business_rows
        from huaxia.bond_parser.quebee import build_quebee_mq_messages
        source=msg('2Y 250201.IB 25国开01 2.19/2.17 2000/3000 AAA 昨日中债2.18 09:30:00',2)
        before=run(B)['state']
        z=run(B,source)
        self.assertEqual(values(z['state']),values(before))
        self.assertFalse(z['changes'])
        self.assertFalse(z['message_analysis']['target_quote_ids'])
        self.assertEqual(z['message_analysis']['quote_count_in_message'],0)
        self.assertEqual(z['message_analysis']['reference_quote_count'],1)
        rows=build_bond_business_rows(z,message=source)
        self.assertEqual(len(rows),1)
        self.assertTrue(rows[0]['reference_only'])
        self.assertEqual([rows[0][k]for k in ('bid_price','ofr_price','ofr_volume_wan')],[2.19,2.17,3000])
        self.assertFalse(rows[0]['our_price'])
        self.assertFalse(rows[0]['counter_price'])
        self.assertFalse(build_quebee_mq_messages(z,message=source,session_id='unit-pv'))
        nxt=run(B,source,'量改为1000万')
        self.assertEqual(values(nxt['state']),values(before))
        self.assertTrue(nxt['issues'])
        self.assertEqual(z['state']['conversation_focus']['stage'],'reference')
        self.assertFalse(run(source,msg('成交',3,True))['state']['deals'])

    def test_foreign_transfer_context_is_not_a_license_to_override_our_size(self):
        base=[msg(ABC,1,True),msg('暂时不聊这个',2,False)]
        for g in ('要4000万吗','昨天那笔改量3000万','如果可以改3000万','改量等下说'):
            with self.subTest(g=g):
                self.assertEqual(volumes(run(*base,g)['state']),[2000])

    def test_deal_followup_aggregate_requires_review_and_keeps_execution(self):
        z=run(msg(ABC,1,True),msg('1k+1k',2,True))
        self.assertEqual(z['message_analysis']['primary_intent_cn'],'成交')
        self.assertFalse(z['deal_results'])
        self.assertEqual(volumes(z['state']),[2000])
        self.assertEqual(z['state']['deals'][0]['version'],1)

    def test_typed_pending_limit_must_never_execute_original_larger_amount(self):
        seq=[A,'我只要1000万']
        for t in ('成交','行','好的','确认成交','1k done'):
            with self.subTest(t=t):
                r=run(*seq,msg(t,3,True))
                self.assertEqual(volumes(r['state']),[1000])
                self.assertEqual((r['state']['inquiries'][0]['fields']['volume_wan'], r['state']['inquiries'][0]['fields']['remaining_volume_wan']), (1000, 0))
                self.assertEqual(r['state']['deals'][0]['inquiry_id'], r['state']['inquiries'][0]['inquiry_id'])
                self.assertTrue(r['state']['inquiries'][0]['deal_locked'])
        for t in ('2k done','还有1000万吗','价格OK','2k成交'):
            with self.subTest(t=t):
                self.assertFalse(run(*seq,msg(t,3,True))['state']['deals'])
        self.assertFalse(run(*seq,'确认成交')['state']['deals'])
        self.assertFalse(run(*seq,msg('价格OK',3,True),msg('好的',4,True))['state']['deals'])
        self.assertFalse(run(*seq,'暂时不要了',msg('成交',4,True,2))['state']['deals'])

    def test_never_accept_more_than_filled_parent_order(self):
        seq=[A,msg('先成1000万',2,True)]
        before=run(*seq)['state']
        # 保留方法名供工作流调用。这里核验明确的绝对改量、相对加量和原量替换。
        self.assertEqual(volumes(before), [1000])
        original = before['deals'][0]
        fields = original['fields']
        self.assertEqual((before['inquiries'][0]['fields']['volume_wan'], before['inquiries'][0]['fields']['remaining_volume_wan']), (1000, 0))
        self.assertEqual(before['deals'][0]['inquiry_id'], before['inquiries'][0]['inquiry_id'])
        self.assertTrue(before['inquiries'][0]['deal_locked'])
        for phrase, expected in (
            ('数量改成2400万', 2400),
            ('成交改2500', 2500),
            ('这笔量加1500万', 2500),
            ('1000改成2400万', 2400),
        ):
            with self.subTest(phrase=phrase):
                changed = run(*seq, phrase)
                self.assertFalse(changed['issues'])
                revised = changed['state']
                self.assertEqual(volumes(revised), [expected])
                deal = revised['deals'][0]
                self.assertEqual(deal['deal_id'], original['deal_id'])
                self.assertEqual(deal['inquiry_id'], original['inquiry_id'])
                self.assertEqual(deal['version'], original['version'] + 1)
                self.assertEqual(deal['credited_volume_wan'], expected)
                for key in ('bond_code', 'bond_name', 'market', 'our_direction', 'yield_pct'):
                    self.assertEqual(deal['fields'][key], fields[key])
                self.assertEqual(revised['quotes'], before['quotes'])
                q = revised['inquiries'][0]['fields']
                self.assertEqual((q['volume_wan'], q['filled_volume_wan'], q['remaining_volume_wan']), (1000, expected, 0))
                self.assertEqual(deal['proposal_before_confirmation']['volume_wan'], 2000)
                receipt = (f"{fields['bond_code']}.{fields['market']} {fields['bond_name']} "
                           f"{fields['yield_pct']} {expected}万 明天+0 向阳银行 出给 华夏理财")
                chain = [*seq, phrase, msg(receipt, 4, True)]
                booked = run(*chain)['state']
                self.assertEqual(booked['deals'][0]['confirmation_stage'], 'broker_ticket')
                self.assertEqual(booked['deals'][0]['deal_id'], original['deal_id'])
                chain.append(msg(receipt, 5, True))
                repeat = run(*chain)['state']
                self.assertEqual(repeat['deals'], booked['deals'])
                self.assertEqual(volumes(repeat), [expected])
                self.assertEqual(repeat['inquiries'][0]['fields']['filled_volume_wan'], expected)
                restored = run(*chain, msg('撤销成交', 6, False, 3))['state']
                self.assertEqual(restored['deals'][0]['status'], 'withdrawn')
                q = restored['inquiries'][0]['fields']
                self.assertEqual((q['volume_wan'], q['filled_volume_wan'], q['remaining_volume_wan']), (1000, 0, 0))
                self.assertEqual(restored['deals'][0]['deal_id'], original['deal_id'])

    def test_explicit_quantity_confirms_once_even_when_ticket_is_late(self):
        before=run(A,msg('2k done',2,True))['state']
        self.assertEqual(before['inquiries'][0]['fields']['filled_volume_wan'],2000)
        ticket=msg('250201.IB 25国开01 2.18 2000万 星湖银行出给华夏理财',3,True)
        after=run(A,msg('2k done',2,True),ticket)['state']
        self.assertEqual(after['inquiries'][0]['fields']['filled_volume_wan'],2000)
        self.assertEqual(len(after['deals']),1)
        self.assertEqual(before['deals'][0]['deal_id'],after['deals'][0]['deal_id'])

    def test_cross_stage_ticket_and_new_question_are_independent(self):
        prompt=('交易确认\n25农行永续01BC 明天+0 3000万,2.18%,净价100.10\n'
                '卖出方 星湖银行\n买入方 华夏合盈1号\n另问 25招商永续02B ofr 2.29 2000万，能接吗')
        seq=[msg(prompt,1,True)]
        fresh=run(*seq)['state']
        self.assertEqual([len(fresh[k])for k in ('quotes','inquiries','deals')],[1,1,1])
        self.assertEqual(fresh['conversation_focus']['stage'],'inquiry')
        seq.append(msg('量改成1500万',2,True))
        s=run(*seq)['state']
        self.assertEqual(s['inquiries'][0]['fields']['counter_volume_wan'],1500)
        self.assertEqual(s['quotes'][0]['fields']['ofr_volume_wan'],2000)
        self.assertEqual(volumes(s),[3000])
        self.assertEqual(s['deals'][0]['fields']['net_price'],100.1)
        seq.append(msg('这笔清算改为今天+0',3,False,1))
        a=run(*seq)
        self.assertTrue(a['issues'])
        self.assertEqual(values(a['state']),values(s))
        b=run(*seq,msg('农行那笔成交改今天+0',4,False,1))
        self.assertEqual(b['state']['deals'][0]['fields']['settlement_raw'],'今天+0')
        self.assertEqual(b['state']['inquiries'],s['inquiries'])

    def test_assignee_and_speaker_collisions_never_silently_reverse(self):
        m=msg(TICKET.replace('华夏理财','华夏合盈1号'),1,True)
        self.assertEqual(run(m,msg('我方产品改为湖景基金2号',2,True))['state']['deals'][0]['fields']['our_account_raw'],'华夏合盈1号')
        own=run(m,msg('我方产品改为华夏合盈2号',2,True))
        self.assertEqual(own['state']['deals'][0]['fields']['our_account_raw'],'华夏合盈1号')
        self.assertTrue(own['issues'])
        order=run(m,msg('我方产品改为华夏合盈2号',2,False))
        self.assertEqual(order['state']['deals'][0]['fields']['our_account_raw'],'华夏合盈2号')

    def test_negotiated_partial_done_is_one_credit_then_reopens_sale_by_name(self):
        seq=[msg('25农行永续01BC OFR 2.240% 5000万',1,True),'农行这笔我 BID 2.240，5000万',
             msg('农行先给你2000万，2.240 成交',3,True)]
        s=run(*seq)['state']
        self.assertEqual(volumes(s),[2000])
        self.assertEqual(s['inquiries'][0]['fields']['filled_volume_wan'],2000)
        self.assertEqual((s['inquiries'][0]['fields']['volume_wan'], s['inquiries'][0]['fields']['remaining_volume_wan']), (2000, 0))
        self.assertEqual(s['deals'][0]['inquiry_id'], s['inquiries'][0]['inquiry_id'])
        self.assertTrue(s['inquiries'][0]['deal_locked'])
        seq.extend(['改3000',msg('好的',5,True)])
        after=run(*seq)['state']
        self.assertEqual(volumes(after),[3000])
        self.assertEqual(after['deals'][0]['version'],2)
        self.assertEqual(after['deals'][0]['deal_id'],s['deals'][0]['deal_id'])
        seq.append('价格改成2.25')
        self.assertEqual(values(run(*seq)['state']),values(after))
        finish=run(*seq,'农行退245再出2k','量改为1500万')['state']
        self.assertEqual(volumes(finish),[3000])
        i,j=finish['inquiries']
        self.assertEqual((i['fields']['volume_wan'], i['fields']['filled_volume_wan'], i['fields']['remaining_volume_wan']), (2000, 3000, 0))
        self.assertEqual(finish['deals'][0]['proposal_before_confirmation']['volume_wan'], 5000)
        self.assertEqual((j['fields']['yield_pct'],j['fields']['our_direction'],j['fields']['volume_wan']),(2.245,'ofr',1500))
        self.assertNotEqual(i['root_quote_key'],j['root_quote_key'])

    def test_remainder_acceptance_replaces_only_explicit_ledger_line(self):
        base=['25农行永续01BC BID 2.22 3000万',msg('农行按2.22先成1000万',2,True),
              msg('余量里再成800万，还是2.22',3,True,1)]
        state=run(*base)['state']
        self.assertEqual(volumes(state),[1000,800])
        self.assertEqual(len({d['deal_id']for d in state['deals']}),2)
        self.assertEqual(len(state['inquiries']), 2)
        self.assertNotEqual(state['deals'][0]['inquiry_id'], state['deals'][1]['inquiry_id'])
        self.assertEqual([o['fields']['filled_volume_wan'] for o in state['inquiries']], [1000, 800])
        base.append(msg('这笔成交量改1500万',4,False,2))
        s=run(*base)['state']
        self.assertEqual(volumes(s),[1500,800])
        self.assertEqual(s['inquiries'][0]['fields']['remaining_volume_wan'], 0)
        self.assertEqual(s['inquiries'][0]['fields']['filled_volume_wan'], 1500)
        self.assertEqual(s['inquiries'][1], state['inquiries'][1])
        base.append(msg('这笔改2500万',5,False,4))
        # 第二次更正只调被引用的原成交，即使合计已超过原询价也保留另一笔。
        revised = run(*base)['state']
        self.assertEqual(volumes(revised), [2500, 800])
        self.assertEqual(revised['deals'][1], state['deals'][1])
        self.assertEqual(revised['deals'][0]['deal_id'], state['deals'][0]['deal_id'])
        self.assertEqual(revised['deals'][0]['version'], s['deals'][0]['version'] + 1)
        self.assertEqual([d['credited_volume_wan'] for d in revised['deals']], [2500, 800])
        self.assertEqual(revised['quotes'], state['quotes'])
        f = revised['inquiries'][0]['fields']
        self.assertEqual((f['volume_wan'], f['filled_volume_wan'], f['remaining_volume_wan']), (1000, 2500, 0))
        self.assertEqual(revised['inquiries'][0]['status'], 'matched')
        self.assertEqual(revised['inquiries'][1], state['inquiries'][1])
        old = state['deals'][0]['fields']
        receipt = f"{old['bond_name']} {old['yield_pct']} 2500万 明天+0 向阳银行 出给 华夏理财"
        chain = [*base, msg(receipt, 6, True)]
        booked = run(*chain)['state']
        self.assertEqual(booked['deals'][0]['confirmation_stage'], 'broker_ticket')
        self.assertEqual(booked['deals'][0]['deal_id'], state['deals'][0]['deal_id'])
        self.assertEqual(booked['deals'][1], state['deals'][1])
        chain.append(msg(receipt, 7, True))
        again_booked = run(*chain)['state']
        self.assertEqual(again_booked['deals'], booked['deals'])
        self.assertEqual([o['fields']['filled_volume_wan'] for o in again_booked['inquiries']], [2500, 800])
        reversed_receipt = run(*chain, msg('撤销成交', 8, False, 5))['state']
        self.assertEqual(reversed_receipt['deals'][0]['status'], 'withdrawn')
        self.assertEqual(reversed_receipt['deals'][1], state['deals'][1])
        f = reversed_receipt['inquiries'][0]['fields']
        self.assertEqual((f['volume_wan'], f['filled_volume_wan'], f['remaining_volume_wan']), (1000, 0, 0))
        self.assertEqual(reversed_receipt['inquiries'][1], state['inquiries'][1])
        withdraw=msg('撤销这笔成交',6,False,4)
        after=run(*base,withdraw,withdraw)['state']
        self.assertEqual(after['deals'][0]['status'],'withdrawn')
        self.assertEqual(after['inquiries'][0]['fields']['remaining_volume_wan'], 0)
        self.assertEqual(after['inquiries'][0]['fields']['filled_volume_wan'], 0)
        self.assertEqual(after['inquiries'][1], state['inquiries'][1])
        again=[*base[:2],msg('剩下的再成1000万，还是2.22',3,True,1)]
        self.assertEqual(volumes(run(*again)['state']),[1000,1000])

    def test_nonimplicit_assent_and_proposal_does_not_rewrite_order(self):
        base=['25农行永续01BC BID 2.18 2000万','撤销成交','成交撤销',msg('只要领导同意，先成交1000万',4,True),
             '好','我只要1000万',msg('价格OK',7,True)]
        s=run(*base)['state']
        self.assertFalse(s['deals'])
        self.assertEqual(s['inquiries'][0]['fields']['volume_wan'],2000)
        s=run(*base,msg('就这1000万，2.18成交',8,True,6))['state']
        self.assertEqual(volumes(s),[1000])
        self.assertEqual((s['inquiries'][0]['fields']['volume_wan'], s['inquiries'][0]['fields']['remaining_volume_wan']), (1000, 0))
        self.assertEqual(s['deals'][0]['inquiry_id'], s['inquiries'][0]['inquiry_id'])
        self.assertTrue(s['inquiries'][0]['deal_locked'])
        for last in ('只要审批通过，先成交1000万','先成1000万吗','不是成交1000万','先成3000万',
                     '先成1000万，按2.32','农行我拿1000万，2.18成交','先成0万'):
            with self.subTest(last=last):
                self.assertFalse(run(base[0],msg(last,2,True))['state']['deals'])
        self.assertFalse(run(base[0],'先成1000万')['state']['deals'])

    def test_short_bank_name_cannot_override_explicit_reply(self):
        seq=['25农行永续01BC BID 2.24 3000万','25招商永续02B OFR 2.36 2000万']
        q=run(*seq,msg('招行价改2.35',3,False,1))
        self.assertEqual(values(q['state']),values(run(*seq)['state']))
        self.assertTrue(q['issues'])
        q=run(*seq,msg('价改2.25，量不变',3,False,1),msg('OFR 25招商永续02B 2.40 1500万，另报',4,True))
        self.assertEqual(len(q['state']['inquiries']),3)
        self.assertEqual([i['fields']['our_direction'] for i in q['state']['inquiries']],['bid','ofr','bid'])

    def test_mixed_ordinal_supplement_and_agreement_reused(self):
        ticket='25农行永续01BC 3000万 2.24% 明天+0 星湖银行卖给华夏合盈'
        seq=[msg('1) '+ticket+'1号\n2) '+ticket+'2号',1,True),
             msg('第二笔补约定号211，改华夏合盈3号',2,False,1)]
        s=run(*seq)['state']
        d1,d2=s['deals']
        self.assertEqual(d1['version'],1)
        self.assertEqual(d2['version'],2)
        self.assertEqual((d2['fields']['our_account_raw'],d2['fields']['agreement_no']),('华夏合盈3号','211'))
        seq.append(msg(ticket+'3号 约定号211',3,True))
        receipt=run(*seq)
        self.assertEqual(volumes(receipt['state']),[3000,3000])
        self.assertEqual(receipt['state']['deals'][1]['version'],2)
        self.assertFalse(receipt['deal_results'])
        seq.append(msg(ticket.replace('3000','2000')+'3号 约定号211',4,True))
        third=run(*seq)
        self.assertIn('DEAL_AGREEMENT_REUSED',[v['code']for v in third['issues']])
        s=third['state']
        self.assertEqual(volumes(s),[3000,3000,2000])
        check=run(*seq,'把原211那笔改成2500万')
        self.assertEqual(values(check['state']),values(s))
        self.assertTrue(check['issues'])

    def test_account_alias_and_settlement_label(self):
        x=msg(TICKET.replace('华夏理财','华夏合盈1号'),1,True)
        y=run(x,'这笔本方改为华夏合盈2号')
        self.assertEqual(y['state']['deals'][0]['fields']['our_account_raw'],'华夏合盈2号')
        d=msg('这张单清算改为明天+0',3,False,1,message_time='2026-12-17T10:00:00+08:00')
        z=run(x,msg(B,2,message_time='2026-12-17T09:30:00+08:00'),d)
        self.assertEqual(z['state']['deals'][0]['fields']['delivery_date'],'2026-12-18')
        self.assertEqual(z['state']['conversation_focus']['stage'],'inquiry')

    def test_identified_deal_followup_does_not_amend_or_authorize(self):
        for phrase in ('2000万','1000万','明天+0','今天+0 2k','2k 明天+0'):
            with self.subTest(phrase=phrase):
                before=[msg(ABC,1,True)]
                z=run(*before,msg(phrase,2,True))
                self.assertEqual(z['message_analysis']['primary_intent_cn'],'成交')
                self.assertTrue(z['message_analysis']['observation_only'])
                self.assertFalse(z['deal_results'])
                self.assertEqual(values(z['state']),values(run(*before)['state']))
                self.assertEqual(volumes(run(*before,msg(phrase,2,True),'好的')['state']),[2000])

    def test_withdrawn_receipt_is_historical_intent_only(self):
        for body, count in ((ABC,1),(ABC+'\n'+CMB,2)):
            result=run(A,msg('[withdraw msg]'+body,2,True))
            meta=result['message_analysis']
            self.assertEqual(meta['primary_intent_cn'],'成交')
            self.assertEqual(meta['withdrawn_receipt_count'],count)
            self.assertTrue(meta['observation_only'])
            self.assertEqual(meta['ignored_reason'],'WITHDRAWN_COPY')
            self.assertFalse(result.get('business_rows'))
            self.assertFalse(result['deal_results'])
            self.assertEqual(values(result['state']),values(run(A)['state']))
            self.assertFalse(run(A,msg('[withdraw msg]'+body,2,True),'好的')['state']['deals'])
        for body in ('收到','成交','25国开01 2.15','[/pic/test.png]'+ABC,''):
            result=run(msg('[withdraw msg]'+body,1,True))
            self.assertNotIn('withdrawn_receipt_count',result['message_analysis'])
            self.assertNotEqual(result['message_analysis']['primary_intent_cn'],'成交')

    def test_terminal_multi_instrument_offer_not_dropped_as_advert(self):
        a='3Y 250201.IB 25国开01 2.20/2.18 1000/2000 AAA 昨日中债2.20 09:30:00'
        b='3Y 250202.IB 25国开02 2.24/2.22 1000/2000 AAA 昨日中债2.23 09:30:00'
        for glue in ('   ','\n'):
            result=run(msg(a+glue+b,1,True))
            self.assertEqual(len(result['quote_results']),2)
            self.assertEqual(result['state']['conversation_focus']['stage'],'quote')
            self.assertFalse(result['state']['inquiries'])
            self.assertFalse(result['state']['deals'])
            self.assertEqual([q['fields']['ofr_yield_pct']for q in result['quote_results']],[2.18,2.22])
        self.assertEqual(run(msg(a,1,True))['message_analysis'].get('ignored_reason'),'MARKET_SCREEN')
        self.assertFalse(run(msg(a+'\n'+a,1,True))['quote_results'])
        self.assertFalse(run(msg('资金与存单日评\n【公开市场操作】央行逆回购到期\n【活跃券成交】\n'+a+'\n'+b,1,True))['quote_results'])

    def test_retreat_seller_reopens_from_exact_receipt_even_across_private_sections(self):
        prior=msg(ABC,1,True,sender_name='对手乙')
        current=msg('退245再出2000',2,sender_name='本方甲',preceding_private_messages=[prior])
        for seq in ([current],[prior,msg('退245再出2000',2)],[prior,msg('退245再出2000',2,ref=1)]):
            with self.subTest(turns=len(seq),explicit=bool(seq[-1].get('reply_to_message_id'))):
                r=run(*seq)
                f=r['state']['inquiries'][0]['fields']
                self.assertEqual((f['bond_code'],f['our_direction'],f['yield_pct'],f['volume_wan']),
                                 ('242580045','ofr',2.245,2000))
        mismatch=dict(prior,sender_name='其他人')
        self.assertFalse(run(dict(current,preceding_private_messages=[mismatch]))['state']['inquiries'])
        self.assertFalse(run(prior,msg(CMB,2,True),'退245再出2k')['state']['inquiries'])

    def test_conversational_partial_quantity_has_only_indicative_yield(self):
        for text in ('暂时只有1200万可出','还剩1200万了','可以先给1200万哈'):
            with self.subTest(text=text):
                r=run(A,msg('好的',2,True),msg(text,3,True))
                f=r['state']['inquiries'][0]['fields']
                self.assertEqual(f['counter_volume_wan'],1200)
                self.assertEqual(f['counter_yield_pct'],2.18)
                self.assertFalse(r['state']['deals'])
                self.assertFalse(r['state']['inquiries'][0].get('firm_counter_yield_pct'))
        for text in ('如果只剩1200万呢','不做1200万','只剩1200万吗','这边还没批1200万'):
            with self.subTest(text=text):
                r=run(A,msg('好的',2,True),msg(text,3,True))
                self.assertFalse(r['state']['deals'])
                self.assertFalse(r['state']['inquiries'][0]['fields'].get('counter_yield_pct'))

    def test_replace_verified_old_quantity_before_short_name_matching(self):
        for phrase in ('量由2000改3000','把数量2000万改成3000万','把2k改3k','把2,000改3,000','将2000修改为3000'):
            with self.subTest(phrase=phrase):
                r=run(A,phrase)
                f=r['state']['inquiries'][0]['fields']
                self.assertEqual((f['volume_wan'],f['yield_pct'],f['our_direction']),(3000,2.18,'bid'))
        self.assertEqual(values(run(A,'把1500改3000')['state']),values(run(A)['state']))

    def test_cross_scope_confirmation_rejected_before_snapshot_or_turn_effects(self):
        base=run(A,B)['state']
        cases=[dict(reply_reference={'message_id':'m1','source_account_id':'X'}),
               dict(reply_to_message_id='m1',reply_reference={'message_id':'m2'}),
               dict(reply_context={'message_id':'m1','conversation_id':'foreign'}),
               dict(reply_to_message_id='m1',reply_snapshot=msg(TICKET,4,True)),
               dict(reply_to_message_id='m1',target_quote_id=base['inquiries'][1]['inquiry_id'])]
        for i,kw in enumerate(cases):
            with self.subTest(i=i):
                result=run(A,B,msg('成交',3,True,**kw))
                self.assertEqual(values(base),values(result['state']))
                self.assertEqual(result['processing_status'],'needs_clarification')
                self.assertFalse(result['deal_results'])
                self.assertEqual(result['state'].get('conversation_focus'),base.get('conversation_focus'))
        ok=run(A,B,msg('成交',3,True,reply_context={'message_id':'m1'}))
        self.assertEqual(ok['state']['deals'][0]['inquiry_id'],base['inquiries'][0]['inquiry_id'])

    def test_turn_link_retains_amendment_target_without_sources_or_old_links(self):
        first=run(A,'量改1500万','量改1700万',B)['state']
        first['message_quote_links'].pop('m2',None)
        first['sources'].pop('m2',None)
        first['inquiries'][0]['source_message_ids']=['m1','m3']
        amended=process_spot_message(msg('量改1400万',5,False,2),first)
        self.assertEqual([v['fields']['volume_wan']for v in amended['state']['inquiries']],[1400,3000])
        self.assertFalse(process_spot_message(msg('成交',5,True,2),first)['deal_results'])

    def test_stage_deal_clear_does_not_rewrite_order(self):
        pair=[A,msg('2k done',2,True)]
        base=run(*pair)['state']
        after=run(*pair,'清算改为明天+0')['state']
        self.assertEqual(after['deals'][0]['fields']['settlement_raw'],'明天+0')
        self.assertEqual(base['inquiries'][0],after['inquiries'][0])

    def test_quote_tail_reconciles_speaker_and_addressee(self):
        board='2.1Y 250201.IB 25国开01 2.1800/2.1900 3000/2000 主AAA/债AAA 昨日中债2.15 17:30:00'
        for side,peer in [('bid','ofr'),('ofr','bid')]:
            for pronoun,incoming,own in [('我',True,False),('我这边',True,False),('你',True,True),
                                          ('我',False,True),('你们',False,False),('您',False,False)]:
                with self.subTest(side=side,who=pronoun,sender=incoming):
                    rr=run(msg(board+'\n'+pronoun+side+'2.28',1,incoming))
                    self.assertEqual(len(rr['state']['inquiries']),1)
                    row=rr['state']['inquiries'][0]
                    self.assertEqual(row['fields']['our_direction'],side if own else peer)
                    self.assertEqual(row['fields']['yield_pct' if own else 'counter_yield_pct'],2.28)
                    if not own:
                        self.assertIsNone(row['fields'].get('yield_pct'))
                    self.assertFalse(rr['deal_results'])
        self.assertFalse(run(msg(board,1,True))['state']['quotes'])

    def test_change_snapshot_is_bound_to_original_deal_and_segment(self):
        start=msg(ABC+'\n'+CMB,1,True)
        result=run(start,'农行改3000，招行不改')
        delta=result['message_analysis']['context_delta']
        self.assertEqual(delta['objects'][0]['values']['volume_wan'],[2000,3000])
        self.assertEqual(delta['focus']['stage'],'deal')
        self.assertEqual(delta['objects'][0]['id'],result['state']['deals'][0]['deal_id'])
        self.assertEqual(len(delta['segments']),2)
        self.assertEqual(delta['segments'][1]['action'],'keep')
        self.assertEqual(delta['segments'][1]['target_ids'],[result['state']['deals'][1]['deal_id']])

    def test_delta_visible_in_shared_inspector(self):
        from pathlib import Path
        from huaxia.tester_ui_assets import render_batch_page
        root=Path(__file__).resolve().parents[1]
        ui=(root/'huaxia/tester_ui.html').read_bytes()
        for content in (ui,render_batch_page((root/'huaxia/tester_batch_ui.html').read_bytes(),ui),
                        (root/'frontend/js/app.js').read_bytes()):
            self.assertIn(b'context_delta',content)
            self.assertIn(b'renderConversationChange',content)

    def test_dates_never_become_amount_addends(self):
        from huaxia.spot_bond_parser import resolve_delivery_date
        for text in ('7月8+0','7月8号+0','708+0','0708+0','7月8日+0'):
            with self.subTest(text=text):
                self.assertEqual((resolve_delivery_date(text,'2026-07-07T09:00:00+08:00')or{}).get('delivery_date'),'2026-07-08')
                result=run(msg(text,1,True))
                self.assertFalse(result['issues'])
                self.assertFalse(result['state']['inquiries'])
                res=run(msg('明天+0 250201.IB 25国开01 2000万,2.18% 星湖银行出给华夏理财',1,True),text)
                self.assertNotIn('DEAL_VOLUME_CONFLICT',[q['code']for q in res['issues']])

    def test_market_edit_is_not_new_inquiry(self):
        one=msg('250201.IB 25国开01 2.18 2000',1,True)
        for term,price,size in [('改3000',2.18,3000),('价格改为2.24',2.24,2000)]:
            with self.subTest(term=term):
                z=run(one,msg(term,2,True))
                self.assertFalse(z['state']['inquiries'])
                self.assertEqual(len(z['state']['quotes']),1)
                self.assertEqual(len(z['quote_results']),1)
                f=z['quote_results'][0]
                self.assertEqual((f['fields']['ofr_yield_pct'],f['fields']['ofr_volume_wan']),(price,size))
                self.assertEqual(f['version'],2)
                self.assertEqual(z['state']['conversation_focus']['stage'],'quote')
                self.assertEqual(z['state']['turn_links']['m1'][0][2],1)
        self.assertEqual(run(one,'改3000')['state']['quotes'][0]['fields']['ofr_volume_wan'],2000)
        self.assertFalse(run(one,msg('改3000',2,True),msg('成交',3,False,1))['state']['deals'])

    def test_amend_group_private_and_partial_rollback(self):
        m=msg(ABC+'\n'+CMB,1,True)
        z=run(m,'农行改2500万，招行改3000万')
        self.assertEqual(volumes(z['state']),[2500,3000])
        self.assertEqual(len(z['message_analysis']['context_delta']['segments']),2)
        self.assertEqual([c['target_ids'][0] for c in z['message_analysis']['context_delta']['segments']],
                         [d['deal_id']for d in z['state']['deals']])
        for bad in ('农行改2500万，招行改0万','农行改2500万，浦发改3000万','农行改2500万，农行改3000万'):
            self.assertEqual(volumes(run(m,bad)['state']),[2000,1000])

    def test_mixed_quote_and_receipt_have_separate_roots(self):
        z=run(msg(ABC+'\n'+'另问 ofr 250201.IB 25国开01 2.18 2000万',1,True))
        self.assertEqual(volumes(z['state']),[2000])
        self.assertTrue(z['quote_results'])
        self.assertNotEqual(z['state']['deals'][0]['root_quote_key'], z['quote_results'][0]['root_quote_key'])
        self.assertIn(z['state']['conversation_focus']['stage'],('quote','inquiry'))
        self.assertGreaterEqual(len(z['message_analysis']['context_delta']['segments']),2)

    def test_prior_deal_cannot_overwrite_current_turn(self):
        m=msg(ABC,1,True)
        z=run(m,'农行退245再出2k')
        self.assertEqual(len(z['state']['inquiries']),1)
        i=z['state']['inquiries'][0]
        self.assertEqual((i['fields']['yield_pct'],i['fields']['our_direction'],i['fields']['volume_wan']),(2.245,'ofr',2000))
        self.assertNotEqual(i['root_quote_key'],z['state']['deals'][0]['root_quote_key'])
        self.assertEqual(volumes(run(m,'农行退245再出2k','改1500')['state']),[2000])

    def test_colliding_scope_and_bare_amount_are_never_guessed(self):
        base=run(A,B)['state']
        for text in ('我收1200万','改成1230','只有一笔改3000','量不变，改成1500万'):
            with self.subTest(text=text):
                self.assertEqual(values(run(A,B,text)['state']),values(base))
        r=run(A,'量不变，改成2.24')
        self.assertEqual(r['state']['inquiries'][0]['fields']['yield_pct'],2.24)
        self.assertEqual(r['state']['inquiries'][0]['fields']['volume_wan'],2000)

    def test_multiple_adjacent_trades_keep_the_group(self):
        first=msg(ABC,1,True)
        second=msg(CMB,2,True)
        before=run(first,second)['state']
        for text in ('成交撤销','量改为1500万'):
            with self.subTest(text=text):
                self.assertEqual(values(run(first,second,text)['state']),values(before))
        after=run(first,second,'成交量都改为2200万')
        self.assertEqual(volumes(after['state']),[2200,2200])

    def test_protocol_bare_amount_never_edits_original_quote_price(self):
        for phrase in ('3000改1500','原来3000万改成1500万','量从3000万改为1500万','量改成1500万，价格不变'):
            with self.subTest(phrase=phrase):
                r=run(B,phrase)
                f=r['state']['inquiries'][0]['fields']
                self.assertEqual((f['volume_wan'],f['yield_pct'],f['our_direction']),(1500,2.23,'ofr'))

    def test_scoped_single_short_offer_reply_after_ack_is_not_firm(self):
        res=run('250201.IB 25国开01 BID 2.18 2000万',msg('好',2,True),msg('先1000万吧',3,True))
        i=res['state']['inquiries'][0]
        self.assertEqual(i['fields']['counter_volume_wan'],1000)
        self.assertEqual(i['fields']['counter_yield_pct'],2.18)
        self.assertFalse(i.get('firm_counter_yield_pct'))
        self.assertEqual(i['fields']['volume_wan'],2000)
        self.assertFalse(res['state']['deals'])

    def test_reference_state_never_exposes_host_ledger(self):
        from huaxia.workflow_wire import workflow_state_input
        x={'_repo_mq_ledger':{'x':1},'_reference_state':{'version':21,'_repo_mq_ledger':{'old':1}}}
        encoded=loads_workflow_object(workflow_state_input(x),'state')
        self.assertNotIn('_repo_mq_ledger',encoded)
        self.assertEqual(encoded['_reference_state'],{'version':21})
        self.assertIn('_repo_mq_ledger',x['_reference_state'])

    def test_untouched_legacy_entity_projection_stays_identical(self):
        from huaxia.conversation_state import conversation_commit
        original={'deals':[{'deal_id':'d-old','status':'confirmed','fields':{'rate_pct':1.91},'version':3}]}
        state=copy.deepcopy(original)
        conversation_commit(state,msg('嗯',3),{'message_analysis':{},'changes':[]},'money')
        self.assertEqual(state['deals'],original['deals'])

    def test_quotation_replies_should_not_turn_a_display_price_into_accepted_trade(self):
        for phrase in ('共1000万','总共1000万','可以给1000万','这笔一共1000万'):
            with self.subTest(phrase=phrase):
                res=run('250201.IB 25国开01 BID 2.18',msg(phrase,2,True))
                s=res['state']
                self.assertFalse(s['deals'])
                order=s['inquiries'][0]
                self.assertEqual(order['fields'].get('counter_yield_pct'),2.18)
                self.assertEqual(order['fields'].get('counter_volume_wan'),1000)
                self.assertFalse(order.get('firm_counter_yield_pct'))

    def test_earlier_quote_blocks_false_acceptance(self):
        for phrase in ('1000万可以吗','暂时不出1000万','只有领导同意才出1000万'):
            with self.subTest(phrase=phrase):
                r=run('250201.IB 25国开01 bid 2.18',msg(phrase,2,True))
                self.assertFalse(r['state']['deals'])
                self.assertFalse(r['state']['inquiries'][0].get('firm_counter_yield_pct'))

    def test_default_side_not_authority_for_ticket(self):
        result = run('260201.IB 2.12 1000万',msg('260201.IB 2.12 1000万 待补出给待补',2,True))
        self.assertEqual(result['state']['inquiries'][0]['fields'].get('filled_volume_wan') or 0,0)
        self.assertTrue(all(not d['fields'].get('our_direction')for d in result['deal_results']))
        self.assertIn('DEAL_DIRECTION_UNRESOLVED',[v['code']for v in result['issues']])

    def test_withdraw_yesterday_never_revives_inquiry(self):
        first=msg(A,1,message_time='2026-12-16T17:55:00+08:00')
        ticket=msg('250201.IB 25国开01 2.18 2000万 星湖银行出给华夏理财',2,True,message_time='2026-12-16T17:59:00+08:00')
        revoke=msg('成交撤销',3,False,2,message_time='2026-12-17T09:00:12+08:00')
        result=run(first,ticket,revoke,msg('成交',4,True,message_time='2026-12-17T09:00:23+08:00'))
        self.assertEqual(len(result['state']['deals']),1)
        self.assertEqual(result['state']['inquiries'][0]['status'],'expired')

    def test_opposite_explicit_market_side_has_independent_quote(self):
        one=msg('260201.IB ofr 2.12 1000万',1,True)
        two=msg('260201.IB bid 2.14 2000万',2,True)
        result=run(one,two,msg('成交',3,False,2))
        s=result['state']
        self.assertEqual(len(s['quotes']),2)
        self.assertEqual(len(s['deals']),1)
        f=s['deals'][0]['fields']
        self.assertEqual((f['our_direction'],f['yield_pct'],f['volume_wan']),('ofr',2.14,2000))
        self.assertEqual(s['deals'][0]['quote_id'], s['quotes'][1]['quote_id'])

    def test_oral_partial_amount_and_ticket_credit_once(self):
        first=A.replace('2000','5000')
        acceptance=msg('2000万 done',2,True)
        after=run(first,acceptance,'改3000')['state']
        i=after['inquiries'][0]['fields']
        self.assertEqual((i['volume_wan'], i['filled_volume_wan'], i['remaining_volume_wan']), (2000, 3000, 0))
        self.assertEqual(after['deals'][0]['proposal_before_confirmation']['volume_wan'], 5000)
        ticket=msg('250201.IB 25国开01 2.18 3000万 星湖银行出给华夏理财',4,True)
        final=run(first,acceptance,'改3000',ticket)['state']
        self.assertEqual(volumes(final),[3000])
        self.assertEqual(final['inquiries'][0]['fields']['filled_volume_wan'],3000)
        self.assertEqual(final['deals'][0]['deal_id'],after['deals'][0]['deal_id'])

    def test_money_collateral_is_not_a_change_of_market_focus(self):
        from huaxia.conversation_state import conversation_commit
        state = {'quotes':[{'quote_id':'q7','version':2,'source_message_id':'m1','fields':{'tenor':'7D'}}],
                 'inquiries':[], 'deals':[], 'business_date':'2026-12-16'}
        first = {'message_analysis':{},'changes':[{'event_type':'quote','quote_id':'q7'}]}
        conversation_commit(state,msg('出7D 1.8',1,True),first,'money')
        self.assertEqual(state['conversation_focus']['ids'],['q7'])
        state['collateral_records']=[{'record_id':'c2','list_revision':1,'source_message_id':'m2','bond_items':[]}]
        result={'message_analysis':{},'changes':[]}
        conversation_commit(state,msg('这张验券通过',2,True),result,'money')
        self.assertEqual(state['conversation_focus']['ids'],['q7'])
        self.assertEqual(state['conversation_focus']['stage'],'quote')
        self.assertIn('c2',str(result['message_analysis']['context_delta']))

    def test_root_and_turn_index_on_full_workflow(self):
        history, state = [], '{}'
        for n, m in enumerate([msg('ofr 250201.IB 25国开01 2.18 2000万',1, True),
                               msg('我收1000万',2,False,1), msg('成交',3,True)], 1):
            packed = prepare_spot_context(json.dumps(m),state,json.dumps(history))
            state=packed['state_json']
            s=loads_workflow_object(state,'state')
            r=loads_workflow_object(packed['result_json'],'result')
            self.assertIn('conversation_focus',s)
            self.assertIn(m['message_id'],s['turn_links'])
            self.assertIn('context_delta',r['message_analysis'])
            history.append(m)
        self.assertEqual(s['conversation_focus']['stage'],'deal')
        self.assertTrue(s['deals'])
        self.assertEqual(len({o['root_quote_key'] for kind in ('quotes','inquiries','deals') for o in s[kind]}),1)
        self.assertEqual(s['deals'][0]['source_quote_version'],1)

    def test_direct_inquiry_and_ticket_need_no_fake_quote(self):
        for x,kind in [(A,'inquiries'),(msg(TICKET,1,True),'deals')]:
            s=run(x)['state']
            self.assertEqual(s['quotes'],[])
            self.assertTrue(s[kind][0]['root_quote_key'])
            self.assertEqual(s['conversation_focus']['stage'], 'deal' if kind=='deals' else 'inquiry')

    def test_direct_deal_elliptic_amount_keeps_identity_and_economics(self):
        m=msg(TICKET,1,True)
        before=run(m)['state']['deals'][0]
        result=run(m,'改3000')
        state=result['state']
        self.assertEqual(volumes(state),[3000])
        self.assertEqual(len(state['inquiries']),0)
        for k in ('bond_code','yield_pct','our_direction'):
            self.assertEqual(before['fields'][k],state['deals'][0]['fields'][k])
        self.assertEqual(state['deals'][0]['deal_id'],before['deal_id'])
        self.assertEqual(result['deal_results'][0]['version'],2)

    def test_group_selection_and_explicit_exclusion(self):
        two=msg(ABC+'\n'+CMB,1,True)
        init=run(two)['state']
        self.assertEqual(volumes(init),[2000,1000])
        for phrase in ('农行改3000，招行不改','除招行外都改为3000万','除了招行，其他都改3000万',
                       '招行不改；农行改3000','非招行的都改3000万','农行改3000\n招行保持不变'):
            with self.subTest(phrase=phrase):
                r=run(two,phrase)
                self.assertEqual(volumes(r['state']),[3000,1000])
                self.assertEqual(init['deals'][1],r['state']['deals'][1])
                self.assertEqual(len(r['deal_results']),1)
                self.assertEqual(r['state']['conversation_focus']['group_ids'],[d['deal_id'] for d in init['deals']])
                self.assertEqual(r['state']['conversation_focus']['ids'],[init['deals'][0]['deal_id']])
        next_r=run(two,'农行改3000，招行不改','两笔都明天+0')
        self.assertEqual([d['fields'].get('settlement_raw') for d in next_r['state']['deals']],['明天+0']*2)

    def test_group_ambiguity_keeps_all(self):
        two=msg(ABC+'\n'+CMB,1,True)
        base=run(two)['state']
        for text in ('改3000','除了浦发之外都改3000','两笔合计改到4000万','其中 1 笔改3000'):
            with self.subTest(text=text):
                r=run(two,text)
                self.assertEqual(values(r['state']),values(base))
                self.assertEqual(r['processing_status'],'needs_clarification')
        same=msg(ABC+'\n'+ABC.replace('01BC','02BC').replace('045.IB','056.IB'),1,True)
        r=run(same,'农行改3000')
        self.assertEqual(volumes(r['state']),[2000,2000])
        self.assertEqual(r['processing_status'],'needs_clarification')

    def test_cancel_trade_never_degrades_to_confirm_or_to_cancel_order(self):
        first=msg('ofr 25衡建02 2.18 2000万',1,True)
        base=run(first)['state']
        for text in ('撤销成交','已撤销成交','这笔成交撤了','成交作废','成交撤销','取消成交','不要撤销成交','撤销成交可以吗'):
            with self.subTest(text=text):
                r=run(first,text)
                self.assertEqual(values(base),values(r['state']))
                self.assertFalse(r['deal_results'])
        for text in ('成交撤销','撤销成交'):
            r=run(msg(TICKET,1,True),B,msg(text,3,False,1))
            self.assertEqual(r['state']['deals'][0]['status'],'withdrawn')
            self.assertEqual(len(r['state']['inquiries']),1)
            self.assertNotEqual(r['state']['inquiries'][0]['status'],'cancelled')

    def test_reference_conflicts_never_write(self):
        base=run(A,B)['state']
        qid=base['inquiries'][1]['inquiry_id']
        cases=[msg('25国开02 '+x,3,False,1)for x in ('量改成1250万','价格改成2.24','清算改成明天+0','撤单')]
        cases.extend(msg('量改为1800万',3,False,1,**kw)for kw in (
            dict(target_quote_id=qid),dict(reply_reference={'message_id':'m2'}),
            dict(reply_snapshot={'message_id':'m1','raw_text':B}),
            dict(reply_reference={'message_id':'m1','source_account_id':'someone-else'})))
        for i,m in enumerate(cases):
            with self.subTest(i=i):
                r=run(A,B,m)
                self.assertEqual(values(base),values(r['state']))
                self.assertFalse(r['amendment_results'])
                self.assertEqual(r['processing_status'],'needs_clarification')
        valid=run(A,B,msg('量改为1800万',3,False,1))
        self.assertEqual([v['fields']['volume_wan'] for v in valid['state']['inquiries']],[1800,3000])

    def test_stage_scoped_changes(self):
        first=msg(TICKET,1,True)
        before=run(first,B)['state']
        for text in ('成交量改为1100万','撤销成交','成交撤销','我bid价格改成2.20'):
            with self.subTest(text=text):
                a=run(first,B,text)
                self.assertEqual(values(a['state']),values(before))
        a=run(first,B,msg('改3000',3,False,1),'量改为2800万')
        self.assertEqual(volumes(a['state']),[2800])
        self.assertEqual(a['state']['inquiries'][0]['fields']['volume_wan'],3000)
        self.assertEqual(run(first,B,'改1500')['state']['inquiries'][0]['fields']['volume_wan'],1500)

    def test_negative_and_relative_amount_on_deal(self):
        first=msg(TICKET,1,True)
        for phrase,total in [('量不增加300万',1500),('增加300万',1800),('减少300万',1200),('减到300万',300),
                             ('改为3,500.25万',3500.25),('改0.5万',0.5),('改0万',1500),('改3000，量不变',1500)]:
            with self.subTest(phrase=phrase):
                result=run(first,msg(phrase,2,False,1))
                self.assertEqual(volumes(result['state']),[total])

    def test_cancelled_source_cannot_authorize_deal(self):
        m=msg('260201.IB ofr 2.12 1000万',1,True)
        r=run(m,msg('撤销报价',2,True),'成交')
        self.assertFalse(r['state']['deals'])
        r=run(m,msg('撤销报价',2,True),msg('成交',3,False,1))
        self.assertFalse(r['state']['deals'])

    def test_ticket_comma_after_explicit_unit_keeps_rate_and_price(self):
        s=run(msg('明天+0 250201.IB 25国开01 3000万,2.18%,净价100.10 星湖银行出给华夏理财',1,True))['state']
        self.assertEqual(volumes(s),[3000])
        f=s['deals'][0]['fields']
        self.assertEqual((f['yield_pct'],f['net_price']),(2.18,100.1))

    def test_same_id_different_payload_is_held(self):
        original=msg(A,1);base=run(original)['state']
        r=run(original,msg('量改1500万',1))
        self.assertEqual(r['processing_status'],'needs_clarification')
        self.assertEqual(values(r['state']),values(base))
        self.assertEqual(run(original,copy.deepcopy(original))['message_intents'],['DUPLICATE_IGNORED'])


if __name__=='__main__':
    unittest.main()
