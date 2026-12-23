"""自造资金拆分、逐户回执和分户加总边界。仅调用本地规则。"""
import copy
import json

import pytest

from huaxia.context_engine import apply_events
from huaxia.context_workflow import prepare_context, contextual_result


def msg(n, text, side='sent', **extra):
    m = dict(message_id=f'x{n}', source_account_id='local', conversation_id='private',
             message_direction=side, sender_id='ours' if side == 'sent' else 'peer',
             conversation_type='single', content_type='text', source_text_complete=True,
             message_time=f'2026-12-18T10:{n // 60:02d}:{n % 60:02d}+08:00',
             deal_condition_rule='oral_required', raw_text=text)
    m.update(extra)
    return m


def advance(seed, item):
    r = prepare_context(json.dumps(item), json.dumps(seed))
    return r['fast'], json.loads(r['state_json']), json.loads(r['result_json'])


def record_dialogue(seed, item):
    # 模型轮的 pre 只生成提示。用独立的无操作事件完成过程话语，验证其确实进入会话历史。
    fast, state, _ = advance(seed, item)
    if fast == 'no':
        result = contextual_result(json.dumps({'events':[{'event_type':'noop'}]}),
                                   json.dumps(item), json.dumps(seed))
        state = json.loads(result['state_json'])
    assert item['message_id'] in state['seen_message_ids']
    assert state['sources'][item['message_id']]['raw_text'] == item['raw_text']
    return state


def prior(proposal='我这边拆两笔', answer='好'):
    seed = apply_events(msg(1, '借7D 4亿', 'received'), {}, [
        {'event_type':'open', 'fields':{'funding_direction':'出', 'amount_wan':40000, 'tenor':'7D'}}])
    target = seed['state']['inquiries'][0]['inquiry_id']
    r = apply_events(msg(2, '利率1.68%'), seed['state'], [
        {'event_type':'update', 'target_id':target, 'fields':{'rate_pct':1.68}}])
    st = r['state']
    assert st['inquiries'][0]['fields']['amount_wan'] == 40000
    if proposal:
        for item in (msg(3, proposal), msg(4, '是拆两笔吗？', 'received'), msg(5, answer, 'received')):
            st = record_dialogue(st, item)
    return st


PAY = '1.5亿 7D 发春江1号\n2.5亿 7D 发松涛2号'
PAY2 = '7D 1.5亿 春江1号\n7D 2.5亿 松涛2号'
RECEIPT = '金石5号 借7D 2.5亿 发松涛2号\n明月3号 借7D 1.5亿 发春江1号'


def events(st, style='correct'):
    result = []
    for i,(acct,amt) in enumerate([('春江1号',15000),('松涛2号',25000)]):
        f={'our_account_raw':acct,'tenor':'7D','amount_wan':amt}
        if not i and style=='omit':
            f.pop('amount_wan')
        if not i and style=='inherit':
            f['amount_wan']=40000
        if style=='reverse':
            f['amount_wan']=40000-amt
        src={k:['x6']for k in f}
        if not i and style=='inherit':
            src['amount_wan']=['x1']
        event=dict(event_type='open' if i else 'update', fields=f, field_sources=src)
        if not i:
            event['target_id']=st['inquiries'][0]['inquiry_id']
        result.append(event)
    return result


def partition(st):
    first, second = st['inquiries']
    assert [(q['fields']['our_account_raw'],q['fields']['amount_wan']) for q in (first,second)] == [
        ('春江1号',15000),('松涛2号',25000)]
    assert all(q['fields']['rate_pct']==1.68 and q['fields']['tenor']=='7D' for q in (first,second))
    assert all(q['field_sources']['amount_wan']['message_ids']==['x6'] for q in (first,second))
    assert not st.get('deals')


@pytest.mark.parametrize('style',['correct','omit','inherit','reverse'])
def test_canonical_payment_is_independent_of_the_model_amount(style):
    st = prior()
    item=msg(6,PAY)
    fast, direct, _ = advance(st,item)
    assert fast=='yes'
    partition(direct)
    plan=events(st,style)
    actual=apply_events(item,st,plan)
    assert actual['processing_status']=='ok'
    partition(actual['state'])
    result=contextual_result(json.dumps({'events':plan}),json.dumps(item),json.dumps(st))
    partition(json.loads(result['state_json']))


@pytest.mark.parametrize('style',['omit','inherit','reverse'])
def test_unrecognized_layout_cannot_duplicate_total_or_exchange_amounts(style):
    st=prior()
    result=apply_events(msg(6,PAY2),st,events(st,style))
    assert result['processing_status']=='needs_clarification'
    assert result['state']['inquiries']==st['inquiries']


def test_explicit_split_can_keep_its_existing_valid_non_payment_layout():
    st=prior()
    result=apply_events(msg(6,PAY2),st,events(st))
    assert result['processing_status']=='ok'
    partition(result['state'])


@pytest.mark.parametrize('bad',[PAY.replace('松涛2号','春江1号'),PAY.replace('1.5亿','1.5个'),
        PAY.replace('2.5亿','2.6亿'),PAY.replace('1.5亿 7D',''),PAY.replace('1.5亿',''),
        PAY.replace('2.5亿 7D','2.5亿 14D'),PAY.replace('发松涛','不发松涛')])
def test_bad_payment_rows_cannot_open_a_second_inquiry(bad):
    st=prior()
    result=contextual_result(json.dumps({'events':events(st,'inherit')}),json.dumps(msg(6,bad)),json.dumps(st))
    after=json.loads(result['state_json'])
    assert after['inquiries']==st['inquiries'] and not after.get('deals')


@pytest.mark.parametrize('proposal,answer',[('不拆两笔','好'),('我这边拆三笔','好'),('拆两笔吗？','好'),
                                        ('我这边拆两笔','不用拆了'),('我这边拆两笔','不行')])
def test_refusal_and_count_conflicts_block_the_entire_split(proposal,answer):
    st=prior(proposal,answer)
    r=apply_events(msg(6,PAY),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


@pytest.mark.parametrize('opts',[{'reply_to_message_id':'unknown'},{'target_quote_id':'outside'},
                                 {'source_text_complete':False},{'conversation_type':'group'}])
def test_reference_or_scope_problem_never_splits(opts):
    st=prior()
    r=apply_events(msg(6,PAY,**opts),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


def test_paid_account_may_not_be_replaced_by_first_split_row():
    st=prior()
    st['inquiries'][0]['fields']['our_account_raw']='旧户9号'
    r=apply_events(msg(6,PAY),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


def test_deal_was_already_submitted():
    st=prior()
    st['deals']=[{'status':'confirmed','inquiry_id':st['inquiries'][0]['inquiry_id']}]
    r=apply_events(msg(6,PAY),st,events(st))
    assert r['state']['inquiries']==st['inquiries']


def test_receipt_matches_per_account_not_input_order():
    _,st,_=advance(prior(),msg(6,PAY))
    _,st,_=advance(st,msg(7,'收到','received'))
    fast,after,r=advance(st,msg(8,RECEIPT,'received'))
    assert fast=='yes' and r['processing_status']=='ok'
    partition(after)
    assert [i['fields']['counterparty_account_raw']for i in after['inquiries']]==['明月3号','金石5号']


@pytest.mark.parametrize('bad',[RECEIPT.replace('2.5亿','1.5亿'), RECEIPT.replace('松涛2号','春江1号'),
                               RECEIPT.replace('借7D','借14D'), RECEIPT.replace('借7D','出7D')])
def test_mixed_or_conflicting_receipt_cannot_be_applied_in_part(bad):
    _,st,_=advance(prior(),msg(6,PAY))
    _,after,_=advance(st,msg(7,bad,'received'))
    assert after['inquiries']==st['inquiries']


def test_simple_amount_change_does_not_depend_on_split_history():
    for st in [prior(),prior(None)]:
        _,after,_=advance(st,msg(6,'金额改为2亿'))
        assert len(after['inquiries'])==1 and after['inquiries'][0]['fields']['amount_wan']==20000


def test_original_total_is_not_counted_twice_for_one_model_update_only():
    st=prior()
    r=apply_events(msg(6,PAY2),st,events(st)[:1])
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']
    r=apply_events(msg(6,PAY),st,events(st,'omit')[:1])
    assert r['processing_status']=='ok'
    partition(r['state'])


@pytest.mark.parametrize('break_text',['我去问问','那你帮我谈谈','先等等','先不拆了'])
def test_delegation_and_pause_cannot_turn_a_later_ack_into_split_authority(break_text):
    st=prior(None)
    for n,text,role in ((3,'我这边拆两笔','sent'),(4,break_text,'received'),(5,'好的','received')):
        st=record_dialogue(st,msg(n,text,role))
    r=apply_events(msg(6,PAY),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


def test_proposer_cannot_approve_own_split():
    st=prior(None)
    _,st,_=advance(st,msg(3,'我这边拆两笔'))
    _,st,_=advance(st,msg(4,'好的'))
    r=apply_events(msg(6,PAY),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


@pytest.mark.parametrize('which',['counterparty','sender','missing'])
def test_authorization_uses_original_participants_and_complete_evidence(which):
    st=prior()
    if which=='counterparty':
        st['sources']['x5']['sender_id']='stranger'
    elif which=='missing':
        st['sources']['x5']['source_text_complete']=False
    else:
        st['sources']['x3']['sender_id']='different'
    r=apply_events(msg(6,PAY),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


def test_unique_current_inquiry_reference_is_valid():
    st=prior()
    first=st['inquiries'][0]
    st.setdefault('message_quote_links',{})['x1']=[first.get('business_quote_id') or first['inquiry_id']]
    r=apply_events(msg(6,PAY,reply_to_message_id='x1'),st,events(st))
    assert r['processing_status']=='ok'
    partition(r['state'])


def test_same_name_with_unknown_reference_does_not_rebind():
    st=prior()
    first=st['inquiries'][0]
    st.setdefault('message_quote_links',{})['x1']=[first['inquiry_id'],'another-account']
    r=apply_events(msg(6,PAY,reply_to_message_id='x1'),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


@pytest.mark.parametrize('prior_text',['不要拆两笔','不拆','我这边拆两笔'])
def test_separate_quotes_and_independent_orders_ignore_old_split_history(prior_text):
    st=prior(prior_text,'不行')
    item=msg(6,'出隔夜 1.2亿 1.56%\n出14D 1.4亿 1.69%')
    evs=[{'event_type':'open','fields':{'funding_direction':'出','tenor':t,'amount_wan':a,'rate_pct':r}}
         for t,a,r in [('1D',12000,1.56),('14D',14000,1.69)]]
    r=apply_events(item,st,evs)
    assert r['processing_status']=='ok' and len(r['state']['inquiries'])==3
    assert r['state']['inquiries'][0]==st['inquiries'][0]
    fast,after,result=advance(st,item)
    assert fast=='yes' and result['processing_status']=='ok'
    assert len(after['quotes'])==2 and after['inquiries']==st['inquiries']


def test_same_trader_kept_with_each_named_account():
    st=prior()
    names=PAY.replace('1号','1号 林甲').replace('2号','2号 宋乙')
    fast,after,r=advance(st,msg(6,names))
    assert fast=='yes' and r['processing_status']=='ok'
    partition(after)
    assert [q['fields']['our_trader_raw']for q in after['inquiries']]==['林甲','宋乙']


def test_correct_rows_prevent_a_model_from_swapping_counterparty_accounts():
    _,st,_=advance(prior(),msg(6,PAY))
    swapped=[{'event_type':'update','target_id':q['inquiry_id'],'fields':{'counterparty_account_raw':a}}
             for q,a in zip(st['inquiries'],['金石5号','明月3号'])]
    after=apply_events(msg(7,RECEIPT,'received'),st,swapped)['state']
    assert [i['fields']['counterparty_account_raw']for i in after['inquiries']]==['明月3号','金石5号']


def test_incomplete_receipt_is_not_allowed_to_change_either_account():
    _,st,_=advance(prior(),msg(6,PAY))
    item=msg(7,RECEIPT,'received',source_text_complete=False)
    _,after,_=advance(st,item)
    assert after['inquiries']==st['inquiries']


@pytest.mark.parametrize('raw', ['发春江1号\n发松涛2号','1.5亿 7D 发春江1号\n发松涛2号','1.5亿 7D 发春江1号\n2.5 X 7D 发松涛2号'])
def test_unpriced_account_list_and_unknown_units_are_not_completed_by_a_model(raw):
    st=prior()
    r=apply_events(msg(6,raw),st,events(st))
    assert r['processing_status']=='needs_clarification' and r['state']['inquiries']==st['inquiries']


def test_one_order_allocation_statement_is_not_an_instruction_to_split():
    st=prior()
    item=msg(6,'春江1号 借7D 4亿 1.68%\n1.5亿 发松涛2号\n2.5亿 发青石3号')
    _,after,result=advance(st,item)
    assert after['inquiries']==st['inquiries']
    assert result.get('message_analysis',{}).get('fact_kind')=='ACCOUNT_ALLOCATION'


@pytest.mark.parametrize('raw,amount,parts', [
    ('1.48出隔夜 1.878++0.861+1.538',42770,[18780,8610,15380]),
    ('出隔夜 5.24+1.25+10亿',164900,[52400,12500,100000]),
])
def test_plus_separated_amounts_do_not_split(raw,amount,parts):
    _,st,_=advance({},msg(1,raw))
    item,=st['inquiries']
    assert item['fields']['amount_wan']==amount and item['fields']['amount_parts_wan']==parts


def _swapped_receipt_events(st):
    return [{'event_type': 'update', 'target_id': q['inquiry_id'],
             'fields': {'counterparty_account_raw': account},
             'field_sources': {'counterparty_account_raw': ['x7']}}
            for q, account in zip(st['inquiries'], ['金石5号', '明月3号'])]


@pytest.mark.parametrize('bad_ref', [
    {'reply_to_message_id': 'outside'},
    {'reply_to_message_id': 'x1'},
    {'reply_to_message_id': 'x6', 'target_ordinal': 1},
    {'target_quote_id': 'outside'},
    {'target_ordinal': 2},
    {'reply_reference': {'message_id': 'x6', 'sender_id': 'stranger'}},
    {'reply_to_message_id': 'x6', 'reply_snapshot': {'message_id': 'x6', 'raw_text': '另一组'}},
    {'reply_to_message_id': 'x6', 'reply_reference': {'message_id': 'x1'}},
    {'reply_reference': {'message_id': 'x6', 'conversation_id': 'other'}},
    {'source_text_complete': False},
])
def test_receipt_reference_conflict_cannot_swap_accounts_in_any_stage(bad_ref):
    _, st, _ = advance(prior(), msg(6, PAY))
    item = msg(7, RECEIPT, 'received', **bad_ref)
    proposed = _swapped_receipt_events(st)
    direct = apply_events(item, st, proposed)
    fast, pre_state, pre = advance(st, item)
    post = contextual_result(json.dumps({'events': proposed}), json.dumps(item), json.dumps(st))
    assert fast == 'yes'
    for result in (direct, pre, post):
        assert result['processing_status'] == 'needs_clarification'
    for after in (direct['state'], pre_state, json.loads(post['state_json'])):
        assert after['inquiries'] == st['inquiries']
        assert after.get('deals') == st.get('deals')


@pytest.mark.parametrize('ref', [
    {'reply_to_message_id': 'x6'},
    {'reply_reference': {'message_id': 'x6', 'sender_id': 'ours'}},
    {'reply_snapshot': {'message_id': 'x6', 'raw_text': PAY}},
])
def test_original_group_reference_can_fill_only_its_own_rows(ref):
    _, st, _ = advance(prior(), msg(6, PAY))
    item = msg(7, RECEIPT, 'received', **ref)
    fast, after, pre = advance(st, item)
    post = contextual_result(json.dumps({'events': _swapped_receipt_events(st)}),
                             json.dumps(item), json.dumps(st))
    assert fast == 'yes' and pre['processing_status'] == post['processing_status'] == 'ok'
    for candidate in (after, json.loads(post['state_json'])):
        partition(candidate)
        assert [q['fields']['counterparty_account_raw'] for q in candidate['inquiries']] == ['明月3号', '金石5号']


def test_target_of_a_single_suborder_is_not_a_group_reference():
    _, st, _ = advance(prior(), msg(6, PAY))
    item = msg(7, RECEIPT, 'received', target_quote_id=st['inquiries'][0]['business_quote_id'])
    result = apply_events(item, st, _swapped_receipt_events(st))
    assert result['processing_status'] == 'needs_clarification'
    assert result['state']['inquiries'] == st['inquiries']


def test_existing_counterparty_accounts_cannot_be_overwritten_on_second_receipt():
    _, st, _ = advance(prior(), msg(6, PAY))
    _, st, _ = advance(st, msg(7, RECEIPT, 'received'))
    text = RECEIPT.replace('金石5号', '另户7号')
    item = msg(8, text, 'received', reply_to_message_id='x6')
    fast, after, output = advance(st, item)
    assert fast == 'yes' and output['processing_status'] == 'needs_clarification'
    assert after['inquiries'] == st['inquiries']


@pytest.mark.parametrize('style', ['omit', 'inherit', 'reverse'])
@pytest.mark.parametrize('price', ['', ' 1.68%'])
def test_direction_and_price_on_each_line_do_not_bypass_conservation(style, price):
    st = prior()
    body = f'春江1号 出7D 1.5亿{price}\n松涛2号 出7D 2.5亿{price}'
    result = apply_events(msg(6, body), st, events(st, style))
    assert result['processing_status'] == 'needs_clarification'
    assert result['state']['inquiries'] == st['inquiries']


@pytest.mark.parametrize('prior_text', ['别拆', '我这边拆两笔'])
def test_prior_rejection_does_not_block_unrelated_unpriced_lines(prior_text):
    st = prior(prior_text, '不行')
    item = msg(6, '出隔夜 1.2亿\n出14D 1.4亿')
    proposed = [{'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': t, 'amount_wan': a}}
                for t, a in [('1D', 12000), ('14D', 14000)]]
    result = apply_events(item, st, proposed)
    assert result['processing_status'] == 'ok' and len(result['state']['inquiries']) == 3
    assert result['state']['inquiries'][0] == st['inquiries'][0]
    fast, after, projected = advance(st, item)
    assert fast == 'yes' and projected['processing_status'] == 'ok'
    assert len(after['quotes']) == 2 and after['inquiries'] == st['inquiries']


@pytest.mark.parametrize('bad', [{'target_quote_id': 'missing'}, {'source_text_complete': False}])
def test_all_open_suggestions_cannot_bypass_reference_checks(bad):
    st = prior()
    item = msg(6, '春江1号 出7D 1.5亿 1.68%\n松涛2号 出7D 2.5亿 1.68%', **bad)
    proposed = events(st)
    proposed[0].update(event_type='open')
    proposed[0].pop('target_id')
    result = apply_events(item, st, proposed)
    assert result['processing_status'] == 'needs_clarification'
    assert result['state']['inquiries'] == st['inquiries']
