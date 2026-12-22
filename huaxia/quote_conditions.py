"""Structured quote qualifiers and exact decimal conditional-price expressions.

All facts originate in the existing strict repo grammar or explicit monetary
condition spans. No model, data-set, network, or database access.
"""
import copy
import re
from decimal import Decimal

if 'extract_identity_profile' not in globals():
    from huaxia.identity import (
        _TEST_MASK_SHORT_RE, _TEST_MASK_STRONG_EXACT, extract_identity_profile,
        has_explicit_own_institution_evidence, is_external_lookalike,
    )

QC_NUM = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?'
QC_AMOUNT = QC_NUM + r'\s*(?:kw|k|w|e|亿元|万元|亿|万|元)?'
QC_AMOUNT_TIGHT = QC_NUM + r'(?:\s*(?:kw|k|w|e|亿元|万元|亿|万|元))?'
QC_PREFIX = r'(小于等于|大于等于|不高于|不超过|不低于|不少于|低于|小于|高于|大于|超过|至多|至少|<=|>=|≤|≥|<|>)'
QC_SUFFIX = r'(以下|以内|以上|起)'
# 可选前缀自带尾随空白，不与下一段空白并列；数字只在数串起点开始匹配。保证长空白、长数字串下为线性时间。
QC_RULE = re.compile(r'(?:(?:本期|本档|该期|该档)\s*)?(?:(?:单笔(?:金额|量)?|金额|量)\s*)?(?:'+QC_PREFIX+r'\s*(?<![\d,.])('+QC_AMOUNT_TIGHT+r')|(?<![\d,.])('+QC_AMOUNT_TIGHT+r')\s*'+QC_SUFFIX+r')\s*(?:的\s*)?(?:([+＋\-－]|加|减)\s*(?<![\d,.])('+QC_NUM+r')\s*bp|(?:(?:报价|报|利率)\s*)?(?<![\d,.])('+QC_NUM+r')\s*%)', re.I)
QC_OPERATORS = {'低于':'lt','小于':'lt','<':'lt','不高于':'lte','不超过':'lte','至多':'lte','小于等于':'lte','<=':'lte','≤':'lte','以下':'lte','以内':'lte',
                '高于':'gt','大于':'gt','超过':'gt','>':'gt','不低于':'gte','不少于':'gte','至少':'gte','大于等于':'gte','>=':'gte','≥':'gte','以上':'gte','起':'gte'}
QC_EXTRA = ('tenor_min','tenor_max','tenor_options','amount_parts_wan','amount_min_wan','amount_max_wan','min_ticket_wan',
            'quote_party_raw','collateral_types','rating_requirement_raw','issuer_requirements_raw','account_requirements_raw',
            'counterparty_requirements_raw','custody_market','tags','other_requirements_raw')


def qc_wan(text):
    m=re.fullmatch(r'('+QC_NUM+r')\s*(kw|k|w|e|亿元|万元|亿|万|元)?',text.strip(),re.I)
    if not m:raise ValueError('CONDITION_AMOUNT_INVALID')
    units={'k':'.1','kw':'1000','w':'1','e':'10000','万元':'1','亿元':'10000','万':'1','亿':'10000','元':'.0001'}
    return float(Decimal(m[1].replace(',',''))*Decimal(units[(m[2] or 'w').lower()]))


def qc_decimal(value):
    text=format(Decimal(str(value)),'f')
    if '.' not in text:text+='.'
    return text+'0'*max(0,2-len(text.split('.')[1]))


def qc_rules(raw):
    rules=[];parts=[];last=0
    for m in QC_RULE.finditer(raw):
        if re.search(r'(?:利率|价格|券面|面额|面值)\s*$',raw[max(0,m.start()-16):m.start()]):continue
        operator=QC_OPERATORS[m[1] or m[4]];amount_text=(m[2] or m[3]).strip()
        explicit_unit=bool(re.search(r'(?:kw|k|w|e|亿元|万元|亿|万|元)$',amount_text,re.I))
        if not explicit_unit and '.' in amount_text and not re.search(r'单笔|金额|量',m[0]):continue
        amount=qc_wan(amount_text)
        rule={'amount_'+operator+'_wan':amount,'amount_condition':{'field':'single_amount_wan','operator':operator,'value':amount,'unit':'万元'},'condition_raw':m[0].strip()}
        if m[5]:
            signed=Decimal(m[6].replace(',',''))*(-1 if m[5] in ('-','－','减') else 1)
            rule['add_bp']=float(signed);tail=('+' if signed>=0 else '')+str(signed)+'bp'
        else:
            rule['rate_pct']=float(Decimal(m[7].replace(',','')));tail=m[7]+'%'
        canonical_operator='lt' if operator in ('lt','lte') else 'gte'
        canonical_amount=amount_text if explicit_unit else amount_text+'万'
        canonical='单笔低于'+canonical_amount+tail if canonical_operator=='lt' else '单笔'+canonical_amount+'以上'+tail
        rule['_canonical_key']=('amount_'+canonical_operator+'_wan',amount,rule.get('add_bp'),rule.get('rate_pct'))
        rule['_span']=(m.start(),m.end())
        parts.extend((raw[last:m.start()],canonical));last=m.end();rules.append(rule)
    parts.append(raw[last:])
    return rules,''.join(parts)


def qc_price(rule,base_rate):
    result={k:copy.deepcopy(v) for k,v in rule.items() if not k.startswith('_')}
    result['base_rate_pct']=base_rate
    if 'add_bp' in result:
        delta=Decimal(str(result['add_bp']))/Decimal(100)
        result['add_rate_pct']=float(delta)
        result['rate_expression']=(qc_decimal(base_rate) if base_rate is not None else 'x.xx')+('+' if delta>=0 else '-')+qc_decimal(abs(delta))
        result['effective_rate_pct']=float(Decimal(str(base_rate))+delta) if base_rate is not None else None
        result['rate_origin']='derived';result['basis_status']='known' if base_rate is not None else 'missing'
    else:
        result['add_rate_pct']=None;result['rate_expression']=qc_decimal(result['rate_pct'])
        result['effective_rate_pct']=result['rate_pct'];result['rate_origin']='explicit';result['basis_status']='not_required'
    return result


def qc_matches(condition,amount_wan):
    if amount_wan is None or isinstance(amount_wan,bool):return False
    p=condition['amount_condition'];a=Decimal(str(amount_wan));b=Decimal(str(p['value']))
    return {'lt':a<b,'lte':a<=b,'gt':a>b,'gte':a>=b}[p['operator']]


def qc_reprice_details(parent,new_rate,message):
    details={k:copy.deepcopy(parent['fields'].get(k)) for k in QC_EXTRA}
    details['additional_conditions']=copy.deepcopy(parent['fields'].get('additional_conditions',{}))
    details['pricing_conditions']=[]
    for old in parent['fields'].get('pricing_conditions',[]):
        rule=qc_price(old,new_rate)
        rule['condition_source_message_ids']=old.get('condition_source_message_ids',[parent['source_message_id']])
        rule['base_source_message_ids']=[message['message_id']]
        details['pricing_conditions'].append(rule)
    return details


def qc_additional(item,raw):
    types=list(item.get('collateral_types',[]));other=item.get('other_requirements_raw')
    if '次级' in raw and not re.search(r'二级|二永|次永',raw):
        types=['次级债' if x=='二级资本债' else x for x in types]
    account=item.get('account_requirements_raw');tags=list(item.get('tags',[]));rating=item.get('rating_requirement_raw')
    out={'collateral':{'allowed_types':types,'issuer_tags':[item['issuer_requirements_raw']] if item.get('issuer_requirements_raw') else [],'excluded_types':[]},
         'rating':{'raw':rating,'values':re.split(r'[/\\]',rating.upper()) if rating else [],'target':None,'operator':None},'account':{'raw':account,'allowed_types':['专户'] if account and '专户' in account else [],'operator':'allow' if account and account.startswith('可') else 'only' if account and account.startswith('限') else None},
         'lot':{'mode':'whole' if any('整量' in t for t in tags) else 'scattered' if '散量' in tags else None,'raw_tags':[t for t in tags if '整' in t or '散' in t]},
         'repayment':{'early_return':True if '早还' in tags else None,'raw_tags':[t for t in tags if '还' in t]},
         'collateral_review':{'policy':'loose' if other=='宽松对券' or any('宽松' in t for t in tags) else None,'raw':other if other=='宽松对券' else None},
         'maturity_requirements':[],'other_raw':[other] if other else [],'unresolved':[]}
    if rating:out['unresolved'].append('rating.target')
    if item.get('counterparty_requirements_raw'):out['counterparty_requirements']={'raw':item['counterparty_requirements_raw']}
    if item.get('custody_market'):out['custody_market']={'raw':item['custody_market']}
    if item.get('quote_party_raw'):out['quote_party']={'raw':item['quote_party_raw']}
    if item.get('min_ticket_wan') is not None:out['single_amount']={'operator':'gte','value':item['min_ticket_wan'],'unit':'万元'}
    if other:
        maturity=re.search(r'(\d+|一)\s*(y|年)内',other,re.I)
        if maturity:
            out['maturity_requirements'].append({'raw':maturity[0],'value':1 if maturity[1]=='一' else int(maturity[1]),'unit':'Y','operator':'within','target':None})
            out['unresolved'].append('maturity_requirements[0].target')
        for label,kind in [('永续','永续债'),('二级资本债','二级资本债'),('PPN','PPN'),('信用债','信用债'),('存单','存单')]:
            if re.search(r'(?:不押|非)'+label,other):out['collateral']['excluded_types'].append(kind)
    return out


def _qc_subject(name, profile):
    """仅按本条行情动词前的具名主体判向。转述中的自称仍指发言方。"""
    name = name.strip('【】[]（）()') or name
    if name.endswith(('不', '没', '未', '非')):
        return None
    if name.startswith(('发给', '转给', '发到', '给', '对', '向', '@')):
        return None
    if name in ('我方', '本方'):
        return 'sender'
    if name in profile['external_lookalikes'] or name in profile['peer_wealth_managers']:
        return 'counterparty'
    if not re.search(r'[0-9一二三四五六七八九十]+号|户|计划|产品', name):
        if is_external_lookalike(name, profile) or any(
            peer and name.startswith(peer) for peer in profile.get('peer_wealth_managers') or ()
        ):
            return 'counterparty'
    # 产品户虽然能证明归属，仍须保留给询价的账户字段，不能按机构行情吞掉。
    if name in profile['org_aliases'] and has_explicit_own_institution_evidence(name, profile):
        return 'huaxia'
    if name in _TEST_MASK_STRONG_EXACT or _TEST_MASK_SHORT_RE.fullmatch(name):
        return 'huaxia' if profile['enable_test_mask_aliases'] else 'counterparty'
    if name + '银行' in profile['external_lookalikes']:
        return 'counterparty'
    return None


def qc_items(raw, *, subject_for=None):
    parser=globals().get('_CONTEXT_REPO_PARSE')
    if parser is None:
        from huaxia.repo_rules import parse_repo as parser
    rules,canonical=qc_rules(raw);parsed=parser(canonical, subject_for=subject_for)
    if not parsed:
        remainder=QC_RULE.sub('',raw)
        if rules and not re.sub(r'[\s，,；;。!！~～]','',remainder):
            return [{'kind':'REPO_QUOTE','evidence_text':raw,'funding_direction':None,'pricing_conditions':[qc_price(r,None) for r in rules]}]
        metadata=globals().get('_CONTEXT_REPO_METADATA')
        if metadata is None:
            from huaxia.repo_rules import _metadata as metadata
        try:
            extra,remainder=metadata(raw)
            residual=re.sub(r'[\s，,；;。!！~～]','',remainder)
            if extra and residual in ('','我','我们'):
                return [{'kind':'REPO_QUOTE','evidence_text':raw,'funding_direction':None,'pricing_conditions':[],**extra}]
        except ValueError:pass
        return None
    if not parsed.get('items') or any(i['kind']!='REPO_QUOTE' or any(i.get(k) for k in ('our_account_raw','counterparty_account_raw','our_trader_raw','counterparty_trader_raw')) for i in parsed['items']):return None
    items=[]
    for original in parsed['items']:
        item=copy.deepcopy(original);item['evidence_text']=raw
        conditions=[]
        for condition in item.get('pricing_conditions',[]):
            key=next(k for k in ('amount_lt_wan','amount_gte_wan') if k in condition)
            matches=[r for r in rules if r['_canonical_key']==(key,condition[key],condition.get('add_bp'),condition.get('rate_pct'))]
            if not matches:return None
            # Two distinct comparisons which collapsed during lexical parsing
            # must not be arbitrarily assigned to a price branch.
            if len({r['amount_condition']['operator'] for r in matches})>1:return None
            conditions.append(qc_price(matches[0],item.get('rate_pct')))
        item['pricing_conditions']=conditions;items.append(item)
    # A trailing suffix on a multi-tenor line remains a scoped candidate rather
    # than being asserted as an independently verified requirement for every leg.
    for item in items:
        item['_shared_scope']=False
    for line in raw.splitlines():
        periods=re.findall(r'(?:隔夜|\d+\s*[dDmM天日月])',line)
        if len(periods)>1 and re.search(r'可(?:永续|次级|专户)',line):
            for item in items:item['_shared_scope']=True
    return items


def structured_quote_events(message,engine,state=None):
    strip_broker = globals().get('cg_strip_broker')
    question = globals().get('CG_INSTRUCTION_QUESTION')
    if strip_broker is None:
        from huaxia.context_guards import CG_INSTRUCTION_QUESTION as question, cg_strip_broker as strip_broker
    raw = strip_broker(message['raw_text'])
    profile = extract_identity_profile(message, state)
    asking = question.search(raw)
    items = qc_items(raw, subject_for=lambda name: None if asking else _qc_subject(name, profile))
    if items is None:return None
    state=state or {};events=[];parent=None
    if state.get('inquiries') and len(items)==1:
        item=items[0]
        # A bare tenor/price reply to an active inquiry still belongs to the
        # existing conversation interpretation, not an invented new broadcast.
        qualifiers=any(item.get(k) for k in QC_EXTRA) or bool(item.get('pricing_conditions'))
        if item.get('funding_direction') is None and not qualifiers:return None
    new_offer_fields=('funding_direction','tenor','tenor_min','tenor_max','tenor_options','amount_wan','amount_parts_wan','amount_min_wan','amount_max_wan','quote_party_raw')
    if len(items)==1 and items[0].get('pricing_conditions') and items[0].get('rate_pct') is None and not any(items[0].get(k) is not None and items[0].get(k)!=[] for k in new_offer_fields):
        last=state.get('seen_message_ids',[])[-1:]
        candidates=[q for q in state.get('quotes',[]) if q['source_message_id'] in last and q['source_message_id']!=message['message_id'] and q['sender_id']==message['sender_id'] and q['message_direction']==message['message_direction'] and q['fields'].get('rate_pct') is not None and engine['_instant'](q)<=engine['_instant'](message)]
        if len(candidates)==1:parent=candidates[0]
    for index,item in enumerate(items):
        direction=item.get('funding_direction');subject=item.get('direction_subject','sender')
        if direction is not None:
            local=message['message_direction']=='sent'
            if subject=='huaxia':local=True
            elif subject=='counterparty':local=False
            direction=direction if local else ('出' if direction=='借' else '借')
        core={k:item[k] for k in ('tenor','amount_wan','rate_pct') if item.get(k) is not None}
        if direction:core['funding_direction']=direction
        if item.get('amount_parts_wan'):core.pop('amount_wan',None)
        details={k:copy.deepcopy(item.get(k,[] if k in ('tenor_options','amount_parts_wan','collateral_types','tags') else None)) for k in QC_EXTRA}
        conditions=copy.deepcopy(item.get('pricing_conditions',[]))
        if parent:
            core={k:copy.deepcopy(v) for k,v in parent['fields'].items() if k in engine['CONTEXT_FIELDS'] and v is not None}
            details.update({k:copy.deepcopy(parent['fields'].get(k,parent.get(k,details[k]))) for k in QC_EXTRA})
            conditions=[qc_price(r,core.get('rate_pct')) for r in conditions]
            conditions=[dict(r,base_source_message_ids=parent['field_sources'].get('rate_pct',{}).get('message_ids',[parent['source_message_id']])) for r in conditions]
            keys={(r['amount_condition']['operator'],r['amount_condition']['value']) for r in conditions}
            previous=[copy.deepcopy(r) for r in parent['fields'].get('pricing_conditions',[])
                      if (r['amount_condition']['operator'],r['amount_condition']['value']) not in keys]
            conditions=previous+conditions
        additional=qc_additional(dict(item,**{k:v for k,v in details.items() if v is not None}),message['raw_text'])
        details['collateral_types']=list(additional['collateral']['allowed_types'])
        if item.get('_shared_scope'):additional['scope']={'type':'shared_suffix_candidate','status':'unresolved'};additional['unresolved'].append('scope')
        if any(c['basis_status']=='missing' for c in conditions):additional['unresolved'].append('pricing_conditions.base_rate_pct')
        for condition in conditions:
            condition.setdefault('condition_source_message_ids',[message['message_id']])
            condition.setdefault('base_source_message_ids',[message['message_id']] if condition['base_rate_pct'] is not None else [])
        details.update(additional_conditions=additional,pricing_conditions=conditions)
        events.append({'event_type':'quote','fields':core,'quote_details':details,'structured_quote_index':index,'base_quote_id':parent['quote_id'] if parent else None})
    return events
