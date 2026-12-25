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
QC_AMOUNT = QC_NUM + r'\s*(?:kw|k|w|e|千万元?|百万元?|个亿|亿元|万元|亿|万|元)?'
QC_AMOUNT_TIGHT = QC_NUM + r'(?:\s*(?:kw|k|w|e|千万元?|百万元?|个亿|亿元|万元|亿|万|元))?'
QC_PREFIX = r'(小于等于|大于等于|不高于|不超过|不低于|不少于|低于|小于|高于|大于|超过|至多|至少|<=|>=|≤|≥|<|>)'
QC_SUFFIX = r'(及以下|及以上|以下|以内|以上|起步|起量|起(?!息|算|点|始|止|效))'
# 可选前缀自带尾随空白，不与下一段空白并列；数字只在数串起点开始匹配。保证长空白、长数字串下为线性时间。
QC_RULE = re.compile(r'(?:(?:本期|本档|该期|该档)\s*)?(?:(?:单笔(?:金额|量)?|金额|量)\s*)?(?:'+QC_PREFIX+r'\s*(?<![\d,.])('+QC_AMOUNT_TIGHT+r')|(?<![\d,.])('+QC_AMOUNT_TIGHT+r')\s*'+QC_SUFFIX+r')\s*(?:的\s*)?(?:([+＋\-－]|加|减)\s*(?<![\d,.])('+QC_NUM+r')\s*bp|(?:(?:报价|报|利率)\s*)?(?<![\d,.])('+QC_NUM+r')\s*%)', re.I)
QC_OPERATORS = {'低于':'lt','小于':'lt','<':'lt','不高于':'lte','不超过':'lte','至多':'lte','小于等于':'lte','<=':'lte','≤':'lte','以下':'lte','以内':'lte',
                '及以上':'gte','及以下':'lte',
                '高于':'gt','大于':'gt','超过':'gt','>':'gt','不低于':'gte','不少于':'gte','至少':'gte','大于等于':'gte','>=':'gte','≥':'gte','以上':'gte','起步':'gte','起量':'gte','起':'gte'}
QC_EXTRA = ('tenor_min','tenor_max','tenor_options','amount_parts_wan','amount_min_wan','amount_max_wan','min_ticket_wan',
            'max_ticket_exclusive_wan','ticket_condition','ticket_label',
            'quote_party_raw','collateral_types','rating_requirement_raw','issuer_requirements_raw','account_requirements_raw',
            'counterparty_requirements_raw','custody_market','tags','other_requirements_raw')

# 按行读有明确条件的行情。条件只限定该档，不是给对手的可成交数量。
_QC_PERIOD = re.compile(r'隔夜|O/N|(?<![a-z])ON(?![a-z])|[1-9]\d{0,2}\s*(?:个月|天|日|月|D|M)', re.I)
_QC_SIZE = QC_NUM + r'\s*(?:kw|k|w|e|千万元?|百万元?|个亿|亿元|万元|亿|万|元)'
_QC_UNITLESS_SIZE = r'(?:\d{1,3}(?:,\d{3})+|[5-9]\d|[1-9]\d{2,})'
_QC_LIMIT = re.compile(
    r'(?:(单笔(?:金额|量)?|起量|起点|起订量|最低)\s*[:：]?\s*)?'
    r'(?:' + QC_PREFIX + r'\s*)?(' + _QC_SIZE + r'|' + _QC_UNITLESS_SIZE + r'(?=\s*(?:及以下|及以上|以下|以内|以上|起步|起量|起(?!息|算|点|始|止|效))))'
    r'\s*' + QC_SUFFIX + r'?', re.I)
_QC_TICKET_SPAN = re.compile(
    r'(?:单笔\s*)?(?:起量|起点|最低|至少|最少)\s*[:：]?\s*(?:' + _QC_SIZE + r')'
    r'|(?:单笔\s*)?(?:' + _QC_SIZE + r')\s*(?:起步|起量|起(?!息|算|点|始|止|效)|以上)'
    r'|单笔\s*(?:' + _QC_UNITLESS_SIZE + r')\s*(?:起步|起量|起(?!息|算|点|始|止|效)|以上)',
    re.I,
)


def qc_strip_ticket_limits(text):
    """剥除单笔起量/最低门槛片段，仅保留其余主体文本供提取总报量。"""
    conv = globals().get('chinese_amount_view')
    if conv is None and not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
        from huaxia.repo_rules import chinese_amount_view as conv
    src = conv(text) if callable(conv) else str(text or '')
    return _QC_TICKET_SPAN.sub(' ', src)
_QC_RATE = re.compile(r'(\d{1,2}(?:\.\d+)?)[%％]?')
_QC_COLLATERAL = re.compile(r'政策性金融债|金融债|利率债?|信用债?|国债|国开债?|政金债?|同业存单|存单|地方债|城投债?|二级资本债|二永债?|永续债|中票|短融')
_QC_RATING = re.compile(r'(?<![A-Z])(?:AAA|AA|A)[+＋\-－]?(?![A-Z])', re.I)
_QC_HEADER_DIR = re.compile(r'^\s*(?:(?:早安|早上好|早早|早)[~～，,！!\s]*)?(?:还)?(出借|借出|融入|融出|正回购|逆回购|出|借)\s*[:：]?\s*$')
_QC_TIER_TAGS = re.compile(r'宽松|少量|小量|大量|有量|余量')


def qc_ticket_condition(value, operator='gte'):
    """生成标准化的单笔门槛条件对象与展示文案（如 单笔≥5000万 / 单笔≥1亿）。"""
    unit = f'{value / 10000:g}亿' if value >= 10000 else f'{value:g}万'
    label = '单笔' + {'gt': '>', 'gte': '≥', 'lt': '<', 'lte': '≤'}[operator] + unit
    return {'field': 'single_amount_wan', 'operator': operator, 'value': value, 'unit': '万元'}, label


def qc_pledge_terms(raw):
    """报价和承接均用相同的押品名称及评级，不将 AA 与 AA+ 混用。"""
    kinds = {'信用': '信用债', '利率': '利率债', '同业存单': '存单',
             '国开': '国开债', '政金': '政金债', '政策性金融债': '政金债'}
    # “利率1.5”本身并非押品要求。
    values = [kinds.get(m[0], m[0]) for m in _QC_COLLATERAL.finditer(raw)
              if m[0] != '利率' or re.search(r'[押压]\s*$', raw[:m.start()])]
    grades = [x.upper().replace('＋', '+').replace('－', '-') for x in _QC_RATING.findall(raw)]
    return list(dict.fromkeys(values)), list(dict.fromkeys(grades))


def qc_pledge_action(raw):
    """从承接短句中剥离完整押品限定，保留原文供档位资格核验。"""
    return re.sub(r'[押压](?:(?:' + _QC_COLLATERAL.pattern +
                  r')|(?:(?:AAA|AA|A)[+＋\-－]?(?![A-Z]))){1,2}', '', raw, flags=re.I)


def qc_tier_eligible(fields, amount, raw):
    gate = fields.get('ticket_condition')
    if gate and not qc_matches({'amount_condition': gate}, amount):
        return False
    types = fields.get('collateral_types') or []
    grade = fields.get('rating_requirement_raw')
    if not types and not grade:
        return True
    if not raw or re.search(r'不(?:能|再|想|可|用)?[押压]|不收|不接受|不含|除外|不要|或者|不再用|不能用|拒绝', raw):
        return False
    given_types, grades = qc_pledge_terms(raw)
    return (not types or given_types == types) and (not grade or grades == [grade])


def _qc_tier_line(line):
    """只接受能完整解释的一行。混有询价动作、否定、第二个数值或未知条件时退回原流程。"""
    conv = globals().get('chinese_amount_view')
    if conv is None:
        from huaxia.repo_rules import chinese_amount_view as conv
    scan = conv(line)
    periods = list(_QC_PERIOD.finditer(scan))
    if len(periods) != 1:
        return None
    rest = _QC_PERIOD.sub(' ', scan)
    gate = None
    total_amt = None
    for size in list(_QC_LIMIT.finditer(rest)):
        label, before, token, after = size.groups()
        if not (label or before or after):
            if total_amt is not None:
                return None
            try:
                total_amt = qc_wan(token)
            except ValueError:
                return None
            rest = rest[:size.start()] + ' ' * (size.end() - size.start()) + rest[size.end():]
            continue
        if gate is not None:
            return None
        if before and after and QC_OPERATORS[before] != QC_OPERATORS[after]:
            return None
        try:
            gate = (QC_OPERATORS.get(before or after, 'gte'), qc_wan(token))
        except ValueError:
            return None
        rest = rest[:size.start()] + ' ' * (size.end() - size.start()) + rest[size.end():]
    dirs = re.findall(r'借出|出借|融入|融出|正回购|逆回购|借|出', rest)
    if len(dirs) > 1 and (len(set(dirs)) != 1 or not re.search(r'(?:正常|普通|常规)出', rest)):
        return None
    normal = bool(re.search(r'正常|普通|常规', rest))
    tags = list(dict.fromkeys(_QC_TIER_TAGS.findall(rest)))
    kinds, grades = qc_pledge_terms(rest)
    if len(grades) > 1 or len(kinds) > 1:
        return None
    if re.search(r'[押压]', rest) and not (kinds or grades):
        return None
    rest = _QC_RATING.sub(' ', _QC_COLLATERAL.sub(' ', rest))
    rest = re.sub(
        r'来不来|要不要|正常量?|普通量?|常规量?|早安|早上好|早早|上午好|下午好|早|宽松|少量|小量|大量|有量|余量|支持|'
        r'借出|出借|融入|融出|正回购|逆回购|还出|还借|借|出|可|押券|押|压|报价|利率|年化',
        ' ', rest,
    )
    rate = _QC_RATE.fullmatch(rest.strip(' \t,，、。！!？?~～:：'))
    if not rate or ('.' not in rate[1] and not rate[0].endswith(('%', '％'))):
        return None
    item = {'kind': 'REPO_QUOTE', 'tenor': periods[0][0], 'rate_pct': float(rate[1]),
            'funding_direction': ('借' if dirs[0] in ('借', '融入', '正回购') else '出') if dirs else None,
            'collateral_types': kinds, 'rating_requirement_raw': grades[0] if grades else None,
            'evidence_text': line, 'pricing_conditions': [], '_gate': gate, '_normal': normal}
    if total_amt is not None:
        item['amount_wan'] = total_amt
    if tags:
        item['tags'] = tags
    return item


def _qc_tiers(raw, engine):
    if not re.search(
            r'单笔|起量|起订|起点|最低|正常|普通|常规|以上|以下|以内|起步|[押压]|AAA?|利率债|信用债|存单|' + QC_PREFIX, raw, re.I):
        return None
    if re.search(r'[\n;；]', raw):
        lines = [x.strip() for x in re.split(r'[\n;；]+', raw) if x.strip()]
    elif re.search(r'[，,]', raw):
        lines = [x.strip() for x in re.split(r'[，,]+', raw) if x.strip()]
    else:
        return None
    if not 2 <= len(lines) <= 40 or any(len(x) > 160 for x in lines):
        return None
    header = None
    hm = _QC_HEADER_DIR.fullmatch(lines[0])
    if hm:
        lines.pop(0)
        header = '借' if hm[1] in ('借', '融入', '正回购') else '出'
    if len(lines) < 2:
        return None
    items = [_qc_tier_line(line) for line in lines]
    if not all(items):
        return None
    directions = {x['funding_direction'] for x in items if x['funding_direction']}
    if header:
        directions.add(header)
    # 方向优先级：有唯一方向时优先识别并保留；同条混写借+出时拒收交按行拆分；
    # 无方向时允许完整识别量、价、单笔门槛，严格保持 funding_direction=None 不臆造。
    if len(directions) > 1 or not any(x['_gate'] or x['collateral_types'] or x['rating_requirement_raw'] for x in items):
        return None
    resolved_dir = next(iter(directions)) if len(directions) == 1 else None
    # 只有同期限、同押品的唯一大额与正常量两档才能互补。
    groups = {}
    for item in items:
        item['funding_direction'] = resolved_dir
        item['tenor'] = engine['_tenor'](item['tenor'])
        key = item['tenor'], tuple(item['collateral_types']), item['rating_requirement_raw']
        groups.setdefault(key, []).append(item)
    for group in groups.values():
        floors = [x['_gate'] for x in group if x['_gate'] and x['_gate'][0] in ('gte', 'gt')]
        for item in group:
            gate = item['_gate']
            if item['_normal'] and not gate:
                if len(group) != 2 or len(floors) != 1:
                    return None
                op, value = floors[0]
                gate = ('lt' if op == 'gte' else 'lte', value)
            if gate:
                op, value = gate
                cond, label = qc_ticket_condition(value, op)
                item['ticket_condition'] = cond
                if op == 'gte':
                    item['min_ticket_wan'] = value
                if op == 'lt':
                    item['max_ticket_exclusive_wan'] = value
                item['ticket_label'] = label
    return items


def qc_wan(text):
    m=re.fullmatch(r'('+QC_NUM+r')\s*(kw|k|w|e|千万元?|百万元?|个亿|亿元|万元|亿|万|元)?',text.strip(),re.I)
    if not m:raise ValueError('CONDITION_AMOUNT_INVALID')
    units={'k':'1000','kw':'1000','千万':'1000','千万元':'1000','百万':'100','百万元':'100',
           'w':'1','e':'10000','个亿':'10000','万元':'1','亿元':'10000','万':'1','亿':'10000','元':'.0001'}
    raw_num = Decimal(m[1].replace(',',''))
    if m[2]:
        val = raw_num * Decimal(units[m[2].lower()])
        if val <= Decimal('0'):raise ValueError('AMOUNT_BELOW_MIN')
    else:
        val = raw_num * (Decimal('10000') if '.' in m[1] and Decimal('0') < raw_num < Decimal('1') else Decimal('1'))
        if val < Decimal('1'):raise ValueError('AMOUNT_BELOW_MIN')
    return float(val)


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
        try:amount=qc_wan(amount_text)
        except ValueError:continue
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
    if details.get('min_ticket_wan') is None and parent.get('min_ticket_wan') is not None:
        details['min_ticket_wan']=parent['min_ticket_wan']
    if details.get('min_ticket_wan') is not None and not details.get('ticket_condition'):
        details['ticket_condition'],details['ticket_label']=qc_ticket_condition(details['min_ticket_wan'],'gte')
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
    if name in _TEST_MASK_STRONG_EXACT or name == '【】' or _TEST_MASK_SHORT_RE.fullmatch(name):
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


def structured_quote_events(message,engine,state=None, *, independent_only=False):
    strip_broker = globals().get('cg_strip_broker')
    question = globals().get('CG_INSTRUCTION_QUESTION')
    if strip_broker is None:
        from huaxia.context_guards import CG_INSTRUCTION_QUESTION as question, cg_strip_broker as strip_broker
    raw = strip_broker(message['raw_text'])
    profile = extract_identity_profile(message, state)
    asking = question.search(raw)
    tiers = _qc_tiers(raw, engine) if message.get('source_text_complete') is not False else None
    if independent_only and not tiers:
        return None
    items = tiers or qc_items(raw, subject_for=lambda name: None if asking else _qc_subject(name, profile))
    if items is None:return None
    state=state or {};events=[];parent=None
    if len(items)==1:
        item=items[0]
        # A bare tenor/price reply to an active inquiry or an explicit reprice of
        # the sender's own active same-tenor quote yields to the reducer chain.
        qualifiers=any(item.get(k) for k in QC_EXTRA) or bool(item.get('pricing_conditions'))
        if item.get('funding_direction') is None and not qualifiers:
            if state.get('inquiries'):
                return None
            reprice_fn = engine.get('_explicit_quote_reprice')
            if (callable(reprice_fn) and reprice_fn(raw) and item.get('tenor')
                    and any(
                        q.get('status') not in ('cancelled', 'withdrawn')
                        and not q.get('superseded_by_quote_id')
                        and q.get('sender_id') == message.get('sender_id')
                        and q.get('message_direction') == message.get('message_direction')
                        and (q.get('fields') or {}).get('tenor') == engine['_tenor'](item['tenor'])
                        for q in (state.get('quotes') or ())
                    )):
                return None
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
        additional=qc_additional(dict(item,**{k:v for k,v in details.items() if v is not None}),
                                 item['evidence_text'] if tiers else message['raw_text'])
        if tiers:
            for k in ('ticket_condition', 'ticket_label', 'max_ticket_exclusive_wan'):
                if k in item:
                    details[k] = item[k]
            if 'ticket_condition' in item:
                additional['single_amount'] = dict(item['ticket_condition'])
        elif details.get('min_ticket_wan') is not None:
            cond, label = qc_ticket_condition(details['min_ticket_wan'], 'gte')
            details['ticket_condition'] = cond
            details['ticket_label'] = label
            additional['single_amount'] = dict(cond)
        details['collateral_types']=list(additional['collateral']['allowed_types'])
        if item.get('_shared_scope'):additional['scope']={'type':'shared_suffix_candidate','status':'unresolved'};additional['unresolved'].append('scope')
        if any(c['basis_status']=='missing' for c in conditions):additional['unresolved'].append('pricing_conditions.base_rate_pct')
        for condition in conditions:
            condition.setdefault('condition_source_message_ids',[message['message_id']])
            condition.setdefault('base_source_message_ids',[message['message_id']] if condition['base_rate_pct'] is not None else [])
        details.update(additional_conditions=additional,pricing_conditions=conditions)
        events.append({'event_type':'quote','fields':core,'quote_details':details,'structured_quote_index':index,'base_quote_id':parent['quote_id'] if parent else None})
        if tiers:
            events[-1]['independent_offer'] = True
    return events
