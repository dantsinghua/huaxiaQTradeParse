"""Small typed lexer and source-grounding gate. No model, network or inference service."""
import re
import unicodedata
from decimal import Decimal

if 'amount_expression_spans' not in globals():
    from huaxia.amount_expression import AMOUNT_NUMBER_PATTERN, MONEY_UNIT_PATTERN, amount_expression_spans, amount_token_view

SOURCE_RULE_VERSION='source-evidence-1.0'
EV_NUMBER=AMOUNT_NUMBER_PATTERN
EV_UNIT=MONEY_UNIT_PATTERN
EV_FACTORS={'kw':Decimal(1000),'k':Decimal(1000),'w':Decimal(1),'e':Decimal(10000),'亿元':Decimal(10000),'亿':Decimal(10000),'万元':Decimal(1),'万':Decimal(1),'元':Decimal('.0001')}
EV_FACTORS.update({'千万': Decimal(1000), '千万元': Decimal(1000), '百万': Decimal(100), '百万元': Decimal(100), '个亿': Decimal(10000)})
EV_WORDS=sorted({'不是','不要','不能','不加','不减','不出','不借','修改','更正','合计','总共','增加','减少','多发','少发','报价','利率','借期','金额','本金','券面','面额','票面利率','票息','折扣','折算','借','出','押','存单','信用','利率债','国股','地方债','二永','永续','次级','对券','兑券','验券','提醒','取消','隔夜','专户'},key=len,reverse=True)
EV_PATTERNS=[
 ('url',re.compile(r'https?://[^\s<>"\u201c\u201d，；。]+',re.I)),
 ('phone',re.compile(r'(?:(?:电话|手机|联系方式|TEL)[ \t]*[:：=]?[ \t]*(?:\+?\d{1,4}[ -])?(?:\(?0\d{2,3}\)?[ -])?\d{7,11}|0\d{2,3}-\d{7,8})(?:[ -](?:转|ext)[ \t]*\d{1,6})?',re.I)),
 ('date',re.compile(r'(?:\d{4}[-/.年]\d{1,2}[-/.月]\d{1,2}日?|(?:19|20)\d{6}(?![\d.万元亿])|[今明][天日]|T(?=\s*\+))(?:\s*\+\s*[01](?![\d.]))?', re.I)),
 ('time',re.compile(r'\d{1,2}:\d{2}(?::\d{2})?')),
 ('tenor_range',re.compile(r'\d+[ \t]*[-至到][ \t]*\d+[ \t]*(?:[dDmM天日]|个月)')),
 ('amount',re.compile(r'('+EV_NUMBER+r')[ \t]*('+EV_UNIT+r')(?![A-Za-z])',re.I)),
 ('basis_points',re.compile(r'('+EV_NUMBER+r')[ \t]*bp(?![A-Za-z0-9_])',re.I)),
 ('percentage',re.compile(r'('+EV_NUMBER+r')[ \t]*%')),
 ('tenor',re.compile(r'\d+[ \t]*(?:个月|[dDmMyY天日月年])(?![A-Za-z])')),
 ('product_number',re.compile(r'\d+[ \t]*(?:号|期(?!限)|类)')),
 ('bond_code',re.compile(r'\d{6,12}\.[A-Za-z]{2,4}(?![A-Za-z0-9])')),
 ('number',re.compile(EV_NUMBER)),
]
_EV_CHANGE = r'\s*(?:(?:修改|调整|更正|改|变|调)(?:为|成|到|至)?|为|是|等于|[:：=])?\s*$'
_EV_FACE = re.compile(r'(?:券面(?:额|值)?|面额|面值|券数量|押券量|抵押券量)' + _EV_CHANGE)
_EV_COUPON = re.compile(r'(?:票息|票面利率|票面|票面利息|质押率|抵押率)' + _EV_CHANGE)
_EV_DISCOUNT = re.compile(r'(?:折扣率?|折算率?|打折)' + _EV_CHANGE)
_EV_IDENTIFIER = re.compile(r'(?:电话|手机|账号|帐号|账户编号|编号|券码|代码|尾号|约定号|户号|产品号|QT|QQ)' + _EV_CHANGE, re.I)
_EV_CALENDAR = re.compile(r'(?:清算日?|结算日?|交收日?|起息日?|到期日|日期|时间)' + _EV_CHANGE)
_EV_DURATION = re.compile(r'(?:天数|期限|借期)' + _EV_CHANGE)
_EV_RATE = re.compile(r'(?:年化利率|利率|报价|价格|(?<!询)价|收益率)' + _EV_CHANGE)
_EV_EXCLUDED = {'url','date','time','phone','tenor','tenor_range','product_number','bond_code','identifier',
                'discount','coupon','bond_face_amount','basis_points'}


def tokenize_financial(text,names=()):
    text=unicodedata.normalize('NFKC',str(text or ''));tokens=[];pos=0
    scan = amount_token_view(text) if ',' in text or '万' in text or '亿' in text else text
    labels=sorted({unicodedata.normalize('NFKC',s) for s in names if isinstance(s,str) and s},key=len,reverse=True)
    while pos<len(text):
        if text[pos].isspace():pos+=1;continue
        named=next((s for s in labels if text.startswith(s,pos)),None)
        if named:tokens.append({'type':'entity_name','text':named,'start':pos,'end':pos+len(named)});pos+=len(named);continue
        found=False
        for kind,pattern in EV_PATTERNS:
            match=pattern.match(scan,pos)
            if not match:continue
            token={'type':kind,'text':text[pos:match.end()],'start':pos,'end':match.end()};before=text[max(0,pos-25):pos]
            if kind in ('amount','percentage','number','basis_points'):
                number=match[1] if kind!='number' else match[0]
                token['number']=str(Decimal(number.replace(',','')))
            if kind=='amount':
                token['unit']=match[2].lower();token['value_wan']=float(Decimal(token['number'])*EV_FACTORS[token['unit']])
                if _EV_FACE.search(before):token['type']='bond_face_amount'
            if kind in ('percentage','number'):
                if _EV_DISCOUNT.search(before):token['type']='discount'
                elif _EV_COUPON.search(before):token['type']='coupon'
                elif _EV_FACE.search(before):token['type']='bond_face_amount'
                elif _EV_IDENTIFIER.search(before):token['type']='identifier'
                elif _EV_CALENDAR.search(before):token['type']='date'
                elif _EV_DURATION.search(before):token['type']='tenor'
                elif kind=='number' and _EV_RATE.search(before):token['type']='rate'
                elif (kind == 'number' and '.' in match[0]
                      and re.search(r'(?:隔夜|O/N|ON|\d+[ \t]*(?:[DM天日]|个月))[^;；\n\d]*(?:正常|普通|常规)量[ \t]*$', before, re.I)
                      and re.match(r'[ \t。!！]*(?:[;；\n]|$)', text[match.end():])):
                    # 只保护同期限“正常量”档尾的裸小数，单位金额与分户算式仍交金额语法。
                    token['type'] = 'rate'
                elif kind=='number' and re.fullmatch(r'\d{9,12}',match[0]) and not re.search(r'(?:借|出|金额|量|本金|合计|总共)\s*[:：]?\s*$',before):token['type']='identifier'
                if kind=='number':
                    column=re.search(r'(?:金额|本金|规模)\s*(?:\(\s*('+EV_UNIT+r')\s*\))?\s*[:：]?\s*$',before,re.I)
                    if column:
                        unit=(column[1] or 'w').lower();token.update(type='amount',unit=unit,value_wan=float(Decimal(token['number'])*EV_FACTORS[unit]),labelled=True)
            tokens.append(token);pos=match.end();found=True;break
        if found:continue
        word=next((s for s in EV_WORDS if text.startswith(s,pos)),None)
        if word:tokens.append({'type':'keyword','text':word,'start':pos,'end':pos+len(word)});pos+=len(word);continue
        # Preserve unsupported language instead of guessing segmentation/meaning.
        tokens.append({'type':'text','text':text[pos],'start':pos,'end':pos+1});pos+=1
    return tokens


def mask_nonfinancial_numbers(text,field):
    text=unicodedata.normalize('NFKC',str(text or ''));chars=list(text)
    excluded=_EV_EXCLUDED | ({'percentage','rate'} if field=='amount_wan' else {'amount'})
    for token in tokenize_financial(text):
        if token['type'] in excluded:chars[token['start']:token['end']]=' '* (token['end']-token['start'])
    return ''.join(chars)


def financial_amount_spans(raw, tokens=None):
    """优先保留字段所属范围，避免屏蔽后跨越日期、期限、账号或押券重组金额。"""
    valid, rejected = amount_expression_spans(raw)
    if not valid and not rejected:
        return valid, rejected
    if tokens is None:
        tokens = tokenize_financial(raw)
    excluded = bytearray(len(raw))
    for token in tokens:
        if token['type'] in _EV_EXCLUDED or token['type'] in ('percentage', 'rate'):
            excluded[token['start']:token['end']] = b'\x01' * (token['end'] - token['start'])
    return ([item for item in valid if not any(excluded[item[0]:item[1]])],
            [(a, b) for a, b in rejected if not any(excluded[a:b])])


def _ev_sum_matches(raw, monetary):
    valid, _ = financial_amount_spans(raw)
    return [item for item in valid if len(item[3]) > 1]


def numeric_source_values(text, field, *, include_parts=True, contextual=False):
    raw = unicodedata.normalize('NFKC', str(text or ''))
    tokens = tokenize_financial(raw)
    valid, rejected = financial_amount_spans(raw, tokens)
    occupied = bytearray(len(raw))
    values = []
    for a, b in rejected:
        occupied[a:b] = b'\x01' * (b - a)
    for a, b, total, parts in valid:
        occupied[a:b] = b'\x01' * (b - a)
        if field == 'amount_wan':
            if include_parts and len(parts) > 1:
                values.extend(parts)
            values.append(total)
    monetary = bool(re.search(r'借|出|金额|量|本金|合计|总共|总计|单笔|规模', raw))
    if not contextual:
        monetary = monetary or bool(re.search(r'万|亿', raw)) or any(
            t['type'] in ('tenor', 'tenor_range') for t in tokens)
    for token in tokens:
        kind, a, b = token['type'], token['start'], token['end']
        if kind not in ('number', 'percentage', 'rate') or any(occupied[a:b]):
            continue
        if field == 'amount_wan':
            if (kind == 'number' and monetary and '.' not in token['text']
                    and not re.fullmatch(r'1{1,6}', token['text'])
                    and not re.search(r'[\d.+\-A-Za-z]$', raw[max(0, a - 1):a])
                    and not re.match(r'[\d.A-Za-z]|\s*(?:[+\-]|折|笔|个|档|只)', raw[b:b + 8])
                    and (not contextual or re.match(r'(?:\s|[,，。!?？！;；]|$)', raw[b:b + 1]))
                    and float(token['number']) >= 1):
                values.append(float(token['number']))
        elif kind in ('percentage', 'rate') or '.' in token['text']:
            if (kind == 'number' and any(len(parts) > 1 and end < a and raw[end:a].isspace()
                                         for _, end, _, parts in valid)
                    and not re.search(r'隔夜|O/N|\d+\s*(?:[dDmM天日]|个月)|出|借|融入|融出|收', raw)):
                continue
            if not re.match(r'\s*(?:折|天|号|年|日|个月|bp|kw|k|w|e|亿|万|元)', raw[b:b + 10], re.I):
                values.append(float(token['number']))
    if field == 'amount_wan' and include_parts:
        for match in re.finditer(r'(?<![\d.])('+EV_NUMBER+r')(?:\s*[到至-]\s*('+EV_NUMBER+r'))+\s*('+EV_UNIT+r')(?![A-Za-z0-9])',mask_nonfinancial_numbers(raw,'amount_wan'),re.I):
            unit=match[3].lower();nums=re.findall(EV_NUMBER,match[0][:-len(match[3])]);parts=[float(Decimal(n.replace(',',''))*EV_FACTORS[unit]) for n in nums]
            values+=[p for p in parts if p>0.0]
    return values


EV_COLLATERAL_KEYWORDS={
 '二级资本债':r'二永|次永|二级|次级','次级债':r'次级','永续债':r'二永|次永|永续',
 '信用债':r'信用','存单':r'存单|CD','利率债':r'利率债|利率(?!\s*[:：(%（\d])','地方债':r'地方',
 '商业银行金融债':r'商金|商业银行金融债','PPN':r'PPN','国债':r'国债','政策性金融债':r'政策性|政金|国开|农发|口行'}


def verify_repo_source(fields,text):
    text=unicodedata.normalize('NFKC',text);issues=[]
    amounts=numeric_source_values(text,'amount_wan');rates=numeric_source_values(text,'rate_pct')
    for key in ('amount_wan','amount_min_wan','amount_max_wan','min_ticket_wan','rate_pct'):
        value=fields.get(key)
        if value is None:continue
        pool=rates if key=='rate_pct' else amounts
        if isinstance(value,bool) or not isinstance(value,(int,float)) or not any(abs(value-v)<1e-8 for v in pool):issues.append('NUMBER_NOT_IN_SOURCE:'+key)
    for value in fields.get('amount_parts_wan',[]) or []:
        if not any(abs(value-v)<1e-8 for v in amounts):issues.append('NUMBER_NOT_IN_SOURCE:amount_parts_wan')
    spans, invalid = financial_amount_spans(text)
    if invalid and (fields.get('amount_wan') is not None or fields.get('amount_parts_wan')):
        issues.append('AMOUNT_FORMAT_INVALID')
    if len(spans) == 1 and len(spans[0][3]) > 1:
        if fields.get('amount_wan') is not None and fields['amount_wan'] != spans[0][2]:
            issues.append('AMOUNT_PARTS_TOTAL_CONFLICT')
        if fields.get('amount_parts_wan') and fields['amount_parts_wan'] != spans[0][3]:
            issues.append('AMOUNT_PARTS_SOURCE_CONFLICT')
    for keyword in fields.get('collateral_types',[]) or []:
        pattern=EV_COLLATERAL_KEYWORDS.get(keyword,re.escape(keyword))
        if not re.search(pattern,mask_nonfinancial_numbers(text,'rate_pct'),re.I):issues.append('KEYWORD_NOT_IN_SOURCE:collateral_types')
    for condition in fields.get('pricing_conditions',[]) or []:
        if not isinstance(condition,dict):issues.append('PRICING_CONDITION_INVALID');continue
        raw=unicodedata.normalize('NFKC',condition.get('condition_raw') or text)
        if raw not in text:issues.append('CONDITION_TEXT_NOT_IN_SOURCE');continue
        condition_amounts=numeric_source_values(raw,'amount_wan');condition_rates=numeric_source_values(raw,'rate_pct')
        for key in ('amount_lt_wan','amount_lte_wan','amount_gt_wan','amount_gte_wan'):
            value=condition.get(key)
            if value is None:continue
            if not any(abs(value-v)<1e-8 for v in condition_amounts):issues.append('NUMBER_NOT_IN_SOURCE:'+key)
            pattern=r'小于|低于|不到|不足|以下|[<＜]' if key in ('amount_lt_wan','amount_lte_wan') else r'大于|超过|以上|起|至少|不低于|[>＞]'
            if not re.search(pattern,raw):issues.append('CONDITION_RELATION_NOT_IN_SOURCE')
        bp=condition.get('add_bp');bp_supported=False
        if bp is not None:
            values=[]
            for token in tokenize_financial(raw):
                if token['type']=='basis_points':
                    prefix=raw[max(0,token['start']-3):token['start']]
                    values.append(float(token['number'])*(-1 if re.search(r'[-减降下]$',prefix.strip()) else 1))
            bp_supported=any(abs(bp-v)<1e-8 for v in values)
            if not bp_supported:issues.append('NUMBER_NOT_IN_SOURCE:add_bp')
        rate=condition.get('rate_pct')
        if rate is not None and not any(abs(rate-v)<1e-8 for v in condition_rates):
            base=fields.get('rate_pct')
            derived=base is not None and bp_supported and Decimal(str(rate))==Decimal(str(base))+Decimal(str(bp))/100
            if not derived:issues.append('NUMBER_NOT_IN_SOURCE:condition_rate_pct')
        for keyword in condition.get('collateral_types',[]) or []:
            if not re.search(EV_COLLATERAL_KEYWORDS.get(keyword,re.escape(keyword)),raw,re.I):issues.append('KEYWORD_NOT_IN_SOURCE:condition_collateral_types')
    return {'rule_version':SOURCE_RULE_VERSION,'status':'rejected' if issues else 'grounded','issues':list(dict.fromkeys(issues)),
            'basis':'typed_source_tokens_and_deterministic_unit_conversion'}
