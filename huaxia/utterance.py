"""前置分句。输入仅含正文和业务域，输出保持原文坐标，不加载主数据或业务规则。"""
import re


_CV_HOLD = re.compile(r'不(?:用|要|必|再)?(?:修改|更正|改|动|变|撤|换|成|要)|别(?:动|改|撤)|保持(?:原样|不变)|维持原')
_CV_CHANGE = re.compile(r'改(?:为|到|成|下|一下|量|价|户|名|期|清算)?|调(?:整|高|低)|更正|换(?:户|券)|加量|减量|(?:数量|金额|价格|量|价|清算|交割)(?:增加|减少|换成)')
_CV_NEW = re.compile(r'另(?:外)?(?:起|开|一笔|一单|出|收|借|报)|新(?:开|来|增|报)|(?:再|继续)(?:退|出|来|要|拿|收|借|报)|退(?:到|至)?\s*\d+.*出')
_CV_CONDITIONAL = re.compile(
    r'如果|假如|假设|如若|只要|要是|万一|除非|一旦|的话|等.{0,12}(?:确认|同意|批准|通过|审批|回话|通知)|(?:没|未|不)(?:通过|批准|同意)'
    r'|(?:不给|不能|没法|无法)(?:改价?|谈|让步|松口)|(?:改|谈)不(?:了|下来|成)|看着不对'
    r'|(?<![可还])不行(?:\s*[,，；;]|的话|就|(?:直接)?点(?:了|吧|了?吧))'
)
_CV_SCOPE = re.compile(r'除(?:了|去|开)?|以外|之外|其余|剩下(?:的)?都|全部|全都|都(?:改|撤|不|成|明|今)|各(?:改|成|撤)|\ball\b', re.I)
# 只看是否有一个独立的编号或混排词。这里不识别简称或判定买卖方向。
_CV_LABEL = re.compile(r'(?<!\d)\d{6,9}(?!\d)|(?:[A-Za-z]|\d)[\w]{1,30}[\u4e00-\u9fffA-Za-z]\w*')
_CV_OFFER_HEAD = re.compile(r'^(?:bid|ofr|offer|买入|卖出)[ \t]+(?=\S+[ \t]+\S)',re.I)
_CV_PREMODIFIER = re.compile(
    r'(?<![\d.])\d+\.\d+[%％]?(?:行权|到期)?(?P<gap>[ \t]+)(?:bid|ofr|offer)[ \t]+(?=\d{6,9}(?!\d))',re.I)
_CV_TENOR = re.compile(r'隔夜|O/N|(?<!\d)\d+[ \t]*(?:D|M|天|个月|月)',re.I)
_CV_CLAUSE_BREAK = re.compile(
    r'[\r\n；;。]+|[，,、]|(?<=\S)[ \t]+(?=(?:剩下|余下|另外|然后|接着|再退|另开|另起|继续|同时|并且))'
    r'|(?<=[\d万亿wWkKeE%])[ \t]+(?=(?i:bid|ofr|offer|买入|卖出)[ \t]+\S+[ \t]+\S)'
    r'|(?<=[\d万亿wWkKeE%])(?:并且|同时)[ \t]*(?=剩下|余下|再退|另开|另起|继续|借|出|收|(?i:ofr|bid|offer)\s)'
    r'|(?<=[\d万亿wWkKeE%])[ \t]+(?:(?:并且|同时|然后|接着)[ \t]*)?(?=[\u4e00-\u9fffA-Za-z]{2,12}改(?:为|到|成)?[ \t]*\d)'
    r'|(?<=[\d万亿wWkKeE%])[ \t]*(?:(?:并且|同时|然后|接着)[ \t]*)?'
    r'(?=[\u4e00-\u9fffA-Za-z]{2,12}(?:不改|别动|不动|保持原样))'
    r'|(?<=不改|不动|别动|原样)[ \t]*(?:(?:并且|同时|然后|接着)[ \t]*)?'
    r'(?=[\u4e00-\u9fffA-Za-z0-9]{2,18}改(?:为|成|到)?[ \t]*\d)'
    r'|(?<=[\d万亿wWkKeE%])(?=剩下|余下|其余再|再退|另外|另起|另开|然后|接着|继续|'
    r'(?!万元|亿元|千万)[\u4e00-\u9fff]{2,6}(?:不改|别改|改为|改成|改\d|撤掉))')


def _cv_action(text, domain):
    """只给出动词和宾语的类别，具体业务字段、方向和授权仍由领域规则判定。"""
    if _CV_HOLD.search(text) or re.search(r'先不成|暂不成|不成交|别成交|没成交',text):
        return 'hold'
    if re.search(r'撤(?:单|销|掉|回)|作废|取消', text):
        return 'cancel'
    if domain == 'money':
        if re.search(r'验券|对券|兑券|换押|送券|折扣|打折|可押|不通过', text) or (
                '通过' in text and _CV_LABEL.search(text)):
            return 'collateral'
        if re.search(r'^(?:我方|我)?(?:拿|接|来).*\d+(?:\.\d+)?\s*(?:万|亿|kw?|e|w)(?![a-z])',text,re.I):
            return 'take'
    elif re.search(r'卖出方|买入方|出给|卖给|约定号|(?<![a-z])to(?![a-z])',text,re.I):
        return 'ticket'
    if _CV_CHANGE.search(text):
        return 'amend'
    if re.search(r'(?<!不)(?:先成|再成|另成|成交(?!量|价|单|金额|号|明细)|done|tkn|gvn)|(?:给我|我要|我只要|我拿|我点)\s*\d',text,re.I):
        return 'take'
    if _CV_NEW.search(text) or re.search(r'询(?:价|盘|一下)|有(?:没有|吗)|要吗',text):
        return 'inquiry'
    if domain == 'money' and _CV_TENOR.search(text) and re.search(r'出|借|收|融|[.%％]', text):
        return 'quote'
    if domain == 'spot' and re.search(r'\d',text) and re.search(
            r'bid|ofr|offer|收|出|买|卖|净价|全价|行权|到期|\d\.\d+.*[/／]',text,re.I):
        return 'quote'
    if re.fullmatch(
            r'(?:好[的滴嘞哒呀吧]?|可以(?:的)?|行[的吧]?|收到|没问题|嗯+|欧克|'
            r'(?<![A-Za-z0-9])(?:ok+(?:de|la|ay|a|的|啦)?|hao(?:de|d|le|da|ba|ya)?|ouke|'
            r'xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|1{1,6})(?![A-Za-z0-9]))[！!？?~～。.]*',
            text, re.I):
        return 'ack'
    return 'other'


def _cv_pieces(raw):
    """保持原始坐标。括号内分隔符、千分位、十进制、期限以及引用中的数字不能截断。"""
    start = 0
    depth = 0
    scanned = 0
    for token in _CV_CLAUSE_BREAK.finditer(raw):
        cut = token.start()
        for ch in raw[scanned:cut]:
            if ch in '（(【[《「“':
                depth += 1
            elif ch in '）)】]》」”':
                depth = max(0,depth-1)
        scanned = cut
        if depth and not re.search(r'[\r\n]',token[0]):
            continue
        if token[0] in (',','，') and cut and raw[cut-1].isdigit() and re.match(r'\d{3}(?!\d)',raw[cut+1:cut+5]):
            continue
        depth = 0
        if cut > start and raw[start:cut].strip():
            yield start,cut
        start = token.end()
    if raw[start:].strip():
        yield start,len(raw)



# 这里只判断宾语是否重复、并列谓语是否独立，不把名词对齐到证券、账户或方向。
_CV_NAMED_EDIT = re.compile(
    r'([\u4e00-\u9fffA-Za-z0-9]{2,30}?)(?:不改|别动|不动|保持原样|'
    r'改(?:为|成|到)?\s*\d[\d.,，]*(?:万元?|亿元?|kw?|w|e)?)', re.I)
_CV_FIELD = re.compile(r'(?:成交)?(?:金额|数量|价格|收益率|净价|全价|清算|交割|面值|面额|产品|户名|方向|利率|量|价)')
_CV_SINGLE_FIELD_EDIT = re.compile(
    r'^(?:请|麻烦|帮我|把|将)?'
    r'(?:(?:本方|我方|我司|本司|对方|对手方?|交易对手方?|你方|贵方|买方|买入方|卖方|卖出方)?(?:产品(?:户|账户)?|账户|户名|户|机构)'
    r'|(?:成交)?(?:清算|交割|结算|数量|量|面额|面值|金额|净价|全价|价格|价|收益率|利率|方向|行权|到期|债券|券码|标的|简称|对手机构|交易机构)'
    r'|(?:改|修改|更改|变更|调整|更正|换)(?:清算|交割|结算|数量|量|面额|面值|金额|净价|全价|价格|价|收益率|方向|行权|到期|户名?|产品|债券|券码|标的|简称|机构))'
)
_CV_SHARED = re.compile(r'除|所有|全部|其余|各|非|都|一共|合计|约定|第.{1,3}笔|全体|\ball\b',re.I)
_CV_RECEIPT = re.compile(r'卖出方|买入方|出给|卖给|约定号|(?<![a-z])to(?![a-z])',re.I)
_CV_TABLE = re.compile(r'中债|中证|估值|行权/到期|评级|成交时间|交易方向|交易明细|成交回报')
_CV_NEW_VERB = re.compile(r'(?:再|继续|另起|另开|先)(?:退|出|收|成|要|点|买|卖)|退\d{2,4}再出|改(?:成|至|到|为)?\s*(?:[\d明今]|产品|户|清算|量)|^(?:给我|给你|成交|拿|要|点)\s*\d',re.I)
_CV_PAYEE = re.compile(r'(?:发给|发到|发(?!行|票|布|单号)|给)\s*(?:账户|户名)?[：:]?\s*[^\s，,。；;：:]{2,60}')
_CV_ACCOUNT = re.compile(r'^\s*[\w（）()—－-]{2,48}?[ \t]*(?=借出|出借|借|出|融入|融出)')
_CV_LOAN_VERB = re.compile(r'借出|出借|融出|融入|借|出|收')
_CV_STANDALONE_MODIFIER = re.compile(r'(?<![\d.])\d+\.\d+[%％]?(?=[ \t,，]|$)')


def _cv_complete_instruction(text):
    # 户名和收款人中的序号不参与分句。带单位的数词只算一个成分，小数点不能使它变成两个。
    subject = _CV_ACCOUNT.match(text)
    if not subject or re.search(r'不|别|否|未|没',text):
        return False
    recipient = _CV_PAYEE.search(text, subject.end())
    if not recipient:
        return False
    predicate = text[subject.end():recipient.start()]
    return bool(_CV_TENOR.search(predicate) and _CV_STANDALONE_MODIFIER.search(predicate)
                and re.search(r'\d\s*(?:万|亿|kw?|e|w)(?![a-z])',predicate,re.I))


def _cv_shared_list(raw, units):
    """并列价目、带条件档位和同一分配的各行共享表头，不把附属行发成新指令。"""
    actions = {u['action'] for u in units}
    texts = [u['text'] for u in units]
    # 只有谓语或期限的引导句缺宾语，后文给出它的数量、清单或排除条件。
    if units[0]['action']=='inquiry' and not re.search(r'\d',_CV_TENOR.sub('',texts[0])):
        if units[1]['action']=='hold' or (_CV_TENOR.search(texts[0])
                and all(not _CV_TENOR.search(t) for t in texts[1:])):
            return True
    if actions <= {'amend','hold'} and re.search(r'昨天|昨日|上周|前天|前日|上个交易日|上一交易日', raw):
        return True
    if re.search(r'另(?:外)?(?:起|开)|新开|另一笔|再来一笔|另借|另出|再借|再出|继续出|继续借',raw):
        return False
    if actions <= {'collateral','ticket','other'}:
        return True
    if actions == {'quote','collateral'} and units[-1]['action']=='collateral':
        if len(_CV_PAYEE.findall(raw)) >= 2:
            return True
        return not re.search(r'通过|不收|拒绝|可押|折扣|打折|券码|代码|清单|\d{6,12}',texts[-1])
    if not actions <= {'inquiry','quote'}:
        return False
    if re.match(
        r'^\s*[\u4e00-\u9fff\d \t]{0,12}?(?<!第)(?:\d{1,2}|[一二两三四五六七八九十]{1,3})\s*笔'
        r'[\u4e00-\u9fff \t]{0,10}[:：]',
        texts[0],
    ):
        return True
    if len(re.findall(r'发给\s*(?:账户|户名)?[：:]?\s*[^\s，,。；;：:]{2,60}', raw)) >= 2 and '\n' in raw:
        return True
    if all(_CV_ACCOUNT.match(t) for t in texts):
        return not all(_cv_complete_instruction(t) for t in texts)
    if len(_CV_PAYEE.findall(raw)) >= 2 and '\n' in raw:
        return True
    if len(_CV_TENOR.findall(raw)) > 1:
        if re.search(r'起量|起订|正常量|常规量|单笔|押券|评级|整量', raw):
            return True
        # 并列完整谓语可独立处理。共用一个报价或无独立修饰的期限列表保留表头。
        if re.search(r'同时|并且|然后|接着',raw):
            return False
        if not all(re.search(r'\d\s*(?:亿元?|万元?|kw?|e|w)(?![a-z])',t,re.I) for t in texts):
            return True
        return not all(_CV_LOAN_VERB.search(t) and re.search(r'\d[.％%]',t) for t in texts)
    return False


def _cv_bind_fragments(raw, domain, units, unit):
    """合并共享修饰语与文书附属行。并列子项保留原文跨度供组内逐项核验。"""
    def bundle():
        return [dict(unit(0,len(raw)),members=units)]
    actions = {u['action'] for u in units}
    hard = bool(re.search(r'[\r\n。；;]',raw))
    if actions <= {'amend','hold','cancel'} and actions != {'hold'}:
        glued = any(a['end'] == b['start'] for a, b in zip(units, units[1:]))
        if (domain == 'money' and actions == {'amend'} and not hard
                and (re.search(r'[,，、]', raw) or glued)
                and not re.search(r'同时|并且|然后|接着', raw)):
            return bundle()
        subjects = [_CV_NAMED_EDIT.fullmatch(u['text']) for u in units]
        named = all(subjects) and not any(_CV_FIELD.fullmatch(m[1]) for m in subjects)
        all_vol_edits = all(
            re.fullmatch(r'(?:数量|金额|面额|量)改(?:为|到|成)?\s*\d[\d.,，]*(?:万|亿|kw?|w|e)?', u['text'], re.I)
            for u in units
        )
        if (domain == 'spot' and actions == {'amend'} and not named
                and not all_vol_edits
                and not any(u.get('sequential') for u in units)
                and all(_CV_SINGLE_FIELD_EDIT.match(u['text']) and not _CV_LABEL.search(u['text'][:8]) for u in units)):
            return bundle()
        # “其他不变”约束同一提案，不可单独变成最后一次发言并遮掉下一轮确认目标。
        if actions=={'amend','hold'} and not named and any(
                u['action']=='hold' and not re.search(r'\d',u['text']) for u in units):
            return bundle()
        if _CV_SHARED.search(raw) or (not hard and not named and not all_vol_edits):
            return bundle()
        if named:
            for u, match in zip(units, subjects):
                u['subject_text'] = match[1]
    if domain=='money':
        return bundle() if _cv_shared_list(raw,units) else units
    if (units[0]['action']=='quote' and all(u['action']=='amend' for u in units[1:])
            and _CV_DOC_MARK.search(units[0]['text']) and _CV_DOC_MARK.search(units[1]['text'])
            and not any(u.get('sequential') for u in units)):
        # 同文直接重述完整标的再改价量。保留两个原文范围，统一核验标的一致性后才允许写入。
        return bundle()
    if actions == {'quote'}:
        if all(_CV_OFFER_HEAD.match(t['text']) and not _CV_TABLE.search(t['text']) for t in units):
            seen_by_side = {'bid': set(), 'ofr': set()}
            same_bond_same_side = False
            for t in units:
                head = _CV_OFFER_HEAD.match(t['text'])[0].strip().lower()
                side = 'ofr' if head in ('ofr', 'offer', '卖出') else 'bid'
                labels = {m.group(0).upper() for m in _CV_LABEL.finditer(t['text'])}
                if labels & seen_by_side[side]:
                    same_bond_same_side = True
                    break
                seen_by_side[side].update(labels)
            if not same_bond_same_side:
                return units
        return bundle()
    if len(units)==2:
        first, second = units
        if first['action']=='quote' and re.fullmatch(r'(?:同券|这只|这笔|同一只)?(?:另问|另报|另起一笔|再报一笔|另算一笔)',second['text']):
            return bundle()
        # 无独立宾语的口头确认与此前的修改/报价/询价共用要素，先整体核验，不能先提交半句。
        if (not hard and first['action'] in ('quote', 'inquiry', 'amend') and second['action'] == 'take'
                and not re.search(r'\d|再|另|先|继续|改|换|撤|退|借|出|收|买|卖', second['text'])):
            return bundle()
        if re.match(r'第.{1,3}(?:笔|条|单|只|张)',raw.strip()) and re.search(r'(?:补充?|加上)\s*约定号',first['text']):
            return bundle()
    return units


def _cv_speech(raw, domain):
    """按原文中的谓语、对象、条件和并列关系定位独立语句。"""
    def unit(a,b):
        while a < b and raw[a].isspace():
            a += 1
        while b > a and raw[b-1].isspace():
            b -= 1
        text = raw[a:b]
        return dict(start=a,end=b,text=text,action=_cv_action(text,domain),uses_reference=True)
    whole = [unit(0,len(raw))]
    if (not raw or len(raw)>32000 or not _CV_CLAUSE_BREAK.search(raw)
            or re.search(r'\[withdraw msg\]|\[/pic/',raw,re.I)):
        return whole
    units = []
    for left,right in _cv_pieces(raw):
        sequential = False
        if units:
            # 连接词只参与定位，后续逐句解析不再删词或改原文。
            join = re.match(r'[ \t]*(?:然后|接着|并且|同时)[ \t]*', raw[left:right])
            if join and left+join.end()<right:
                left += join.end()
            sequential = bool(re.search(r'然后|接着',raw[units[-1]['end']:left]))
        row = unit(left,right)
        if sequential:
            row['sequential'] = True
        if not units:
            units.append(row)
            continue
        prior = units[-1]
        old = prior['text']
        new = row['text']
        gap = raw[prior['end']:row['start']]
        hard = bool(re.search(r'[\r\n。;；]',gap))
        prev, action = prior['action'], row['action']
        boundary = prev not in ('other','ack') and action not in ('other','ack')
        if (prev in ('other','ack') and action in ('inquiry','quote') and
                (hard or _CV_NEW.search(new)) and re.fullmatch(
                    r'(?:好(?:的|滴|嘞|哒|呀|吧)?|收到|行[的吧]?|可以|嗯+|'
                    r'(?<![A-Za-z0-9])(?:ok+(?:de|la|ay|a)?|hao(?:de|d|le|da|ba|ya)?|ouke|'
                    r'xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|1{1,6})(?![A-Za-z0-9])|'
                    r'我(?:去|再)?(?:问问|看看|确认一下)|等一下|稍等)[哈啊吧啦!！~～。.]*',
                    old, re.I)):
            boundary = True
        if (prev == 'ack' and re.fullmatch(r'1{1,6}[？?!！~～。.]*', old)
                and action in ('inquiry', 'quote', 'amend', 'take', 'cancel', 'collateral', 'ticket')):
            boundary = True
        if _CV_CONDITIONAL.search(old) and (
                not hard or action == 'take'
                or (re.search(r'[；;]', gap) and not _CV_NEW.search(new) and not _CV_LABEL.search(new))):
            boundary = False
        if _CV_SCOPE.search(old+new) and (prev in ('hold','amend','cancel') or action=='hold') and not hard:
            boundary = False
        if action=='ticket' and prev=='ticket':
            boundary = False
        if prev=='quote' and action=='ticket' and (not hard or new.startswith(('卖出方','买入方','约定号'))):
            boundary = False
        if prev=='ticket' and action=='quote' and not (hard or _CV_NEW.search(new)):
            boundary = False
        if prev in ('ticket','quote') and action in ('quote','ticket') and hard and domain=='spot':
            if prev==action or (action=='quote' and not _CV_LABEL.search(new)):
                boundary = False
        if prev=='quote' and action=='quote':
            if domain=='money':
                boundary = bool((hard or re.search(r'同时|并且|然后|接着',gap))
                                and all(_CV_TENOR.search(t) and _CV_LOAN_VERB.search(t) for t in (old,new)))
            else:
                boundary = all(_CV_LABEL.search(t) and re.search(r'bid|ofr|offer|买入|卖出',t,re.I)
                               for t in (old,new))
        if prev=='inquiry' and action=='quote' and not hard and not _CV_NEW.search(new):
            boundary = False
        if prev=='collateral' and action in ('collateral','hold'):
            boundary = False
        if domain=='money' and (prev=='collateral' or action=='collateral'):
            boundary = (prev=='collateral' and action in ('inquiry','quote') and _CV_TENOR.search(new)
                        and re.search(r'借|出|融入|融出',new)) or (action=='collateral' and prev in ('inquiry','quote','take')
                        and _CV_TENOR.search(old) and re.search(r'验券|送券|对券|兑券',new))
        if action=='hold' and not hard and not re.search(r'不改|别动|不动|不变|保持原样',new):
            boundary = False
        if prev=='hold' and not (hard or re.search(r'不改|不动|不变|别动|保持原样',old)):
            boundary = False
        if hard and _CV_CONDITIONAL.match(new) and prev not in ('ack','other'):
            boundary = True
        # 逗号/顿号相连的尾随无要素成交词（如“出隔夜1000万，利率1.63，成交”）与前句共用交易要素，不拆成孤立 take。
        if (not hard and prev in ('quote', 'inquiry', 'amend') and action == 'take'
                and not re.search(r'\d|再|另|先|继续|改|换|撤|退|借|出|收|买|卖', new)):
            boundary = False
        if not boundary:
            units[-1] = unit(prior['start'], row['end'])
        else:
            units.append(row)
    if len(units) < 2:
        return whole
    units = _cv_bind_fragments(raw, domain, units, unit)
    for part in units[1:]:
        part['uses_reference'] = not bool(part.get('sequential') or _CV_NEW.search(part['text']) or re.search(
            r'^(?:这笔|这只|这个|刚才这笔|上面这笔|上笔|接着|然后|剩下|余下)',part['text']))
    return units


# 本层只读版式。完整性、否定、主体、成交资格、券名和方向仍由下游针对整块判断。
_CV_DOC_EDGE = re.compile(
    r'[\r\n；;。]+|(?<=\d)(?=[\u4e00-\u9fff]{2,8}改(?:成|为)?\d+(?:万|亿|k)?[\u4e00-\u9fff]{2,8}不改)'
    r'|[，,](?=[ \t]*(?:然后|接着|再退|剩下|另起|另外|再来|再出|再要|先成交|'
    r'(?:量|金额|清算|价格|户名|产品户)?改(?:到|为|成)?\s*\d|(?:bid|ofr|offer)\s+))',re.I)
_CV_DOC_MARK = re.compile(r'(?<!\d)(?:\d{6,9}(?:\.[A-Za-z]{2})?(?!\d)|\d{2}[\u4e00-\u9fff]{1,22}[A-Za-z0-9])')
_CV_DOC_PRICE = re.compile(r'(?:\d+(?:\.\d+)?[%％*]*|[-—─]+)\s*[/／]\s*(?:\d+(?:\.\d+)?|[-—─]+)')
_CV_DOC_META = re.compile(r'昨日中债|中债(?:估值)?|中证(?:估值)?|行权/到期|评级|发行规模|债券余额|票面利率|主/债|(?:\d{1,2}:){2}\d{2}')
_CV_DOC_HEAD = re.compile(r'(?:债券|证券|券码)?代码.*(?:简称|名称).*(?:买量|卖量|报价|收益率|买价|卖价|bid|ofr|offer)',re.I)
_CV_DOC_TITLE = re.compile(r'单券汇总|(?:以下|今日|今天的?|本次)(?:的)?(?:交易|成交)|交易明细|成交明细|(?:首次|二次)?成交确认|确认成交|成交回报|正式成交')
_CV_DOC_LEG = re.compile(r'^(?:[【\[]?(?:卖出方|买入方|卖方|买方|清算(?:日期|速度)?|交割(?:日|日期)?|约定号|交易对手|询价留痕|QT号|产品户?|本方产品|对方产品)[】\]]?\s*[:：]|(?:卖出方|买入方|约定号|询价留痕)\s*(?:【|\d))')
_CV_DOC_BLOCK = re.compile(r'仅供参考|未成交|不成交|没成交|不算成交|暂缓|撤回|撤销|作废|不是成交|待确认|拟成交|预成交|模拟交易|意向单|报价参考|(?:是否|能否|可以|可否).{0,8}成交|成交.{0,6}[?？]')
_CV_DOC_HELP = re.compile(r'补(?:充|全)?(?:交易)?要素|补要素|补充[^\n]{0,12}要素')
_CV_TRANSCRIPT = re.compile(r'^\s*[（(]?\d{1,3}\s*(?:本方|我方|对方|经纪商)?[)）][:：]?')
_CV_DOC_ORAL = re.compile(
    r'改(?:成|到|为)?\s*\d|不改|别动|不动|撤单|另开|再退|继续出|退\d+再出|另起|先成|再成|'
    r'^(?:先|再)?(?:成交|来|拿|要|给我|我点|收|卖|买|出)\s*\d|^(?:我|你|老板|麻烦).{0,8}(?:问问|看看|谈谈)|'
    r'^(?:然后|接着)|^(?:都|全|all|除).{0,8}(?:明天|改|撤|成)|(?:清算|交割|产品|户名|数量|价格)改|'
    r'^(?:不要成交|不成交|别成交|撤单|未成交)\s*$',re.I)
_CV_DOC_BOOK_HEAD = re.compile(r'^(?:今日(?:二级)?\s*)?(?:请示\s*)?(?:ofr|offer|bid|双边|行情|报价表)\s*[*~:：]*$',re.I)
_CV_DOC_SIDE = re.compile(r'(?<![a-z])(?:ofr|offer|bid)(?![a-z])',re.I)
_CV_DOC_ROBOT = re.compile(r'债券代码\s*[:：].*债券名称\s*[:：].*(?:交易方向\s*[:：]|DONE)',re.I)


# 成交单附列的逐户数量是本单的分配，不能把产品期号、经办人或席位编号送入议价。
_TICKET_ALLOCATION_LINE = re.compile(
    r'(?P<account>[\u4e00-\u9fffA-Za-z][\u4e00-\u9fffA-Za-z0-9 ()（）·_\-]{0,76}?'
    r'(?:\d+|[一二三四五六七八九十百]+)[号期]'
    r'(?:[A-Za-z](?:类)?|[ \t]*[（(][^()（）\n]{1,20}[）)]){0,2})[\s,，、:：;；]*'
    r'(?P<amount>(?:\d{1,3}(?:,\d{3})+|\d{1,12})(?:\.\d{1,8})?\s*(?:kw|k|w|ed|e|亿元|亿|万元|万|千万))', re.I,
)
_TICKET_NON_ACCOUNT = re.compile(
    r'联系人|交易员|留痕|电话|席位|编号|部门|约定|代码|报价|净价|全价|成交|估值|改为|不要|'
    r'如果|假如|(?:QT|bid|ofr|offer)\s*\d', re.I,
)
_TICKET_ALLOCATION_HEADING = re.compile(
    r'(?:以下为|以下是)?(?P<party>本方|我方|我司|本司|对手方?|对方|买入?方|卖出?方)?(?:的)?'
    r'(?:产品(?:户|账户)?|账户|分户|户名)?(?:分配|分户|分仓|拆分|明细)(?:情况|明细|如下)?\s*[:：]?',
)


def _cv_block_type(line, previous, next_line):
    """区分正文、栏目和名单，不读取业务解析器的成单结果。"""
    if previous=='ticket' and (_TICKET_ALLOCATION_HEADING.fullmatch(line) or (
            not _TICKET_NON_ACCOUNT.search(line) and _TICKET_ALLOCATION_LINE.search(line)
            and not _TICKET_ALLOCATION_LINE.sub('',line).strip(' \t*＊、,，;；/。'))):
        return 'ticket'
    if _CV_DOC_ROBOT.search(line):
        return 'ticket'
    if previous == 'ticket' and _CV_DOC_LEG.match(line):
        return 'ticket'
    if previous == 'ticket' and re.search(r'出给|卖给|买自|\s+to\s+',line,re.I):
        return 'ticket'
    if re.match(r'^(?:约定号|成交编号)\s*[【\[(]?\w{1,24}.*改',line):
        return None
    numbered = bool(_CV_DOC_MARK.search(line))
    if numbered and (_CV_RECEIPT.search(line) or re.search(r'买自|出[（(]给[）)]',line)
                     or _CV_DOC_LEG.match(next_line) or _CV_RECEIPT.search(next_line) and not _CV_DOC_MARK.search(next_line)):
        return 'ticket'
    if _CV_DOC_HEAD.search(line):
        return 'quote'
    if _CV_PREMODIFIER.search(line) and numbered:
        return 'quote'
    if numbered and (_CV_DOC_PRICE.search(line) or _CV_DOC_META.search(line)
                     or (_CV_DOC_META.search(next_line) or _CV_DOC_PRICE.search(next_line))
                     and not _CV_DOC_MARK.search(next_line) and not _CV_OFFER_HEAD.match(line)):
        return 'quote'
    if numbered and re.search(r'[(（]休\d+[）)]|(?<![A-Za-z])(?:AAA|AA|BBB)[+-]?(?![A-Za-z])',line):
        return 'quote'
    if len(_CV_DOC_MARK.findall(line)) >= 3 and len(re.findall(r'\d\.\d',line))>=2:
        return 'quote'
    if previous=='quote' and (_CV_DOC_PRICE.search(line) or _CV_DOC_META.search(line)) and not _CV_DOC_ORAL.search(line):
        return 'quote'
    if numbered and previous in ('quote','summary') and not _CV_NEW_VERB.search(line):
        if previous=='summary':
            return 'ticket'
        if '\t' in line or re.search(r'^\s*(?:\d+[.)、]\s*)?\d{6,9}\b',line):
            return 'quote'
    return None


def _cv_spot_blocks(raw):
    """提取连续行情表、确认单和票据区间。组内行、行号与附属文字保持原样。"""
    if not raw or not re.search(r'\d',raw):
        return []
    lines = []
    left = depth = scanned = 0
    for match in _CV_DOC_EDGE.finditer(raw):
        for ch in raw[scanned:match.start()]:
            if ch in '（(【[《「“':
                depth += 1
            elif ch in '）)】]》」”':
                depth = max(0,depth-1)
        scanned = match.end()
        if depth and not re.search(r'[\r\n]',match[0]):
            continue
        depth = 0
        if raw[left:match.start()].strip():
            lines.append((left,match.start()))
        left = match.end()
    if raw[left:].strip():
        lines.append((left,len(raw)))
    texts = [raw[a:b].strip() for a,b in lines]
    kinds = []
    summary = False
    for i,line in enumerate(texts):
        prev = kinds[-1] if i else None
        nxt = texts[i+1] if i+1<len(lines) else ''
        if '单券汇总' in line:
            summary = True
            kind = 'ticket'
        else:
            kind = _cv_block_type(line,'summary' if summary else prev,nxt)
            if kind!='ticket':
                summary = False
        if kind is None and _CV_DOC_BOOK_HEAD.fullmatch(line) and _CV_DOC_MARK.search(nxt):
            kind = 'quote'
        kinds.append(kind)
    # 同列连续排版。首词直接 bid/ofr 的定向指令不靠行数变成行情表。
    columns = []
    for i,line in enumerate(texts+['']):
        if (line and kinds[i] != 'ticket' and not _CV_DOC_ORAL.search(line)
                and _CV_DOC_MARK.search(line) and re.search(r'\d\.\d',line)
                and (_CV_DOC_SIDE.search(line) and not _CV_OFFER_HEAD.match(line)
                     or re.match(r'^[\d.]+[DY](?:[+\d.YDN]*)\s+',line,re.I))):
            columns.append(i)
        else:
            if len(columns)>=2:
                for n in columns:
                    kinds[n]='quote'
            columns=[]
    # 编号的聊天留痕是回单证据。原始提问、否定和重复抄录都必须交由同一次核对。
    # 结构内的聊天记录不能脱离原说话人，作为本次用户的独立委托执行。
    numbered = [_CV_TRANSCRIPT.match(t) for t in texts]
    transcript = (kinds.count('quote') and kinds.count('ticket') and any(numbered)
                  and any(re.search(r'(?:本方|我方|对方|经纪商)\s*[)）:：]|联系人|联系方式|联系电话',t) for t in texts))
    if transcript and not all(numbered) and not any(_CV_DOC_ORAL.search(t) and not numbered[i]
                                                    for i,t in enumerate(texts)):
        return [dict(start=0,end=len(raw),action='quote',document_rows=[],transcript=True)]
    # 编号价目后的逐笔短价对话须逐句保留，不能被后面的确认单向前吞掉。
    quoted = set()
    if 'ticket' in kinds and 'quote' in kinds:
        for i,line in enumerate(texts):
            if (numbered[i] and not kinds[i] and _CV_DOC_MARK.search(line)
                    and _CV_DOC_SIDE.search(line) and not _CV_RECEIPT.search(line)):
                quoted.add(i)
            # 编号议价中的承接词修饰上一档，不能被后方的回执倒吸。
            if (i-1 in quoted and numbered[i] and not kinds[i] and
                    re.search(r'点|拿|要|接|给|收|出|买|卖|tkn|gvn',line,re.I)
                    and not re.search(r'成交|done|要素',line,re.I)):
                quoted.add(i)
    # 向前收拢标题和否定条件，不能让备注或表头中的“成交”单独执行。
    for i in range(len(lines)-2,-1,-1):
        if kinds[i] or not kinds[i+1]:
            continue
        text = texts[i]
        if _CV_DOC_ORAL.search(text) and not _CV_DOC_BLOCK.search(text):
            continue
        if (_CV_DOC_BLOCK.search(text) or _CV_CONDITIONAL.search(text)
                or kinds[i+1]=='ticket' and _CV_DOC_TITLE.search(text)
                or kinds[i+1]=='quote' and _CV_DOC_BOOK_HEAD.fullmatch(text)):
            kinds[i] = kinds[i+1]
    if not any(kinds):
        return []
    # 编号复述和回单提示同属原单，仅由单据处理器核对，不把回放中的“成交”另作指令。
    for i in range(len(lines)-2,-1,-1):
        if i not in quoted and kinds[i] is None and kinds[i+1]=='ticket' and (_CV_TRANSCRIPT.match(texts[i])
                or _CV_DOC_HELP.search(texts[i])):
            kinds[i]='ticket'
    # 表头、栏目、脚注及无独立动作的续行共用原结构。右侧另起指令才结束本块。
    for i, line in enumerate(texts):
        if (i and kinds[i-1]=='quote' and not kinds[i] and _CV_DOC_SIDE.search(line) and _CV_CHANGE.search(line)
                and not _CV_DOC_MARK.search(line) and re.search(r'\d+\.\d+[%％]?\s*$',line)
                and not (_CV_NEW.search(line) or _CV_CONDITIONAL.search(line) or _CV_DOC_BLOCK.search(line))):
            # 前一行可以是盘口附注。未出现新对象的单侧改价仍属于该表。
            kinds[i] = 'quote'
        if kinds[i] or i in quoted or _CV_DOC_ORAL.search(line) or _CV_OFFER_HEAD.match(line):
            continue
        if i and kinds[i-1] and not (_CV_DOC_BLOCK.search(line) or _CV_CONDITIONAL.search(line)):
            kinds[i]=kinds[i-1]
    for i in range(len(lines)-2,-1,-1):
        if i not in quoted and kinds[i] is None and kinds[i+1] and not (
                _CV_DOC_ORAL.search(texts[i]) or _CV_OFFER_HEAD.match(texts[i])):
            kinds[i] = kinds[i+1]
    spans = []
    for (start,end),kind,line in zip(lines,kinds,texts):
        if not kind:
            continue
        guarded = kind=='ticket' and bool(_CV_DOC_BLOCK.search(line) or _CV_CONDITIONAL.search(line))
        if (spans and spans[-1]['action']==kind and not raw[spans[-1]['end']:start].strip(' \t\r\n；;。')
                and not (guarded and spans[-1]['document_rows'])
                and not (spans[-1].get('restricted') and _CV_DOC_TITLE.search(line) and not guarded)):
            block = spans[-1]
            block['end'] = end
        else:
            block = dict(start=start,end=end,action=kind,document_rows=[])
            spans.append(block)
        if guarded:
            block['restricted']=True
        rows = block['document_rows']
        if kind=='ticket' and (_CV_DOC_MARK.search(line) or _CV_DOC_ROBOT.search(line)) and not _CV_DOC_LEG.match(line):
            rows.append(dict(start=start,end=end))
        elif rows and (_CV_DOC_LEG.match(line) or _CV_RECEIPT.search(line)):
            rows[-1]['end']=end
    return spans


def spot_document_spans(raw):
    return [(x['start'],x['end'],x['action']) for x in _cv_spot_blocks(raw)]


# 资金制式表单。只使用原文布局和字段标签。
_MD_BREAK = re.compile(
    r'[\r\n；;。]+|(?<![，, \t])[，, \t]+(?=(?:另(?:外)?(?:开|起|报|借|出|一笔)|再(?:借|来|要|出|拿|报)|'
    r'继续|然后|接着|同时|并且|给我|我(?:要|拿|来|借|接)|改(?:为|成|量|价|户|到)|'
    r'(?:金额|利率|数量|期限|户名)(?:不改|改|调整)|撤单|取消|好的?|谢谢|收到|稍等|如果|要是|别改|不要))'
)
_MD_LEAD = re.compile(r'^(?:【(?:国利|国际|中诚|信唐|上田八木|上田|利顺|平安)】|'
                      r'(?:国利|国际|中诚|信唐|上田八木|上田|利顺|平安)(?=\s|\d+[)）]))?\s*(?:\d+[)）]\s*)?')
_MD_TENOR = re.compile(r'隔夜|O/N|(?<![a-z])ON(?![a-z])|(?<![.\d])\d{1,3}\s*(?:天|日|个月|月|[DM])', re.I)
_MD_AMOUNT = re.compile(r'\d\s*(?:亿元?|万元?|kw?|w|e)(?![a-z])', re.I)
_MD_AMOUNT_TOKEN = re.compile(r'(?<![\d.])\d+(?:\.\d+)?\s*(?:亿元?|万元?|kw?|e|w)(?![a-z])', re.I)
_MD_PRICE = re.compile(r'(?<![.\d])\d{1,2}(?:\.\d{1,6}\s*[%％]?|\s*[%％])(?![\d.万亿])')
_MD_SIDE = re.compile(r'借出|出借|融出|融入|正回购|逆回购|出|借')
_MD_BOARD = re.compile(r'^(?:【|\[)?(?:今日|当日)?(?:资金|回购|质押式回购)?(?:行情表?|价目表|报价表?|价格表|'
                       r'资金价|利率表?|参考价|指导价|成本价)(?:】|\])?(?:[：:\s]|$)|^期限[\s|,，]+(?:方向|利率|价格|金额)')
_MD_TIER = re.compile(r'单笔|起量|起订|起点|正常量?|普通量?|常规量?|最低|以上|以下|评级|押券|利率债|信用债|AAA?')
_MD_TICKET = re.compile(r'^(?:【|\[)?(?:资金|质押式回购|回购)?(?:成交(?:回报|确认单|确认书|回单|单|要素)|'
                        r'要素单|交易回单|确认单|回单|回执|分户(?:清单|明细)?|拆分明细)(?:】|\])?(?:[：:\s]|$)')
_MD_FIELD = re.compile(r'((?:本方|我方|对方|对手方?|借入|借出|融入|融出|出资|借款)(?:账户|帐户|户名|户|交易员|机构)|'
                       r'(?:交易|资金|回购|成交)?(?:方向|期限|利率|金额|本金|交易员|清算日|结算日|到期日|首期结算日|编号|单号))\s*[:：=]')
_MD_PAYEE = re.compile(r'发(?:给|到)?(?:\s*(?:账户|户名))?(?:\s*[：:])?\s*[\w（(【][^\s，,。；;：:]{1,60}')
_MD_CHECK = re.compile(r'^(?:【|\[)?(?:请|麻烦|帮忙)?(?:验券|对券|兑券|送券|押券清单|质押券清单|债券清单)(?:清单|结果|明细|表)?'
                       r'(?:】|\])?(?:[：:\s]|(?=\d)|$)|债券代码|证券代码|券码[\s|,，]')
_MD_CODE = re.compile(r'(?<![\d.])\d{6,12}(?:\.(?:IB|SH|SZ|BJ))?(?![\d.])', re.I)
_MD_VERDICT = re.compile(r'通过|合格|可押|可质押|没过|打折|折扣|折算')
_MD_CAPTION = re.compile(r'(?=[^\d?？]{1,48}$)(?=.*[券押质债])(?=.*(?:清单|列表|明细|批次|如下|以下|代码表))')
_MD_ACCEPT = re.compile(
    r'(?:好的?|ok+|可以|没问题|收到|行|确认|同意|接受)?[，,、。！!\s]*(?:确认)?(?:成交|done|已成)'
    r'(?:了|确认)?[。！!~～\s]*',re.I)
_MD_COUNT_PREFIX = re.compile(
    r'^(?:(?:共|一共|总共|合计)\s*)?(?<!第)(?:\d{1,2}|[一二两三四五六七八九十]{1,3})\s*笔'
    r'(?:资金|回购|交易|询价|出|借|融入|融出)?\s*[：:]\s*'
)
_MD_TALK = re.compile(r'如果|假如|要是|是否|可以吗|[?？]|撤销|取消|改为|改成|不改|不要|别动|另(?:开|起|借|出|报)|'
                      r'继续|(?:再|另外)(?:出|借|报|拿|来)|先成|收到了?|好的|谢谢')


def _md_lines(raw):
    start = 0
    for mark in _MD_BREAK.finditer(raw):
        end = mark.start()
        if raw[start:end].strip():
            yield start, end
        start = mark.end()
    if raw[start:].strip():
        yield start, len(raw)


def _md_layout(text):
    """区分行的类别和证据。一个普通的口头单档本身不能启动表格。"""
    line = _MD_LEAD.sub('', text, count=1).strip()
    if not line or _MD_TALK.search(line):
        return '', ''
    has_code = _MD_CODE.search(line)
    if (_MD_CHECK.search(line) or has_code and _MD_VERDICT.search(line)
            or _MD_CAPTION.match(line) and not re.search(r'若|不要|不收|未|拒绝|别|暂|取消|另|改',line)):
        return 'collateral', 'header' if not has_code else 'row'
    if has_code and re.match(r'^[|\s]*\d{6,12}(?:\.|\s|[|,，]|$)', line):
        return 'collateral', 'code'
    if _MD_TICKET.match(line):
        return 'ticket', 'header'
    labels = set(_MD_FIELD.findall(line))
    if labels and _MD_FIELD.match(line):
        return 'ticket', labels
    if _MD_BOARD.match(line):
        return 'quote', 'header'
    terms = _MD_TENOR.findall(line)
    qty = _MD_AMOUNT.search(line)
    rate = _MD_PRICE.search(line)
    if qty and _MD_PAYEE.search(line):
        # 有单独谓语、双方户名、独立利率的连续指令须由原路径逐笔处理。
        if terms and _MD_SIDE.search(line) and _MD_PRICE.search(_MD_AMOUNT_TOKEN.sub(' ', line)):
            return '', ''
        return 'ticket', 'allocation'
    if not re.sub(r'宽松|对券|验券|兑券|[押压]券?|上清|中债|利率债|信用债|存单|评级|AAA?[+＋-]?|'
                  r'任意|不限|均可|[、,，/ \t]', '', line, flags=re.I):
        return 'quote', 'footer'
    count_m = _MD_COUNT_PREFIX.match(line)
    if count_m:
        body = line[count_m.end():].strip()
        if not body:
            return 'ticket', 'count_header'
        if qty and _MD_PAYEE.search(body):
            if not (terms and _MD_SIDE.search(body) and _MD_PRICE.search(_MD_AMOUNT_TOKEN.sub(' ', body))):
                return 'ticket', 'allocation'
        if terms and qty and re.match(r'^[\w（）()—－-]{2,48}?[ \t]*(?=借|出|融入|融出)', body):
            return 'ticket', 'account'
    if terms and qty and re.match(r'^[\w（）()—－-]{2,48}?[ \t]*(?=借|出|融入|融出)', line):
        return 'ticket', 'account'
    if terms and (rate or qty):
        qline = re.sub(r'^(?:早上好|上午好|下午好|早安|早早|早)[~～，,！!。\s]+', '', line)
        if len(terms) > 1 or _MD_TIER.search(qline) and rate and re.match(r'^(?:还)?(?:借|出|正回购|逆回购|融入|融出|单笔|隔夜|\d)', qline):
            return 'quote', 'row'
        if re.match(r'^(?:还)?(?:出|借|融入|融出|逆回购|正回购|隔夜|O/N|\d)', qline, re.I):
            return 'quote', 'plain'
    if re.fullmatch(r'(?:(?:早上好|上午好|下午好|早安|早早|早)[~～，,！!。\s]+)?(?:还)?(?:出借|借出|出|借|融出|融入|整量|散量)[：:]?', line):
        return 'quote', 'heading'
    return '', ''


def money_document_spans(raw):
    """按原文字符返回互不重叠的左闭右开区间。口语和结构之间的标点留在区间外。"""
    if not raw or not re.search(r'\d', raw) or re.search(r'\[withdraw msg\]|\[/pic/', raw, re.I):
        return []
    rows = []
    for start, end in _md_lines(raw):
        while raw[start].isspace():
            start += 1
        while raw[end - 1].isspace():
            end -= 1
        kind, tag = _md_layout(raw[start:end])
        rows.append((start, end, kind, tag))
    spans = []
    i = 0
    while i < len(rows):
        start, end, kind, tag = rows[i]
        i += 1
        if not kind:
            continue
        tags = [tag]
        fields = set(tag) if isinstance(tag, set) else set()
        while i < len(rows):
            _, right, nxt, value = rows[i]
            if nxt != kind:
                break
            if kind == 'ticket' and (value == 'header' or isinstance(value, set) and fields.intersection(value)):
                break
            tags.append(value)
            if isinstance(value, set):
                fields.update(value)
            end = right
            i += 1
        if kind == 'quote':
            strong = 'row' in tags or 'header' in tags and bool(_MD_TENOR.search(raw[start:end]))
            if not strong and tags.count('plain') < 2:
                continue
        elif kind == 'collateral':
            if 'row' not in tags and tags.count('code') < (1 if 'header' in tags else 2):
                continue
            # 只有验券结论附带的无要素确认才依附前一行。新交易、问句和否定另行判断。
            if ('row' in tags and i<len(rows) and not rows[i][2]
                    and re.search(r'通过|合格|可押|可质押',raw[start:end])
                    and not re.search(r'不|未|拒绝|没过|暂|待|若|否|[?？]',raw[start:end])
                    and _MD_ACCEPT.fullmatch(raw[rows[i][0]:rows[i][1]])):
                end=rows[i][1]
                i+=1
        elif fields and fields <= {'借入账户', '借出账户', '借入户', '借出户', '期限'} and i < len(rows) and rows[i][2] == 'collateral':
            # 券表前的交易双方和期限是表头，不是独立回单。
            kind = 'collateral'
            while i < len(rows) and rows[i][2] == kind:
                end = rows[i][1]
                i += 1
        elif len(fields) < 3 and tags.count('allocation') + tags.count('account') < (1 if 'count_header' in tags else 2):
            if 'header' not in tags or not (_MD_TENOR.search(raw[start:end]) and _MD_AMOUNT.search(raw[start:end])):
                continue
        if kind == 'ticket' and tags.count('allocation') >= 2:
            # 分配中的残行和随附券表须交整组守恒校验，不能先认领前面几户。
            while i < len(rows):
                left, right, nxt, value = rows[i]
                text = raw[left:right]
                if nxt != 'collateral' and value != 'plain' and not (
                        not nxt and not _MD_SIDE.search(text)
                        and ('发' in text or re.search(r'不做|不要|不发|暂缓|取消|作废|待定|拒绝|别发', text)
                             or _MD_AMOUNT.search(text) and not _MD_TALK.search(text))):
                    break
                end = right
                i += 1
        if (kind == 'ticket' and all(item in ('account', 'count_header') for item in tags) and i < len(rows)
                and not rows[i][2] and not _MD_TALK.search(raw[rows[i][0]:rows[i][1]])
                and not re.search(r'拿|要|来|问|给我|接|改|成交|借|出', raw[rows[i][0]:rows[i][1]])):
            # 只有账户行、尾部又有无法定性的附言时仍按整条核对，避免只投递已识别的部分。
            continue
        spans.append((start, end, kind))
    return spans


def _cv_spoken_gap(raw, start, end, domain):
    while start<end and raw[start] in ' \t\r\n；;。，,':
        start += 1
    while end>start and raw[end-1] in ' \t\r\n；;。，,':
        end -= 1
    if start==end:
        return []
    join = re.match(r'(?:然后|接着|并且|同时)[ \t]*',raw[start:end]) if start else None
    if join and start+join.end()<end:
        start += join.end()
    parts = _cv_speech(raw[start:end],domain)
    if len(parts)==1 and parts[0].get('members') and all(
            _CV_TRANSCRIPT.match(v['text']) and v['action']=='quote' for v in parts[0]['members']):
        parts = parts[0]['members']
    for part in parts:
        for item in [part]+(part.get('members') or []):
            item['start'] += start
            item['end'] += start
    if join:
        parts[0]['uses_reference'] = False
    return parts


def segment_utterance(raw, domain):
    """先隔离制式报文。仅把未占用的原文区间交给口语分句器，再按原始位置执行。"""
    if not raw or len(raw)>32000 or re.search(r'\[withdraw msg\]|\[/pic/',raw,re.I):
        return [dict(start=0,end=len(raw),text=raw,action='other',uses_reference=True)]
    blocks = _cv_spot_blocks(raw) if domain=='spot' else [
        dict(start=lo,end=hi,action=kind) for lo,hi,kind in money_document_spans(raw)]
    if not blocks:
        return _cv_speech(raw,domain)
    result = []
    cursor = 0
    for block in blocks:
        start,end=block['start'],block['end']
        result.extend(_cv_spoken_gap(raw,cursor,start,domain))
        result.append(dict(block,text=raw[start:end],boundary_source='document',uses_reference=True))
        cursor = end
    result.extend(_cv_spoken_gap(raw,cursor,len(raw),domain))
    return result
