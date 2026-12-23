"""现券私聊的作用范围和修改子句。只提取指令，不在词法阶段选单或改账。"""
from __future__ import annotations

import re

if 'parse_amount_expression' not in globals():
    from huaxia.amount_expression import parse_amount_expression, AMOUNT_CN_PATTERN, AMOUNT_NUMBER_PATTERN, AMOUNT_UNIT_PATTERN


_PRODUCT_CHANGE_RE = re.compile(
    r'(?:修改|更改|改|变更|调整|换|更正|修正|纠正|订正)(?:一下|下)?(?:为|成(?!交)|至|到)?'
)


def spot_product_owner(label, message_direction, our_direction=None):
    """改户与问户中的单据栏名固定，人称随发言人切换。没有足够证据时返回 None。"""
    if label in ('本方', '对方', '对手', '对手方', '交易对手', '交易对手方'):
        return label == '本方'
    if label in ('我方', '你方', '贵方') and message_direction in ('sent', 'received'):
        return (label == '我方') == (message_direction == 'sent')
    if label in ('买方', '买入方', '卖方', '卖出方') and our_direction in ('bid', 'ofr'):
        return label.startswith('买') == (our_direction == 'bid')
    return None


_ST_DEAL_CANCEL = re.compile(
    r'(?:撤销|取消|撤回|撤掉|作废|撤了?)(?:这[个张笔]|该笔|此笔|原)?成交(?:单据|单)?'
    r'|成交(?:单据|单)?(?:给我|先|帮我|请)?(?:撤销|取消|撤回|撤掉|撤了|作废)'
)
_ST_ACTION = re.compile(r'修改|更正|调整|变更|改|增加?|追加|减少?|缩减|加')
_ST_EXCLUDE = re.compile(
    r'^(?:除(?:了|开|去|掉)?(?P<name>.+?)(?:之外|以外|外)|非(?P<non>[^，,；;\n]+?)的'
    r'|除(?:了|开|去|掉)(?P<except_name>.{2,36}?))(?=其余|其[他它]|剩下|都|全|均|各|all|$)',re.I)
_ST_KEEP = re.compile(r'^(.*?)(?:保持不变|不变|别动|不动|不要改|别改|不改|维持原样|还是原来)(?:了|哈|哦)?$')
_ST_SET = re.compile(
    r'^(?P<name>.{0,42}?)(?P<field>(?:成交)?(?:数量|量|面额|面值|金额))?'
    r'(?P<op>修改|更正|调整|变更|改|增加?|追加|减少?|缩减|加)'
    r'(?P<after>(?:成交)?(?:数量|量|面额|面值|金额))?'
    rf'(?P<to>[为成到至])?[:：]?(?P<value>{AMOUNT_CN_PATTERN}|[0-9.,，+＋a-zA-Z亿万元个百千]+)$',re.I)
_ST_CLEAR = re.compile(
    r'^(?P<name>.{0,40}?)(?P<op>(?:改|更正|调整)?(?:清算|交割|结算)(?:日期|日|时间)?(?:改|修改|更正|调整)?|改|更正|调整)'
    r'[成到为至]?[:：]?(?P<value>(?:明天|今天|明日|今日)(?:\+\d{1,2})?|[Tt]\+\d{1,2}|\d{4}\+\d{1,2})$')
_ST_PLURAL = re.compile(r'^(?:请|麻烦|帮我|把|将)*(?:(?:这|那)?(?P<num>[一二三四五六七八九十两俩\d]{1,3})(?:笔|单|张|只|个))?(?:剩下的?|其余的?|其[他它]的?)?(?:全都|全部都?|所有|都|均|各|每笔|全(?!价|称)|all)',re.I)
_ST_NAMED_DAY = re.compile(r'^(?P<name>.{0,32}?)(?P<value>(?:明天|今天|明日|今日)(?:\+\d{1,2})?)$')
_ST_PART_QTY = re.compile(r'其中(?:的)?\s*(?:[一二三四五六七八九十两俩]|\d+)\s*(?:笔|单|张|只|个)|(?:合计|一共|总共)')
_ST_PREDICATE = re.compile(r'如果|假设|要是|万一|等确认|(?:暂|先)?不(?:要|必|再|用|能)?(?:增加?|减少?|改|调整|加|撤)|没改|别改|未改|无需|能否|可否|是否|吗|[?？]')
_ST_PRICE_WORD = re.compile(r'价|利率|收益率|行权|到期|bp|估值|票息',re.I)
_ST_OTHER_WORD = re.compile(r'产品|户|约定|席位|时间|日期|交易员|清算|交割|结算|方向|对手|代码|汇总|统计|改券|简称')
_ST_SPLIT = re.compile(r'[\n;；。]|(?<!\d)[,，]|[,，](?!\d)')
_ST_ORAL_PART = re.compile(
    r'^(?P<name>[a-zA-Z0-9\u4e00-\u9fff]{0,20}?)(?:这笔|这只)?'
    r'(?P<remainder>(?:剩下|余下|剩余|余量)(?:的|里|中)?)?'
    r'(?:按(?P<before>\d{1,2}\.\d{1,6})%?)?'
    r'(?P<action>(?:先|再)(?:成交|成|给你|给我|拿|要|收)|另(?:外)?(?:成交|成)|我只(?:要|收|拿)|就这)(?:一笔)?'
    r'(?:(?P<leading>\d{1,2}\.\d{1,6})(?:%| ))?'
    rf'(?P<amount>{AMOUNT_CN_PATTERN}|{AMOUNT_NUMBER_PATTERN}(?:{AMOUNT_UNIT_PATTERN})?)'
    r'(?:(?:[,， ]|(?<=[万亿kwe元]))?(?:还是|按|价格?为?)?(?P<after>\d{1,2}\.\d{1,6})%?)?'
    r'(?P<confirm>成交了?|done)?$', re.I)


def spot_sized_action(text):
    """只识别当句明示的量价。显式再成交另建单，绝不按历史差额填量。"""
    if len(text)>112 or '\n' in text or not re.search(r'(?:先|再|另(?:外)?)(?:成|给|拿|要|收)|我只|就这',text):
        return None
    # 两个数字之间的空格是分隔符。不能把收益率和相邻数量拼成一个长小数。
    core = re.sub(r'[ \t]+', ' ', text).strip(' ，,。!！~～')
    m = _ST_ORAL_PART.fullmatch(re.sub(r'(?<!\d) | (?!\d)', '', core))
    if not m:
        return None
    act = m['action']
    done = '成' in act or bool(m['confirm'])
    if not done and not act.startswith('我只'):
        return None
    if not re.fullmatch(r'\d{3,5}|\d{1,3}(?:[,，]\d{3})+(?:\.\d+)?|0\.\d{1,4}',m['amount']) and not re.search(AMOUNT_UNIT_PATTERN,m['amount'],re.I):
        return None
    qty = parse_amount_expression(m['amount'],domain='spot')[0]
    rates = [m[key] for key in ('before','leading','after') if m[key]]
    if not qty or len(rates)>1:
        return {'invalid':True}
    move = 'ofr' if act.endswith('给你') else 'bid' if act.endswith(('拿','收','要','给我')) else None
    name = '' if m['name'] in ('同券','原券','同一只','另外','另','同价') else m['name']
    return dict(name=name, quantity=qty, rate=float(rates[0]) if rates else None, side=move,
                extra=bool(m['remainder'] or act.startswith(('再','另'))), confirmed=done)


def _st_name(text):
    value = re.sub(r'^(?:(?:好的?|请|麻烦|帮我|将|把|刚才的?|原来的?|上面这|这|该|本|那)(?:张单|笔|单|张)?)+', '', text)
    return re.sub(r'(?:这笔|那笔|这张|该笔|那单)?(?:成交单?|询价单?|报价单?)?(?:的)?$', '', value)


def spot_edit_program(raw):
    """无匹配交给既有协商语法。有明确操作但缺资格则关闭本次写入口。"""
    if len(raw) > 512 or not re.search(r'改|更正|调整|变更|增加?|追加|减少?|缩减|加|撤|作废|取消|明[天日]|今[天日]', raw):
        return None
    text = re.sub(r'[ \t\r]+', '', raw).strip('，,。!！~～')
    stopped = {'blocked':'NO_ACTION'}
    ambiguous = {'blocked':'DEAL_AMEND_TARGET_CONFLICT'}
    if not text or re.search(r'另起|另报|再出|再来|继续|另开|约定号|交易明细', text):
        return None
    cancel = _ST_DEAL_CANCEL.search(text)
    if cancel and not re.search(r'批量|全|都|各|all|其余|除了', text, re.I):
        if _ST_PREDICATE.search(text) or re.search(r'不要|未|不|别|没|暂缓|撤销成交量', text):
            return stopped
        left = _st_name(text[:cancel.start()])
        right = text[cancel.end():].strip('了吧哦哈啦，,。~～!')
        if right or re.search(r'[,，;；\n]', left):
            return ambiguous
        return {'kind':'deal','clauses':[dict(name=left, field='cancel', start=0,end=len(raw))], 'exclude':[]}
    # 分句清算允许省略“改”。只有明确例外或多段分别指定时才按子句处理。
    days = re.findall(r'[今明][天日]',text)
    named_day = bool(days and (re.search(r'除|非|不改|不动|不变',text) or len(days)>1))
    if not named_day and not _ST_ACTION.search(text):
        return None
    if _ST_PART_QTY.search(text) and re.search(r'笔|张|单|都|全部|各|所有|其余|all',text,re.I):
        return {'blocked':'AMBIGUOUS_BATCH_TARGET'}
    if re.search(r'不(?:要|再|用|必)?(?:增加?|加量|减少?|缩减)',text):
        return stopped
    if re.search(r'(?:数量|量|金额)(?:保持)?不变',text):
        if _ST_PRICE_WORD.search(text) or re.search(r'改(?:到|成|为)?\d{1,2}\.\d+(?![\d万亿元kwe])',text,re.I):
            return None
        if re.search(r'改.*\d',text):
            return {'blocked':'DEAL_VOLUME_CONFLICT'}
    if re.search(r'(?:价|价格|净价|全价|收益率)(?:保持)?不变',text):
        return None
    if re.search(r'从|原量|之前|原来|^(?:数量|量|金额|面额)?\d[\d.,]*(?:万|亿|kw?|w)?(?:修改|改|调整|更正)',text,re.I):
        # 旧值参与筛选和校验，不能丢失后改走新值定位。
        return None
    excluded, clauses, protected = [], [], []
    domain = 'deal' if '成交' in text else 'inquiry' if '询价' in text else 'quote' if '报价' in text else ''
    limited = False
    offset = 0
    for sep in [*_ST_SPLIT.finditer(raw), None]:
        end = sep.start() if sep else len(raw)
        fragment = re.sub(r'\s+', '', raw[offset:end]).strip('!！~～吧哦哈')
        start,offset = offset,end+1
        if not fragment:
            continue
        exclude = _ST_EXCLUDE.match(fragment)
        if exclude:
            excluded.append(_st_name(exclude['name'] or exclude['non'] or exclude['except_name']))
            protected.append([start,start+exclude.end()])
            fragment = fragment[exclude.end():]
            limited = True
            if not fragment:
                continue
        keep = _ST_KEEP.fullmatch(fragment)
        if keep:
            if keep[1] in ('量','数量','价格','价','金额','清算','交割'):
                continue
            excluded.append(_st_name(keep[1]))
            protected.append([start,end])
            limited = True
            continue
        fragment = re.sub(r'^((?:成交)?(?:数量|金额|面值|量))(全都|全部都?|都|各)', r'\2\1', fragment)
        scope = _ST_PLURAL.match(fragment)
        if scope:
            fragment = fragment[scope.end():]
            # “全部数量都改”中的第二个都仍是同一作用范围，不能充当待匹配的券名。
            fragment = re.sub(r'^((?:成交)?(?:数量|金额|面值|面额|量))?(?:全都|全部都?|都|各|每笔|统一)(?=数量|金额|面值|量|改|更正|调整|增|减|加)', r'\1', fragment)
        if _ST_PREDICATE.search(fragment):
            return stopped if clauses or limited or cancel or _ST_SET.fullmatch(fragment) else None
        clear = _ST_CLEAR.fullmatch(fragment)
        if not clear and named_day:
            clear = _ST_NAMED_DAY.fullmatch(fragment)
        match = clear or _ST_SET.fullmatch(fragment)
        if not match:
            # 显式要素的混合修改仍由原来的整组/产品/回单规则处理。
            return None
        name = _st_name(match['name'])
        if re.search(r'\d\.\d|询价单|约定|原来|改单|成交单|上[一笔]', name):
            return None
        if _ST_PRICE_WORD.search(name) or _ST_OTHER_WORD.search(name):
            return None
        if re.search(r'^(?:上[一笔]|最后|原|这批|前面|刚刚|本方|对方|我方|对手|其余|其他)', name):
            return None
        token = match['value']
        part = dict(name=name, start=start, end=end, all=bool(scope), count=scope['num'] if scope else '')
        if clear:
            token = token.replace('明日','明天').replace('今日','今天').upper()
            part.update(field='settlement_raw',value=token)
        else:
            has_label = bool(match['field'] or match['after'])
            if not has_label and not re.search(AMOUNT_UNIT_PATTERN,token,re.I):
                if not re.fullmatch(r'(?:\d{3,5}|\d{1,3}(?:[,，]\d{3})+(?:\.\d+)?)',token):
                    return None
            amount,parts = parse_amount_expression(token,domain='spot')
            if amount is None:
                return {'blocked':'DEAL_VOLUME_CONFLICT'}
            delta = 0
            if not match['to']:
                if match['op'] in ('增','增加','追加','加'):
                    delta = 1
                elif match['op'] in ('减','减少','缩减'):
                    delta = -1
            part.update(field='volume_wan',value=amount,delta=delta,parts=parts,token=token)
        clauses.append(part)
    if not clauses:
        return stopped if limited else None
    if excluded and not all(excluded):
        return ambiguous
    return dict(kind=domain, clauses=clauses, exclude=excluded, protected=protected)
