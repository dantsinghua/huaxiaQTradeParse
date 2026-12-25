"""现券与资金共享的消息范围。在工作流中选取业务原文，不访问外部服务。"""
from __future__ import annotations

import re

_SCOPE_WITHDRAWN = re.compile(
    r'^\s*(?:\[\s*withdraw(?:n)?\s+msg\s*\]|(?:\[|【)?(?:你|对方|对手|系统|.{1,24}?)?'
    r'撤回了(?:一条|一则|此条)(?:聊天)?消息(?:\]|】)?[。.!！]?\s*$)', re.I)
_MEDIA_EXT = r'(?:jpe?g|png|bmp|webp|gif|pic)'
_MEDIA_SEP_L = r'[\s<>【】"\'\[\]:：，,；;。！!？?、()（）]'
_MEDIA_SEP_R = r'[\s<>【】"\'\[\]?#,，;；。!！?？、()（）]'
_SCOPE_MEDIA = re.compile(
    # 1) 方括号占位符
    r'\[\s*[/\\]?(?:pic|image|png|jpe?g|bmp|gif|webp)(?:[/\\:][^\]\r\n]*)?\]|\[(?:图片|图片文件)\]'
    # 2) http(s) 图片 URL
    rf'|(?<![A-Za-z0-9_])https?://[^\s<>【】"\'\[\]，,；;。！!？?、()（）]{{1,400}}\.{_MEDIA_EXT}'
    r'(?:[?#][^\s<>【】"\'\[\]，,；;。！!？?、()（）]{0,200})?(?=$|[\s<>【】"\'\[\]，,；;。！!？?、()（）])'
    # 3) Windows 盘符路径与 Unix / 相对斜杠路径
    rf'|(?:(?<![A-Za-z0-9_])[A-Za-z]:[/\\]|(?:^|(?<={_MEDIA_SEP_L}))[/\\])'
    rf'[^\s<>【】"\'\[\]，,；;。！!？?、()（）:：]{{1,350}}\.{_MEDIA_EXT}(?=$|{_MEDIA_SEP_R})'
    rf'|(?:^|(?<={_MEDIA_SEP_L}))[A-Za-z0-9_\-\u4e00-\u9fff]{{1,40}}'
    rf'(?:[/\\][^/\s<>【】"\'\[\]，,；;。！!？?、()（）:：.%*]{{1,80}})+\.{_MEDIA_EXT}(?=$|{_MEDIA_SEP_R})'
    # 4) 独立文件名：ASCII 文件名（含紧贴中文后）、边界分隔的中文文件名（不含价量交易片段）及紧贴数字的常见截图后缀
    rf'|(?<![A-Za-z0-9_.\-/\\:])[A-Za-z0-9_\-~%+]{{1,120}}\.{_MEDIA_EXT}(?=$|{_MEDIA_SEP_R})'
    rf'|(?:^|(?<={_MEDIA_SEP_L}))'
    r'(?!(?:[^\s<>【】"\'\[\]，,；;。！!？?、()（）]{0,40}?(?:(?:要|收|出|买|卖|借|给|bid|ofr)\s*\d|\d+\s*(?:kw|k|ed|e|w|千万|亿|万|%|bp))))'
    rf'[^\s<>【】"\'\[\]，,；;。！!？?、()（）:：.%*/\\]{{1,80}}\.{_MEDIA_EXT}(?=$|{_MEDIA_SEP_R})'
    rf'|(?:截图|图片|照片|附件|报价单?|成交单?|回单|确认单|明细)[A-Za-z0-9_\-]{{0,30}}\.{_MEDIA_EXT}(?=$|{_MEDIA_SEP_R})',
    re.I,
)
_SCOPE_DAILY = re.compile(
    r'(?:资金|存单|债市|债券|货币市场|利率|信用债|银行间|现券|固收).{0,28}'
    r'(?:日报|日评|周评|早评|早报|午评|收盘综述|收盘点评|市场回顾|市场综述|行情回顾|每日简报)|'
    r'【(?:公开市场操作|一级简评|二级简评|活跃券成交|今日要闻|市场综述|市场回顾)】|'
    r'^\s*(?:\[|【)?活跃券成交(?:榜|情况|明细)?(?:\]|】|[:：]|$)')
_SCOPE_CALENDAR = re.compile(r'存单.{0,16}到期(?:日)?.{0,8}(?:情况表|日历|一览|日期表|对照表|分布表|安排表)')
_SCOPE_PUBLIC = re.compile(
    r'(?:央行|中国人民银行|公开市场|中期借贷便利|\bMLF\b|\bOMO\b).{0,120}'
    r'(?:公告|投放|回笼|到期|续作|操作|招标|中标|利率|亿元?)|'
    r'^\s*(?:\d+[、.)．]\s*)?(?:今日|明日|今天|昨日|当日)?'
    r'(?:逆回购到期|政府债券?净缴款|公开市场净投放|公开市场净回笼)\s*[\d,.]+\s*亿', re.I | re.M)
_SCOPE_PROMO = re.compile(r'扫码(?:关注|加群|入群|订阅)|长按识别二维码|点击(?:链接|下方|查看原文)|广告推广|推广信息|订阅本号|关注公众号')
_SCOPE_AD_HEADER = re.compile(r'^\s*(?:【|\[)?(?:广告推广|推广信息|广告|产品推广)(?:】|\]|[：: \t]|$)', re.M)
_SCOPE_RESTART = re.compile(
    r'^\s*(?:老板[，, ]*)?(?:另(?:外)?(?:报[价盘]?|询[价]?|有一笔)|'
    r'(?:我方|本方|我这边|以下是我(?:方|的)|我的)(?:实盘|报价|询价|交易|成交)|实际交易|正式成交单)'
    r'(?:[：:，,】\s]|$)')
_SCOPE_ACTION = re.compile(
    r'(?:^|[，,：: \t])(?:[0-9]+[)）.、]\s*)?(?:ofr|offer|bid|tkn|gvn|done)(?![a-z])|'
    r'(?<!\d)\d{6,12}[.](?:IB|SH|SZ|BJ)(?![a-z])|'
    r'(?:我要|我出|我收|我借|我司|我们|这边|可以|老板|本方|对手|出|借|融入|融出|收|报|找)'
    r'.{0,28}(?:隔夜|[0-9.]+\s*(?:[DMY天万亿]|kw|%))|'
    r'(?:隔夜|\d+\s*[DM天]).{0,30}(?:我出|我借|出|借|收|融入|融出)|'
    r'(?:买入方|卖出方|约定号|成交确认单|户名改为|改清算|撤单|撤销询价)', re.I)


def _scope_news(text):
    if _SCOPE_CALENDAR.search(text):
        return 'CD_CALENDAR'
    if ('一级存单' in text or '二级存单' in text) and len(re.findall(
            r'\d{4}[./-]\d{1,2}[./-]\d{1,2}\s*[-至~]\s*\d{4}[./-]\d{1,2}[./-]\d{1,2}', text)) >= 2:
        return 'CD_CALENDAR'
    if _SCOPE_DAILY.search(text):
        return 'MARKET_REVIEW'
    if _SCOPE_PUBLIC.search(text):
        return 'PUBLIC_OPERATIONS'
    # 署名、二维码或推广尾注本身不抹掉前面的实盘。明确广告标题内的示例行情随正文忽略。
    if (_SCOPE_AD_HEADER.search(text) or (_SCOPE_PROMO.search(text) and not _SCOPE_ACTION.search(text))):
        return 'PROMOTION'
    return ''


def _scope_sections(text, reason):
    """资讯正文中的成交榜仍属资讯。仅恢复标题前或另有独立业务提示的区段。"""
    rows = text.splitlines(keepends=True)
    begin = offset = 0
    inside = False
    kept = []
    for row in rows:
        line = row.strip()
        if (_SCOPE_DAILY.search(line) or _SCOPE_CALENDAR.search(line) or _SCOPE_PUBLIC.search(line)
                or (reason == 'CD_CALENDAR' and re.fullmatch(r'[【\[]?[一二]级存单[】\]]?[:：]?', line))
                or (reason == 'PROMOTION' and (_SCOPE_AD_HEADER.match(line) or _SCOPE_PROMO.search(line)))):
            if not inside and _SCOPE_ACTION.search(text[begin:offset]):
                kept.append([begin, offset])
            inside = True
        elif inside:
            boundary = _SCOPE_RESTART.match(line)
            if boundary:
                begin = offset + row.index(line) + boundary.end()
                inside = False
        offset += len(row)
    if not inside and begin and _SCOPE_ACTION.search(text[begin:]):
        kept.append([begin, len(text)])
    # 去掉段首尾空白时同步移动边界，坐标始终基于完整原文。
    return [[a + len(text[a:b]) - len(text[a:b].lstrip()), a + len(text[a:b].rstrip())]
            for a, b in kept if text[a:b].strip()]


def original_business_span(message, start, end):
    """把业务副本中的单个连续证据区间映回原文。拼接的分隔符没有原文坐标。"""
    spans = message.get('business_ranges')
    if not spans:
        return start, end
    original = message.get('source_raw_text') or ''
    token = message['raw_text'][start:end]
    offset = 0
    for a, b in spans:
        if offset <= start < end <= offset + b - a:
            lo, hi = a + start - offset, a + end - offset
            return (lo, hi) if original[lo:hi] == token else None
        offset += b - a + 1
    return None


_BOARD_CODE = re.compile(r'(?<!\d)(\d{6,9})\.(IB|SH|SZ|BJ)\b', re.I)
_BOARD_PRICE = re.compile(r'(?:[─—–-]+|\d+\.\d+[%*]*)(?:\s+\S{1,14})?\s*[/／]\s*(?:[─—–-]+|\d+\.\d+)')
_BOARD_COLUMNS = (
    re.compile(r'\d+(?:\.\d+)?[DMY](?=[+\s(（])', re.I),
    re.compile(r'主[/／]债|(?<![a-z])A{2,3}(?:[+-]|sf|\b)', re.I),
    re.compile(r'中债|中证|昨[日天]估值|估值价'),
    re.compile(r'(?:票面[:：]|久期[:：]|余额[:：]|发行量[:：]|私募含权|公募含权)'),
    re.compile(r'(?<!\d)\d{1,2}:\d{2}:\d{2}'),
)
_BOARD_ADDRESS = re.compile(r'老板|请示|给你|给您|问下|能收|能出|帮忙|麻烦|成交单|约定号|买入方|卖出方|改量|撤单')
_BOARD_REQUEST = re.compile(
    r'(?:^|\n)\s*我(?:们|方|这边)?\s*(?:bid|ofr|offer)\s*[:：]?\s*\d+\.\d+\s*%?\s*[!！。.~]*\s*$|'
    r'(?:^|\n)\s*(?:ofr|offer|bid)\s+(?=\d+(?:\.\d+)?[DMY]|\d{6,9}\.(?:IB|SH|SZ|BJ))|'
    r'(?:\d{1,2}:\d{2}:\d{2}|中债|中证|估值|\d{8})\s+(?:ofr|offer|bid)(?:\s*[*~～!！。.]*|\s+\d+(?:\.\d+)?\s*(?:[%*]|kw|k|w|e|万|亿)?\s*[*~～!！。.]*)\s*$|'
    r'(?:你|您|贵司|贵方|贵行|老板)(?:们|这边|那边|还|要不|有没|能不能|能|可以|愿意|再|想|是否|\s){0,9}'
    r'(?:要|拿|收|出|买|卖|给|接|看|报|有兴趣|有需求|bid|ofr|offer)', re.I)


def _terminal_board_line(line):
    # 期限、估值和普通双边价格也会出现在真实询价中。额外要求终端的时间列或多列制式盘口。
    if not _BOARD_PRICE.search(line) or _BOARD_ADDRESS.search(line):
        return False
    tenor, rating, valuation, terms, clock = (bool(rx.search(line)) for rx in _BOARD_COLUMNS)
    if not (rating or valuation) or not (tenor or terms or (rating and valuation)):
        return False
    return (clock or (rating and valuation and (
        re.search(r'主[/／]债|[─—–][/／]|[/／][─—–]', line) and line.count('/') >= 3
        or line.count('\t') >= 5 and line.count('/') >= 2
    )))


def _board_ranges(message, text, state):
    """私聊对手发来的终端行情。盘口和多项资料列同时出现才算制式行。"""
    if (message.get('message_direction') != 'received' or message.get('conversation_type') == 'group'
            or not ('/' in text or '／' in text)
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id'))
            or (_BOARD_REQUEST.search(text) and len(_BOARD_CODE.findall(text)) == 1)):
        return None
    kept = []
    skipped = offset = 0
    rows = text.splitlines(keepends=True)
    single = sum(bool(r.strip()) for r in rows) == 1
    # 终端粘贴可能把多只券挤在一行。每一只都要有自己的代码和盘口，
    # 不把同一只券重复发送、估值列表或新闻里的多个代码当作批量报价。
    priced = set()
    for row in rows:
        matches = list(_BOARD_CODE.finditer(row)) if _terminal_board_line(row) else []
        for i, token in enumerate(matches):
            end = matches[i+1].start() if i+1 < len(matches) else len(row)
            if _BOARD_PRICE.search(row, token.end(), end):
                priced.add((token[1], token[2].upper()))
    if len(priced) > 1:
        return None
    for line in rows:
        code = _BOARD_CODE.search(line)
        board = code and _terminal_board_line(line)
        if board and state and single:
            # 只保护已在谈且明确命中的标的，不能用上一只券的焦点保留整份行情表。
            for inquiry in state.get('inquiries') or ():
                fields = inquiry.get('fields') or {}
                if (not (inquiry.get('created_by_our') or inquiry.get('our_participated'))
                        or inquiry.get('status') in ('cancelled', 'expired', 'filled', 'confirmed', 'matched')):
                    continue
                known = str(fields.get('bond_code') or '').split('.')[0]
                name = fields.get('bond_name') or ''
                if ((known == code[1] or (not known and name and name in line))
                        and (not fields.get('market') or fields['market'] == code[2].upper())):
                    board = False
                    break
        if board:
            skipped += 1
        elif line.strip():
            kept.append([offset + len(line) - len(line.lstrip()), offset + len(line.rstrip())])
        offset += len(line)
    if not skipped:
        return None
    return kept if any(_SCOPE_ACTION.search(text[a:b]) or _BOARD_ADDRESS.search(text[a:b]) for a, b in kept) else []


def has_media_placeholder(text):
    return bool(_SCOPE_MEDIA.search(str(text or '')))


def withdrawn_receipt_body(message):
    """只给现券出具历史意图，不将副本作为新文或引用证据。"""
    text = str(message.get('source_raw_text') or '')
    if (not text or len(text)>24000 or has_media_placeholder(text)
            or message.get('content_type') not in (None,'text')):
        return ''
    match = _SCOPE_WITHDRAWN.match(text)
    if not match:
        return ''
    body = text[match.end():].strip()
    if not body or _scope_news(body) or _SCOPE_WITHDRAWN.match(body):
        return ''
    return body


def strip_media_placeholders(text):
    return _SCOPE_MEDIA.sub(' ', str(text or '')).strip()


def media_business_text(message, *, images_present=False):
    """聊天路径只标示附件。先保存可读正文，图片不可用时不把剩余文字当作独立指令。"""
    text = str(message.get('raw_text') or '')
    tagged = has_media_placeholder(text)
    # 部分上游把有说明文字的图文也标为 image。无可信转录时二者同样不能单用说明落账。
    captioned = message.get('content_type') == 'image' and bool(text.strip())
    if not tagged and message.get('content_type') != 'mixed' and not captioned:
        return message, ''
    transcript = message.get('ocr_text_normalized') or message.get('transcription')
    # 转录是图中文字，可能本身带文件名或“[图片]”。只从正文部分去占位符，转录原样保留。
    if (message.get('ocr_status') == 'ok' and isinstance(transcript, str) and strip_media_placeholders(transcript)
            and text.endswith(transcript)):
        if not tagged:
            return message, ''
        # 也兼容直接从图像节点进入、尚未移除占位符的转录包。转录只接在正文后一次。
        caption = _SCOPE_MEDIA.sub(' ', text[:-len(transcript)]).strip()
        return dict(message, raw_text=(caption + '\n' + transcript).strip(),
                    source_raw_text=message.get('source_raw_text', text[:-len(transcript)].rstrip())), ''
    if images_present:
        caption = _SCOPE_MEDIA.sub(' ', text).strip()
        return dict(message, content_type='mixed' if caption else 'image',
                    raw_text=caption, source_raw_text=text), ''
    return dict(message, raw_text='', source_raw_text=message.get('source_raw_text', text)), 'MEDIA_CAPTION'


def message_scope(message, domain, *, images_present=False, state=None):
    """图文先由工作流核验附件。其他混合消息用原文区间保留独立业务行。"""
    text = str(message.get('raw_text') or '')
    reason = ''
    if _SCOPE_WITHDRAWN.match(text):
        reason = 'WITHDRAWN_COPY'
    else:
        message, reason = media_business_text(message, images_present=images_present)
        if reason or (images_present and message.get('content_type') in ('image', 'mixed')):
            return message, reason
        text = str(message.get('raw_text') or '')
        reason = _scope_news(text)
        if reason and '\n' in text:
            ranges = _scope_sections(text, reason)
            if ranges:
                raw = '\n'.join(text[a:b] for a, b in ranges)
                return dict(message, raw_text=raw, source_raw_text=text, business_ranges=ranges), ''
    if reason:
        return dict(message, raw_text='', source_raw_text=text), reason
    if domain == 'spot':
        keep = _board_ranges(message, text, state)
        if keep is not None:
            if not keep:
                return dict(message, raw_text='', source_raw_text=text), 'MARKET_SCREEN'
            # 混合消息只排除制式行。保留段内缩进与换行，原文坐标供产品主数据核验。
            parts = [original_business_span(message, a, b) for a, b in keep]
            if all(parts):
                return dict(message, raw_text='\n'.join(text[a:b] for a, b in keep),
                            source_raw_text=message.get('source_raw_text') or text, business_ranges=parts), ''
    return message, ''


def scope_history(history, domain, state=None):
    """历史与模型用相同的业务范围；不能在另一个入口重新解析已过滤的正文。"""
    cleaned = []
    for old in history:
        if state and ((state.get('sources') or {}).get(old.get('message_id')) or {}).get('ignored_reason'):
            continue
        item, reason = message_scope(old, domain, state=state)
        if reason == 'MEDIA_CAPTION':
            item, reason = _transcribed_history(old, domain, state)
        if reason:
            continue
        if item is not old:
            item = {key: val for key, val in item.items() if key != 'source_raw_text'}
        cleaned.append(item)
    return cleaned


def _transcribed_history(old, domain, state):
    """历史图文已在当轮转录并进入业务时保留：可用未失败的转录，或会话已登记的业务正文/转录。"""
    if old.get('ocr_status') in (None, '', 'ok'):
        item, reason = message_scope(dict(old, ocr_status='ok'), domain, state=state)
        if not reason:
            return item, ''
    src = ((state or {}).get('sources') or {}).get(str(old.get('message_id'))) or {}
    if src.get('ignored_reason') or src.get('ocr_status') == 'failed':
        return old, 'MEDIA_CAPTION'
    src_transcript = src.get('ocr_text_normalized') or src.get('transcription')
    raw = src.get('raw_text')
    if isinstance(src_transcript, str) and strip_media_placeholders(src_transcript):
        use_raw = raw if (isinstance(raw, str) and raw.strip() and raw.endswith(src_transcript)) else src_transcript
        merged = dict(
            old,
            raw_text=use_raw,
            ocr_status='ok',
            transcription=src.get('transcription') or src_transcript,
            ocr_text_normalized=src.get('ocr_text_normalized') or src_transcript,
        )
        item, reason = message_scope(merged, domain, state=state)
        if not reason:
            return item, ''
    if isinstance(raw, str) and raw.strip() and not has_media_placeholder(raw):
        return message_scope(dict(old, raw_text=raw, content_type='text'), domain, state=state)
    return old, 'MEDIA_CAPTION'


def scope_reply(message, domain):
    """不改变显式引用 ID，禁止从被排除的引文正文重放建单。"""
    current = message
    for field in ('reply_snapshot', 'reply_context', 'reply_reference'):
        ref = message.get(field)
        if not isinstance(ref, dict):
            continue
        for k in ('raw_text', 'text', 'source_raw_text'):
            if not isinstance(ref.get(k), str) or not ref[k]:
                continue
            item, _ = message_scope({'raw_text': ref[k]}, domain)
            if item['raw_text'] != ref[k]:
                ref = dict(ref, **{k: item['raw_text']})
                current = dict(current, **{field: ref})
    return current
