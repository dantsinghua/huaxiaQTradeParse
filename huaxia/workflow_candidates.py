"""只传递测试主数据服务的客观候选。应用字段、买卖方向和目标选择由工作流决定。"""
from __future__ import annotations

import re

from huaxia.identity import classify_institution_tier, extract_identity_profile, is_external_lookalike
from huaxia.message_scope import _SCOPE_MEDIA, has_media_placeholder, media_business_text, strip_media_placeholders
from huaxia.prompt_injection import scan_prompt_input

_CONTROL_CHAR_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]')
_MAX_SINGLE_QUERY_LEN = 4000
_CHUNK_MAX_LEN = 3800
_CHUNK_OVERLAP = 120
_PRODUCT_SPAN = re.compile(r'产品|计划|专户|组合|资管|账户|户名|换户|改户|[0-9一二三四五六七八九十]+号')
_ORG_SPAN = re.compile(r'机构|证券|银行|基金|信托|理财|保险|财务|资管|资产管理')
_BOND_SPAN = re.compile(
    r'(?<!\d)\d{6,12}(?![\d号万亿])|(?<![A-Z0-9])[0-9A-Z]{2}(?![号万亿天年日月])[\u4e00-\u9fff]'
    r'|[\u4e00-\u9fff]{2}\d{2}(?![\d号万亿天年日月])|(?:押|验|核|对)券'
)
_BOND_TOKEN = re.compile(r'[^\s,，；;。]+')
_NON_BUSINESS = re.compile(r'^(?:面值|约定号|清算|行权|到期|净价|全价|询价留痕|QT号|交易员|联系人|交割|结算)')
_LABEL_TAIL = r'\s*(?:(?:修改|改|变更|更正|调整)(?:为|成|到)?|为|是)?\s*[:：]?\s*'
_ACCOUNT_LABEL = re.compile(
    r'(?P<party>本方|我方|我司|本家|交易对手|对手方?|对方|你方|贵方)(?:的)?'
    r'(?P<slot>产品(?:名称|户名|名|户)?|账户(?:名称|名)?|户名|专户|户|机构)'
    + _LABEL_TAIL
)
_SIDE_LABEL = re.compile(r'(?:买入?|卖出?)方\s*[:：]')
_TRANSFER = re.compile(r'(?i:(?<![a-z])to(?![a-z]))|出给|卖给|卖出给|买自|转给|→|->')
_CLAUSE = re.compile(r'[^\n,，;；。]+')

_PUNCT_STRIP = ' \t\r\n,，。！!？?~～、；;·.…👍👌🙏🤝'
_PURE_ACK_SINGLE = frozenset({
    '好', '好的', '好滴', '好嘞', '好哒', '好呀', '好吧', '好啊', '好呢', '好的好的',
    '可以', '可以的', '没问题', '没毛病', '收到', '已收', '已收到',
    '嗯', '嗯嗯', '嗯嗯嗯', '行', '行吧', '行的', '欧克', '是', '是的', '对', '对的',
    '谢谢', '多谢', '感谢', '辛苦', '辛苦了', '麻烦了',
    '稍等', '等下', '等一下', '明白', '明白了', '知道了', '了解',
    'ok', 'okk', 'okkk', 'okay', 'yes', 'no', 'thx', 'thanks', 'done', 'tkn', 'gvn',
    '1',
})
_PURE_ACK_SPLIT_RE = re.compile(r'[\s,，。！!？?~～、；;·.…👍👌🙏🤝]+')


def _is_pure_ack_or_chitchat(text: str) -> bool:
    """保守识别纯应答/寒暄短句，避免触发无意义的同步 ES 查询；任何可能含券/机构/产品的文本一律放行。"""
    s = text.strip(_PUNCT_STRIP)
    if not s or len(s) > 24:
        return False
    low = s.casefold()
    if low in _PURE_ACK_SINGLE:
        return True
    parts = [p for p in _PURE_ACK_SPLIT_RE.split(low) if p]
    if not parts or len(parts) > 4:
        return False
    if any(p == '1' for p in parts):
        return False
    return all(p in _PURE_ACK_SINGLE for p in parts)


def _explicit_external_account(text, profile) -> bool:
    """Tier 0 且带外部机构/同业理财证据的户名（如「招银理财招睿1号」）不得送本方 plan 索引。

    无品牌的裸产品名（如「稳利1号」）同为 Tier 0，但缺少外部证据，仍按原路径处理。
    """
    s = str(text or '').strip()
    if not s or classify_institution_tier(s, profile):
        return False
    return bool(_ORG_SPAN.search(s) or is_external_lookalike(s, profile)
                or any(p and p in s for p in (profile or {}).get('peer_wealth_managers') or ()))


def _media_query_text(message, raw):
    """与工作流同口径（message_scope.media_business_text）：返回可送主数据查询的正文，图文缺附件返回 None。

    - 无占位符且非 mixed：原样返回。
    - 已转录（ocr_status=='ok'，或 effective_ocr_message 产物）且正文以转录结尾：只把正文部分（转录前）
      的占位符替换为等长空白，转录原样保留（转录内的文件名/「[图片]」是图中文字，不触发 MEDIA_CAPTION）。
      等长替换保证命中坐标仍指向原文。
    - 其余带占位符或 mixed 的消息即 MEDIA_CAPTION：不发查询。
    """
    tagged = has_media_placeholder(raw)
    if not tagged and message.get('content_type') != 'mixed':
        return raw
    transcript = message.get('ocr_text_normalized') or message.get('transcription')
    transcript = transcript.strip() if isinstance(transcript, str) else ''
    trusted = message.get('ocr_status') == 'ok' or (
        message.get('source_raw_text') is not None and message.get('transcription') == message.get('ocr_text_normalized'))
    if trusted and transcript and strip_media_placeholders(transcript) and raw.endswith(transcript):
        head = raw[:len(raw) - len(transcript)]
        return _SCOPE_MEDIA.sub(lambda m: ' ' * len(m.group(0)), head) + transcript
    if not tagged and media_business_text(message, images_present=False)[1] != 'MEDIA_CAPTION':
        return raw
    return None


def _sanitize_query_text(raw: str) -> str:
    return _CONTROL_CHAR_RE.sub('', raw).strip()


def _split_query_chunks(text: str, *, max_len: int = _CHUNK_MAX_LEN, overlap: int = _CHUNK_OVERLAP) -> list[tuple[int, str]]:
    if len(text) <= _MAX_SINGLE_QUERY_LEN:
        return [(0, text)]
    chunks: list[tuple[int, str]] = []
    n = len(text)
    pos = 0
    while pos < n:
        limit = min(n, pos + max_len)
        end = limit
        aligned_nl = False
        if limit < n:
            nl = text.rfind('\n', pos + max_len // 2, limit)
            if nl >= pos:
                end = nl + 1
                aligned_nl = True
            else:
                sep = max(
                    (text.rfind(ch, pos + (max_len * 3) // 4, limit) for ch in (' ', '\t', '，', ',', '；', ';')),
                    default=-1,
                )
                if sep >= pos:
                    end = sep + 1
        chunk = text[pos:end]
        if chunk.strip():
            chunks.append((pos, chunk))
        if end >= n:
            break
        pos = end if aligned_nl else max(pos + 1, end - min(overlap, max_len // 4))
    return chunks


def _merge_chunk_matches(chunk_results: list[tuple[int, list]]) -> list[dict]:
    merged: dict[tuple, dict] = {}
    order: list[tuple] = []
    for offset, hits in chunk_results:
        for hit in hits:
            if not isinstance(hit, dict):
                continue
            item = dict(hit)
            start = item.get('start')
            end = item.get('end')
            has_span = type(start) is int and type(end) is int
            if has_span and offset:
                item['start'] = start + offset
                item['end'] = end + offset
            ident = item.get('entity_id') or item.get('primary_key') or item.get('code') or item.get('entity_code') or item.get('bond_code') or item.get('name')
            key = (
                item.get('entity_type'),
                ident,
                item.get('start') if has_span else None,
                item.get('end') if has_span else None,
                None if has_span else item.get('text'),
            )
            prev = merged.get(key)
            if prev is None:
                merged[key] = item
                order.append(key)
            else:
                try:
                    score = 'es_score' if item.get('entity_type') == 'plan' and 'es_score' in item else 'score'
                    if float(item.get(score) or 0.0) > float(prev.get(score) or 0.0):
                        merged[key] = item
                except (TypeError, ValueError):
                    pass
    return [merged[k] for k in order]


def _query_spans(raw, domain, message):
    """只裁剪检索证据，不决定成交、方向、账户归属或修改。位置统一相对消息正文。"""
    profile = extract_identity_profile(message)
    sent = message.get('message_direction') == 'sent'
    spot = domain == 'spot_bond'
    label_pattern = _ACCOUNT_LABEL
    if not spot:
        # 复用资金工作流的角色词法。不知道借贷方归属时，不把未知账户交给本方计划索引。
        from huaxia.context_amendments import am_account_label_pattern, am_labeled_account_field
        label_pattern = re.compile(am_account_label_pattern(profile).pattern + _LABEL_TAIL + '|' + _ACCOUNT_LABEL.pattern)
    # 按类型收集原文区间，跨类型的空隙用等长空白隔开，实际命中的位置仍指向原文。
    parts = {}
    peer = str(message.get('counterparty_institution') or '').strip()

    def add(kind, start, end):
        part = raw[start:end]
        if len(part.strip()) >= 2:
            parts.setdefault(kind, []).append((start, end))

    def ordinary(start, end, *, party=False, known_own=False):
        text = raw[start:end].strip()
        if not text or _NON_BUSINESS.match(text):
            return
        product = bool(_PRODUCT_SPAN.search(text))
        own = classify_institution_tier(text, profile) if party or product else 0
        if product or (party and own and re.search(r'\d', text)):
            # 账户与券在同一分句出现时只把券名/券码送入 bond。
            own_side = bool(own or known_own or (
                sent and not party and not re.search(r'对手|对方|给你|发给|贵方|你方', text)
            ))
            if not party and (_BOND_SPAN.search(text) or _ORG_SPAN.search(text)):
                for tok in _BOND_TOKEN.finditer(raw, start, end):
                    if _PRODUCT_SPAN.search(tok[0]):
                        # 现券：发件默认本方的推断不得把 Tier 0 外部产品送 plan。
                        if own_side and not (spot and _explicit_external_account(tok[0], profile)):
                            add('plan', tok.start(), tok.end())
                    elif _BOND_SPAN.search(tok[0]):
                        add('bond', tok.start(), tok.end())
                    elif _ORG_SPAN.search(tok[0]) and not classify_institution_tier(tok[0], profile):
                        add('org', tok.start(), tok.end())
            elif own_side and not (spot and not own and _explicit_external_account(text, profile)):
                add('plan', start, end)
            return
        if party:
            if not own and _ORG_SPAN.search(text):
                add('org', start, end)
        elif not spot and _ORG_SPAN.search(text) and not _BOND_SPAN.search(text):
            add('org', start, end)
        elif _BOND_SPAN.search(text):
            add('bond', start, end)

    def party_segment(start, end, known_own):
        """现券转让句的买卖方段可能紧贴券码/券名（如「240210 卖给X」左侧只有券码）。
        先把纯券 token 送 bond，再把剩余区间按买卖方处理；户名仍按 Tier 规则判定是否进 plan。"""
        if not spot:
            ordinary(start, end, party=True, known_own=known_own)
            return
        keep = []
        for tok in _BOND_TOKEN.finditer(raw, start, end):
            word = tok[0]
            if (_BOND_SPAN.search(word) and not _PRODUCT_SPAN.search(word) and not _ORG_SPAN.search(word)
                    and not classify_institution_tier(word, profile)):
                add('bond', tok.start(), tok.end())
            else:
                keep.append(tok)
        if keep:
            ordinary(keep[0].start(), keep[-1].end(), party=True, known_own=known_own)

    def segment(start, end):
        if start >= end:
            return
        sides = list(_SIDE_LABEL.finditer(raw, start, end))
        transfer = _TRANSFER.search(raw, start, end)
        if sides:
            ordinary(start, sides[0].start())
            for i, side in enumerate(sides):
                right = sides[i+1].start() if i+1 < len(sides) else end
                known_own = bool(peer and peer in raw and peer not in raw[side.end():right])
                ordinary(side.end(), right, party=True, known_own=known_own)
        elif transfer:
            before = raw[start:transfer.start()].rstrip()
            left = start + max(before.rfind(' '), before.rfind('\t')) + 1
            ordinary(start, left)
            first = raw[left:transfer.start()]
            last = raw[transfer.end():end]
            party_segment(left, transfer.start(), bool(peer and peer in last and peer not in first))
            party_segment(transfer.end(), end, bool(peer and peer in first and peer not in last))
        else:
            ordinary(start, end)

    # 纯报价、券单保留原有分块和重叠区。未指明归属的产品不作为对手产品送检。
    if not any(pattern.search(raw) for pattern in (label_pattern, _SIDE_LABEL, _TRANSFER, _PRODUCT_SPAN)):
        has_org = bool(_ORG_SPAN.search(raw))
        has_bond = bool(_BOND_SPAN.search(raw))
        if not spot and has_org and not has_bond:
            return [('org', 0, raw)]
        if spot or not has_org or not any(ch in raw for ch in '\n,，;；。'):
            return [('bond', 0, raw)]
    for m in _CLAUSE.finditer(raw):
        labels = list(label_pattern.finditer(raw, m.start(), m.end()))
        segment(m.start(), labels[0].start() if labels else m.end())
        for idx, label in enumerate(labels):
            end = labels[idx+1].start() if idx+1 < len(labels) else m.end()
            own = label['party'] in ('本方', '我方', '我司', '本家')
            if spot:
                # 我方/贵方以当前发言人为基准，与资金口径一致：收到的消息里「我方」是对手，「贵方/对方」是本方。
                value = raw[label.end():end].strip()
                direction = message.get('message_direction')
                if direction == 'received':
                    own = not own
                    if (not own and label['party'] == '本方'
                            and classify_institution_tier(value, profile) >= 1):
                        # 对手转发本方模板的单侧「本方户」，以本方产品证据识别。
                        own = True
                if own and label['slot'] != '机构' and _explicit_external_account(value, profile):
                    continue
                if not own and label['slot'] == '机构' and classify_institution_tier(value, profile):
                    continue
            if not spot:
                role = label[1] or label['party']
                role = {'我司': '我方', '本家': '本方', '交易对手': '对手', '贵方': '你方'}.get(role, role)
                account = am_labeled_account_field(role, message, value=raw[label.end():end])
                if not account:
                    continue
                own = account == 'our_account_raw'
            if label['slot'] == '机构':
                if not own:
                    add('org', label.end(), end)
            elif own:
                add('plan', label.end(), end)
    queries = []
    for kind, ranges in parts.items():
        start = ranges[0][0]
        cursor = start
        fragments = []
        for a, b in ranges:
            fragments.append(re.sub(r'[^\n\t]', ' ', raw[cursor:a]))
            fragments.append(raw[a:b])
            cursor = b
        grouped = ''.join(fragments)
        queries.append((kind, start + len(grouped) - len(grouped.lstrip()), grouped.strip()))
    return queries


def _typed_matches(service, domain, message, raw):
    results, failed = [], set()
    for kind, base, part in _query_spans(raw, domain, message):
        if kind in failed:
            continue
        for offset, chunk in _split_query_chunks(part):
            offset += len(chunk) - len(chunk.lstrip())
            chunk = chunk.strip()
            query = {'text': chunk, 'entity_types': [kind], 'size': 40}
            try:
                cached = getattr(service, 'fuzzy_match_cached', None)
                answer = (cached(query, respect_circuit_breaker=True)
                          if callable(cached) else service.fuzzy_match(query))
                matches = answer.get('matches') or []
            except (OSError, ValueError, TypeError, AttributeError, RuntimeError):
                failed.add(kind)
                break
            # 旧服务实现或缓存即使返回混合类型，也不能越过调用方的角色边界。
            allowed = ('institution', 'org') if kind == 'org' else (kind,)
            hits = []
            for row in matches:
                if not isinstance(row, dict) or row.get('entity_type') not in allowed:
                    continue
                start, end = row.get('start'), row.get('end')
                if type(start) is int and type(end) is int:
                    if not 0 <= start < end <= len(chunk):
                        continue
                    origin = base + offset
                    if raw[origin + start:origin + end] != chunk[start:end]:
                        continue
                row = dict(row, entity_type='institution') if kind == 'org' else row
                hits.append(row)
            results.append((base + offset, hits))
    return _merge_chunk_matches(results), failed


def effective_ocr_message(message, result):
    """将本轮工作流的转录提供给主数据查询和出站视图，保留聊天原文。"""
    if not isinstance(message, dict) or not isinstance(result, dict):
        return message
    analysis = result.get('message_analysis')
    analysis = analysis if isinstance(analysis, dict) else {}
    if result.get('processing_status') == 'security_blocked' or analysis.get('ignored_reason'):
        return message
    state = result.get('state')
    sources = state.get('sources') if isinstance(state, dict) else None
    current = sources.get(str(message.get('message_id') or '')) if isinstance(sources, dict) else None
    current = current if isinstance(current, dict) else {}
    text = (analysis.get('ocr_text_normalized') or analysis.get('transcription')
            or current.get('ocr_text_normalized') or current.get('transcription')
            or result.get('ocr_text_normalized'))
    if not isinstance(text, str) or not text.strip():
        return message
    text = text.strip()
    # 与工作流使用同一套附件标识。先去掉路径，避免把文件名误当成已附上的转录。
    body, _ = media_business_text(message, images_present=True)
    caption = str(body.get('raw_text') or '').strip()
    original = message.get('source_raw_text')
    if original is None:
        original = str(message.get('raw_text') or '')
    # 有占位符的原始图注可恰好与转录相同。保留图注位置，转录只附加一次。
    appended = bool(message.get('ocr_text_normalized') == text or message.get('transcription') == text)
    same_suffix = caption == text or caption.endswith('\n' + text)
    has_picture = bool(has_media_placeholder(message.get('raw_text')) or message.get('content_type') in ('image', 'mixed')
                       or message.get('attachments') or message.get('original_images') or message.get('images_present'))
    if same_suffix and (appended or not has_picture):
        combined = caption
    else:
        combined = (caption + '\n' + text).strip()
    return dict(message, source_raw_text=original, raw_text=combined,
                ocr_text_normalized=text, transcription=text)


def workflow_candidates(service, domain, message, history):
    original = str(message.get('raw_text') or '')
    raw = _sanitize_query_text(original)
    query_raw = _media_query_text(message, raw) if raw else None
    if (not raw or query_raw is None or service is None or getattr(service, 'business_disabled', False) is True
            or not (callable(getattr(service, 'fuzzy_match_cached', None)) or callable(getattr(service, 'fuzzy_match', None)))
            or _is_pure_ack_or_chitchat(raw)
            or scan_prompt_input({'message': message, 'history': history})['verdict'] == 'block'):
        return None
    matches, failed = _typed_matches(service, domain, message, query_raw)
    warnings = [{'code': 'MASTER_LOOKUP_UNAVAILABLE', 'entity_types': [kind]} for kind in sorted(failed)]
    source = original if domain == 'spot_bond' else original.strip()
    if raw != source:
        positions = [i for i, ch in enumerate(source) if not _CONTROL_CHAR_RE.match(ch)]
        cleaned = _CONTROL_CHAR_RE.sub('', source)
        first = len(cleaned) - len(cleaned.lstrip())
        positions = positions[first:first + len(raw)]
        for row in matches:
            start, end = row.get('start'), row.get('end')
            if type(start) is int and type(end) is int and 0 <= start < end <= len(raw):
                row['start'], row['end'] = positions[start], positions[end-1] + 1
                row['text'] = source[row['start']:row['end']]
    if domain != 'spot_bond':
        result = {'records': [], 'fuzzy_matches': matches}
        if warnings:
            result['es_warnings'] = warnings
        return result
    records = [
        {**hit, 'bond_code': hit.get('bond_code') or hit.get('code') or hit.get('entity_code'),
         'bond_name': hit.get('bond_name') or hit.get('short_name') or hit.get('name')}
        for hit in matches if hit['entity_type'] == 'bond'
    ]
    products = []
    for row in matches:
        if row['entity_type'] != 'plan':
            continue
        start, end = row.get('start'), row.get('end')
        if type(start) is not int or type(end) is not int or not 0 <= start < end <= len(source):
            continue
        candidate = {k: row[k] for k in (
            'entity_type', 'entity_id', 'primary_key', 'entity_version', 'standard_name', 'full_name',
            'short_name', 'matched_on', 'matched_value', 'aliases', 'es_score', 'score', 'active', 'reviewed', 'status',
        ) if k in row}
        products.append({**candidate, 'message_id': str(message.get('message_id') or ''), 'start': start, 'end': end,
                         'text': original[start:end]})
    result = {'records': records}
    if warnings:
        result['es_warnings'] = warnings
    if 'plan' in failed:
        result.update(product_candidates=[], product_status='unavailable')
    elif products:
        result.update(product_candidates=products, product_status='available')
    return result if records or products or warnings else None
