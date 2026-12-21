"""外部 IM 采集端单条消息事件（go-cqhttp / OneBot v11 风格）的校验与规范化。

一次 POST /v1/messages 只承载一条聊天消息事件。本模块只做纯函数校验与转换，不碰会话状态：
- 会话：私聊 = 本账号 + 对方（`{self_id}:private:{peer_id}`），群聊 = 本账号 + 群（`{self_id}:group:{group_id}`）；
- 方向：post_type=message_sent 或 user_id == self_id 为我方发出（sent），否则对方发来（received）；
- 顺序：time（发送时间）+ message_seq（会话内随发送时间严格递增的序号），消费按 (time_ms, message_seq) 排序；
- 消息段：text / at / face / reply / image / record / video / file，其余类型忽略；也接受 CQ 码字符串。
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import re

from huaxia.identity import normalize_identity_profile, resolve_sender_party

MESSAGE_POST_TYPES = ('message', 'message_sent')
IGNORED_POST_TYPES = ('meta_event', 'notice', 'request')
MESSAGE_TYPES = ('private', 'group')
MEDIA_SEGMENT_TYPES = ('image', 'record', 'video', 'file')
MAX_TEXT_CHARS = 16000
MAX_SEGMENTS = 500
MAX_ATTACHMENTS = 16
_CST = timezone(timedelta(hours=8))
_SHA_RE = re.compile(r'^[a-f0-9]{64}$')
_CQ_RE = re.compile(r'\[CQ:([A-Za-z0-9_.-]+)((?:,[^\[\]]*)?)\]')
_MIN_MS = int(datetime(2000, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
_MAX_MS = int(datetime(2100, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)


class ImEventError(ValueError):
    """事件不合法（HTTP 422），str(exc) 即错误码。"""


def _ident(value, code: str, *, required: bool = True) -> str | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        if required:
            raise ImEventError(f'{code}_REQUIRED')
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ImEventError(f'{code}_INVALID')
    s = str(value).strip()
    if len(s) > 128 or any(ord(ch) < 32 or ch == '\x7f' for ch in s):
        raise ImEventError(f'{code}_INVALID')
    return s


def parse_time_ms(value) -> int:
    """time：Unix 秒（go-cqhttp，可带小数）、Unix 毫秒（>= 1e11）或带时区的 ISO 8601。"""
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ImEventError('TIME_REQUIRED')
    if isinstance(value, bool):
        raise ImEventError('TIME_INVALID')
    num = None
    if isinstance(value, (int, float)):
        num = float(value)
    elif isinstance(value, str) and re.fullmatch(r'\d{9,16}(?:\.\d+)?', value.strip()):
        num = float(value.strip())
    if num is not None:
        ms = int(round(num * 1000)) if num < 1e11 else int(num)
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.strip().replace('Z', '+00:00'))
        except ValueError:
            raise ImEventError('TIME_INVALID') from None
        if dt.tzinfo is None or dt.utcoffset() is None:
            raise ImEventError('TIME_TZ_REQUIRED')
        # 先拆整秒与毫秒，避免浮点时间在毫秒边界被截到上一毫秒。
        ms = int(dt.replace(microsecond=0).timestamp()) * 1000 + dt.microsecond // 1000
    else:
        raise ImEventError('TIME_INVALID')
    if not _MIN_MS <= ms <= _MAX_MS:
        raise ImEventError('TIME_INVALID')
    return ms


def _parse_seq(value) -> int:
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ImEventError('MESSAGE_SEQ_REQUIRED')
    if isinstance(value, bool):
        raise ImEventError('MESSAGE_SEQ_INVALID')
    if isinstance(value, str) and re.fullmatch(r'\d{1,19}', value.strip()):
        value = int(value.strip())
    if not isinstance(value, int) or not 0 <= value < (1 << 63):
        raise ImEventError('MESSAGE_SEQ_INVALID')
    return value


def _cq_unescape(s: str, *, param: bool) -> str:
    s = s.replace('&#91;', '[').replace('&#93;', ']')
    if param:
        s = s.replace('&#44;', ',')
    return s.replace('&amp;', '&')


def parse_cq_string(text: str) -> list[dict]:
    """CQ 码字符串 → 消息段数组（go-cqhttp 的 string 上报格式）。"""
    segs: list[dict] = []
    pos = 0
    for m in _CQ_RE.finditer(text):
        if m.start() > pos:
            segs.append({'type': 'text', 'data': {'text': _cq_unescape(text[pos:m.start()], param=False)}})
        data: dict = {}
        for part in (m.group(2) or '').split(',')[1:]:
            if '=' in part:
                k, v = part.split('=', 1)
                data[k.strip()] = _cq_unescape(v, param=True)
        segs.append({'type': m.group(1).lower(), 'data': data})
        pos = m.end()
    if pos < len(text):
        segs.append({'type': 'text', 'data': {'text': _cq_unescape(text[pos:], param=False)}})
    return segs


def _file_ref(raw) -> tuple[str | None, str]:
    """消息段里的 file 引用 → (file_id 或 None, 原始引用串)。file_id 即 POST /v1/files 返回的 sha256。"""
    ref = str(raw or '').strip()
    low = ref.lower()
    if low.startswith('sha256:'):
        low = low[7:]
    return (low if _SHA_RE.match(low) else None), ref[:512]


def _segments_from_event(event: dict) -> list[dict]:
    msg = event.get('message')
    if msg is None:
        msg = event.get('raw_message')
    if isinstance(msg, str):
        return parse_cq_string(msg)
    if isinstance(msg, list):
        if len(msg) > MAX_SEGMENTS:
            raise ImEventError('MESSAGE_SEGMENTS_TOO_MANY')
        out = []
        for seg in msg:
            if not isinstance(seg, dict) or not isinstance(seg.get('type'), str):
                raise ImEventError('MESSAGE_SEGMENT_INVALID')
            data = seg.get('data') if seg.get('data') is not None else {}
            if not isinstance(data, dict):
                raise ImEventError('MESSAGE_SEGMENT_INVALID')
            out.append({'type': seg['type'].strip().lower(), 'data': data})
        return out
    if msg is None:
        raise ImEventError('MESSAGE_REQUIRED')
    raise ImEventError('MESSAGE_INVALID')


def _digest_segments(segs: list[dict]) -> dict:
    texts: list[str] = []
    attachments: list[dict] = []
    reply: dict | None = None
    ignored: list[str] = []
    for seg in segs:
        t, d = seg['type'], seg['data']
        if t == 'text':
            texts.append(str(d.get('text') if d.get('text') is not None else ''))
        elif t == 'at':
            qq = str(d.get('qq') or '').strip()
            name = str(d.get('name') or '').strip() or ('全体成员' if qq == 'all' else qq)
            if name:
                texts.append(f'@{name} ')
        elif t == 'face':
            continue
        elif t == 'reply':
            if reply is None:
                rid = _ident(d.get('id'), 'REPLY_ID')
                reply = {'id': rid}
                snap_text = d.get('text')
                if snap_text is not None:
                    if not isinstance(snap_text, str) or len(snap_text) > MAX_TEXT_CHARS:
                        raise ImEventError('REPLY_TEXT_INVALID')
                    reply['text'] = snap_text
                if d.get('time') is not None:
                    reply['time_ms'] = parse_time_ms(d.get('time'))
                if d.get('user_id') is not None:
                    reply['user_id'] = _ident(d.get('user_id'), 'REPLY_USER_ID')
        elif t in MEDIA_SEGMENT_TYPES:
            fid, ref = _file_ref(d.get('file') if d.get('file') is not None else d.get('file_id'))
            name = str(d.get('name') or d.get('file_name') or '').strip()[:255]
            attachments.append({'type': t, 'file_id': fid, 'ref': ref, 'name': name})
        else:
            ignored.append(t[:32])
    if len(attachments) > MAX_ATTACHMENTS:
        raise ImEventError('ATTACHMENTS_TOO_MANY')
    raw_text = ''.join(texts)
    if not raw_text.strip():
        raw_text = ''
    if len(raw_text) > MAX_TEXT_CHARS:
        raise ImEventError('TEXT_TOO_LONG')
    return {'raw_text': raw_text, 'attachments': attachments, 'reply': reply, 'ignored_segment_types': ignored}


def normalize_event(event: dict, *, identity_profile=None) -> dict:
    """校验一条消息事件并规范化。非消息事件返回 {'ignored': True, 'post_type': ...}。"""
    if not isinstance(event, dict):
        raise ImEventError('EVENT_OBJECT_REQUIRED')
    post_type = event.get('post_type')
    if post_type is None or not isinstance(post_type, str) or not post_type.strip():
        raise ImEventError('POST_TYPE_REQUIRED')
    post_type = post_type.strip()
    if post_type in IGNORED_POST_TYPES:
        return {'ignored': True, 'post_type': post_type}
    if post_type not in MESSAGE_POST_TYPES:
        raise ImEventError('POST_TYPE_INVALID')
    message_type = event.get('message_type')
    if message_type not in MESSAGE_TYPES:
        raise ImEventError('MESSAGE_TYPE_INVALID')
    self_id = _ident(event.get('self_id'), 'SELF_ID')
    message_id = _ident(event.get('message_id'), 'MESSAGE_ID')
    user_id = _ident(event.get('user_id'), 'USER_ID')
    time_ms = parse_time_ms(event.get('time'))
    seq = _parse_seq(event.get('message_seq'))
    sender = event.get('sender') if isinstance(event.get('sender'), dict) else {}
    sender_name = str(sender.get('card') or sender.get('nickname') or '').strip()[:128]
    sender_org = str(sender.get('org') or sender.get('institution') or event.get('sender_org') or '').strip()[:128]
    transport_sent = post_type == 'message_sent' or user_id == self_id
    eff_profile = identity_profile if identity_profile is not None else event.get('identity_profile')
    raw_role = (
        event.get('sender_party_role')
        or sender.get('party_role')
        or ('sent' if post_type == 'message_sent' else None)
        or sender.get('role')
        or event.get('message_direction')
    )
    resolved_dir, resolved_role = resolve_sender_party(
        sender_id=user_id,
        sender_name=sender_name,
        sender_org=sender_org,
        self_id=self_id,
        raw_role=raw_role,
        profile=eff_profile,
    )
    if resolved_dir in ('sent', 'received'):
        direction = resolved_dir
        sender_party_role = (
            resolved_role
            if resolved_role != 'unknown'
            else ('own_trader' if direction == 'sent' else 'counterparty')
        )
    else:
        direction = 'sent' if transport_sent else 'received'
        sender_party_role = 'own_trader' if transport_sent else 'counterparty'
    group_id = None
    group_name = ''
    if message_type == 'group':
        group_id = _ident(event.get('group_id'), 'GROUP_ID')
        group_name = str(event.get('group_name') or '').strip()[:128]
        peer_id = group_id
        session_id = f'{self_id}:group:{group_id}'
        peer_name = group_name or group_id
    else:
        if transport_sent:
            peer_id = _ident(event.get('target_id'), 'TARGET_ID')
            if peer_id == self_id:
                raise ImEventError('TARGET_ID_INVALID')
            peer_name = str(event.get('target_name') or '').strip()[:128] or peer_id
        else:
            peer_id = user_id
            peer_name = sender_name or peer_id
        session_id = f'{self_id}:private:{peer_id}'
    segs = _segments_from_event(event)
    body = _digest_segments(segs)
    has_image = any(a['type'] == 'image' for a in body['attachments'])
    if not body['raw_text'] and not body['attachments']:
        raise ImEventError('MESSAGE_CONTENT_EMPTY')
    if has_image:
        content_type = 'mixed' if body['raw_text'] else 'image'
    elif body['raw_text']:
        content_type = 'text'
    else:
        content_type = 'file'
    domain = event.get('domain')
    if domain is not None:
        if not isinstance(domain, str) or domain.strip().lower() not in ('spot_bond', 'money_market', 'auto'):
            raise ImEventError('DOMAIN_INVALID')
        d_low = domain.strip().lower()
        domain = None if d_low == 'auto' else d_low
    target_parser = event.get('target_parser') if event.get('target_parser') is not None else event.get('parser')
    if target_parser is not None:
        if not isinstance(target_parser, str) or target_parser.strip().lower() not in (
            'bond_parser', 'repo_parser', 'bond', 'repo', 'spot_bond', 'money_market', 'auto'
        ):
            raise ImEventError('TARGET_PARSER_INVALID')
        tp_low = target_parser.strip().lower()
        if tp_low in ('bond_parser', 'bond', 'spot_bond'):
            target_parser = 'bond_parser'
        elif tp_low in ('repo_parser', 'repo', 'money_market'):
            target_parser = 'repo_parser'
        else:
            target_parser = 'auto'
    collector_id = _ident(
        event.get('collector_id') if event.get('collector_id') is not None else event.get('source_id'),
        'COLLECTOR_ID',
        required=False,
    )
    vision = event.get('vision')
    if vision is not None and vision not in ('on', 'off', 'auto'):
        raise ImEventError('VISION_MODE_INVALID')
    internal_id = f'{session_id}:{message_id}'
    reply = body['reply']
    if reply is not None:
        reply['internal_id'] = f"{session_id}:{reply['id']}"
        if reply['internal_id'] == internal_id:
            reply = None
    result = {
        'ignored': False,
        'post_type': post_type,
        'message_type': message_type,
        'sub_type': str(event.get('sub_type') or '')[:32],
        'self_id': self_id,
        'self_name': str(event.get('self_name') or '').strip()[:128],
        'message_id': message_id,
        'internal_message_id': internal_id,
        'user_id': user_id,
        'sender_name': sender_name,
        'group_id': group_id,
        'group_name': group_name,
        'peer_id': peer_id,
        'peer_name': peer_name,
        'direction': direction,
        'message_direction': direction,
        'sender_party_role': sender_party_role,
        'session_id': session_id,
        'time_ms': time_ms,
        'message_time': datetime.fromtimestamp(time_ms / 1000, _CST).isoformat(timespec='milliseconds'),
        'message_seq': seq,
        'raw_text': body['raw_text'],
        'content_type': content_type,
        'attachments': body['attachments'],
        'reply': reply,
        'ignored_segment_types': body['ignored_segment_types'],
        'domain': domain,
        'target_parser': target_parser,
        'collector_id': collector_id,
        'vision': vision,
    }
    result['immutable_sha256'] = event_digest(result)
    return result


def event_digest(ev: dict, *, sequence=None, time_ms=None) -> str:
    """只比对不可变业务字段。旧采集端未提供的序号、时间由首次登记口径决定。"""
    immutable = {key: ev[key] for key in (
        'post_type', 'message_type', 'self_id', 'message_id', 'user_id', 'peer_id', 'raw_text',
    )}
    immutable.update(
        time_ms=ev['time_ms'] if time_ms is None else time_ms,
        message_seq=ev['message_seq'] if sequence is None else sequence,
        attachments=[[a['type'], a['file_id'] or a['ref']] for a in ev['attachments']],
        reply=ev['reply']['id'] if ev.get('reply') else None,
    )
    return hashlib.sha256(json.dumps(immutable, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()


def repair_digest(ev, missing, sequence):
    """允许更正缺件位置的内容摘要，保留文本、引用、文件类别与其他附件的原始身份。"""
    items = [{**item, 'file_id': 'missing'} if index in missing else item
             for index, item in enumerate(ev['attachments'])]
    return event_digest({**ev, 'attachments': items}, sequence=sequence)


def legacy_event(body: dict, now_ms: int, *, identity_profile=None) -> dict:
    """只为无序号的旧上报补默认值。文本、引用、文件和时间仍走协议解析。"""
    event = dict(body)
    if identity_profile is not None and event.get('identity_profile') is None:
        event['identity_profile'] = normalize_identity_profile(identity_profile)
    event.setdefault('post_type', 'message')
    if event.get('message_direction') == 'sent':
        event['post_type'] = 'message_sent'
    if event.get('message_type') is None:
        event['message_type'] = 'group' if event.get('group_id') is not None else 'private'
    if event.get('self_id') is None:
        event['self_id'] = body.get('source_account_id') or '华夏资金交易员'
    if event.get('user_id') is None:
        event['user_id'] = body.get('sender_id') or (
            event['self_id'] if event['post_type'] == 'message_sent' else '对手方资金台')
    if event['post_type'] == 'message_sent' and event.get('target_id') is None:
        event['target_id'] = event['user_id'] if event['user_id'] != event['self_id'] else '对手方资金台'
    if event.get('time') is None:
        event['time'] = now_ms
    event['message_seq'] = 1
    if event.get('message') is None and event.get('raw_message') is None:
        event['message'] = body.get('raw_text')
    return event


def legacy_scope(body, ev):
    """显式指定的旧会话保留独立上下文，缺省会话与补齐序号后的标准事件共享登记键。"""
    default = f"{ev['self_id']}-{ev['peer_id']}"
    sid = str(body.get('session_id') or body.get('conversation_id') or default).strip() or default
    if sid in (default, ev['session_id']):
        return sid, ev['internal_message_id']
    key = hashlib.sha256(json.dumps([sid, ev['message_id']]).encode()).hexdigest()
    return sid, 'legacy-' + key


def build_repo_raw_event(event: dict, ev: dict) -> dict:
    """复用解析入口校验后的毫秒、引用和附件标识，重试也只携带标准消息段。"""
    parts = []
    attachments = iter(ev['attachments'])
    reply = ev.get('reply')
    for seg in _segments_from_event(event):
        kind = seg['type'].lower()
        if kind == 'text':
            data = {'text': str(seg['data'].get('text') or '')}
        elif kind == 'reply' and reply:
            data = {k: reply[k] for k in ('id', 'text', 'user_id') if k in reply}
            if 'time_ms' in reply:
                data['time'] = reply['time_ms']
            reply = None
        elif kind in MEDIA_SEGMENT_TYPES:
            attachment = next(attachments)
            # 采集端可使用自有文件编号。入库校验使用内容摘要，原始消息保留其文件编号。
            file_id = str(seg['data'].get('file_id') or '').strip()
            if not file_id or '://' in file_id:
                file_id = attachment['file_id'] or ''
            data = {'file_id': file_id}
        else:
            continue
        parts.append({'type': kind, 'data': data})
    raw = {k: ev[k] for k in ('post_type', 'message_type', 'self_id', 'message_id', 'message_seq', 'user_id', 'group_id')}
    if isinstance(event.get('sender'), dict):
        raw['sender'] = {k: event['sender'][k] for k in ('user_id', 'nickname', 'card') if k in event['sender']}
    return {**raw, 'time': ev['time_ms'], 'message': parts}


def build_dispatch_payload(
    ev: dict,
    domain: str,
    *,
    route_decision: dict | None = None,
    identity_profile=None,
) -> dict:
    """规范化事件 → 会话引擎入站消息（parse_message 的 payload）。附件只带 file_id，消费时再取字节。"""
    direction = ev.get('message_direction') or ev['direction']
    sender_party_role = ev.get('sender_party_role') or ('own_trader' if direction == 'sent' else 'counterparty')
    if identity_profile is not None:
        r_dir, r_role = resolve_sender_party(
            sender_id=ev.get('user_id'),
            sender_name=ev.get('sender_name'),
            self_id=ev.get('self_id'),
            raw_role=ev.get('sender_party_role') if ev.get('sender_party_role') == 'broker' else (
                'sent' if ev.get('post_type') == 'message_sent' else None
            ),
            profile=identity_profile,
        )
        if r_dir in ('sent', 'received'):
            direction = r_dir
            sender_party_role = r_role if r_role != 'unknown' else (
                'own_trader' if direction == 'sent' else 'counterparty'
            )
    payload = {
        'domain': domain,
        'session_id': ev['session_id'],
        'conversation_id': ev['session_id'],
        'conversation_type': 'group' if ev['message_type'] == 'group' else 'single',
        'message_id': ev['internal_message_id'],
        'role': direction,
        'message_direction': direction,
        'sender_party_role': sender_party_role,
        'our_party': ev['self_name'] or ev['self_id'],
        'counterparty': ev['peer_name'],
        'sender_id': ev['user_id'],
        'message_time': ev['message_time'],
        'raw_text': ev['raw_text'],
        'content_type': ev['content_type'],
        'source_sequence': ev['message_seq'],
        'source_text_complete': True,
        'attachments': [dict(a) for a in ev['attachments']],
        'im': {
            'self_id': ev['self_id'], 'message_type': ev['message_type'], 'message_id': ev['message_id'],
            'user_id': ev['user_id'], 'group_id': ev['group_id'], 'peer_id': ev['peer_id'],
            'time_ms': ev['time_ms'], 'message_seq': ev['message_seq'], 'sender_name': ev['sender_name'],
            'collector_id': ev.get('collector_id'), 'sender_party_role': sender_party_role,
        },
    }
    if identity_profile is not None:
        payload['identity_profile'] = normalize_identity_profile(identity_profile)
    if ev.get('collector_id'):
        payload['collector_id'] = ev['collector_id']
    if route_decision is not None:
        payload['route_decision'] = dict(route_decision)
    if ev.get('vision'):
        payload['vision'] = ev['vision']
    reply = ev.get('reply')
    if reply:
        payload['reply_to_message_id'] = reply['internal_id']
        if 'text' in reply:
            snap = {'message_id': reply['internal_id'], 'raw_text': reply['text'], 'content_type': 'text'}
            if reply.get('user_id'):
                rep_dir, rep_role = resolve_sender_party(
                    sender_id=reply['user_id'],
                    self_id=ev['self_id'],
                    profile=identity_profile,
                )
                snap['message_direction'] = 'sent' if rep_dir == 'sent' else 'received'
                if rep_role != 'unknown':
                    snap['sender_party_role'] = rep_role
            if reply.get('time_ms'):
                snap['message_time'] = datetime.fromtimestamp(reply['time_ms'] / 1000, _CST).isoformat(timespec='milliseconds')
            payload['reply_snapshot'] = snap
    return payload
