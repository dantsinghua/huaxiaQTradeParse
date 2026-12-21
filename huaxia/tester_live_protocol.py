"""仅用于已授权的联网测试来源。保留原始消息身份，不采纳上报的解析路由。"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import re
import time
from urllib.parse import quote

from huaxia.im_protocol import (
    IGNORED_POST_TYPES, MAX_ATTACHMENTS, MAX_SEGMENTS, MEDIA_SEGMENT_TYPES, MESSAGE_POST_TYPES,
    ImEventError, _ident, _parse_seq, normalize_event,
)
from huaxia.media_store import FileUploadError, MediaStore, parse_upload
from huaxia.terminal_messages import private_context_rows


def verify_qtrade_webhook(headers, raw_body: bytes, app_secrets: dict[str, str],
                          *, request_target: str = '/v1/messages') -> str:
    """验证 QTrade 专用联测消息入口。无此协议头才交还原认证路径。"""
    fields = {}
    for key, value in (headers or {}).items():
        key = key.lower()
        if key.startswith('x-qt-webhook-'):
            if key in fields or not isinstance(value, str):
                raise PermissionError('UNAUTHORIZED')
            fields[key] = value.strip()
    if not fields:
        return ''
    app = fields.get('x-qt-webhook-appid', '')
    stamp = fields.get('x-qt-webhook-timestamp', '')
    nonce = fields.get('x-qt-webhook-nonce', '')
    signature = fields.get('x-qt-webhook-signature', '')
    secret = app_secrets.get(app) if app_secrets else None
    if (not app or not isinstance(secret, str) or not secret.strip()
            or not isinstance(raw_body, bytes) or not raw_body
            or not re.fullmatch(r'[0-9]{1,11}', stamp) or abs(int(time.time()) - int(stamp)) > 300
            or not re.fullmatch(r'[!-~]{16,64}', nonce)
            or not re.fullmatch(r'v1=[0-9a-f]{64}', signature)):
        raise PermissionError('UNAUTHORIZED')
    # 发送端按原始参数排序后编码，保留重复键，不做表单解码。
    path, _, query = request_target.partition('?')
    pairs = [part.partition('=')[::2] for part in query.split('&') if part]
    canonical_query = '&'.join(f'{quote(k, safe="")}={quote(v, safe="")}' for k, v in sorted(pairs))
    canonical = '\n'.join(('POST', path, canonical_query, hashlib.sha256(raw_body).hexdigest(), stamp, nonce))
    expected = hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest('v1=' + expected, signature):
        raise PermissionError('UNAUTHORIZED')
    return app


def _declarations(body: dict, fields: tuple[str, ...], code: str) -> str:
    """同一身份有多个声明时逐一比对。返回值只作匹配，不替代接收器认证。"""
    if not isinstance(body, dict):
        raise ImEventError('EVENT_OBJECT_REQUIRED')
    sources = [body]
    if 'event' in body and isinstance(body.get('payload'), dict):
        sources.append(body['payload'])
    values = {
        _ident(src[key], code)
        for src in sources for key in fields if src.get(key) is not None
    }
    if len(values) > 1:
        raise ImEventError(code + '_MISMATCH')
    return next(iter(values), '')


def live_account_id(body: dict) -> str:
    return _declarations(body, ('account_id', 'self_id', 'source_account_id'), 'ACCOUNT_ID')


def live_collector_id(body: dict) -> str:
    return _declarations(body, ('collector_id', 'source_id'), 'COLLECTOR_ID')


def _file_id(data: dict) -> str:
    ids = set()
    for key in ('file_id', 'sha256', 'file'):
        raw = data.get(key)
        if not raw:
            continue
        value = str(raw).strip().lower().removeprefix('sha256:')
        if re.fullmatch('[0-9a-f]{64}', value):
            ids.add(value)
        elif key != 'file':
            raise FileUploadError('FILE_SHA256_INVALID')
    if len(ids) > 1:
        raise FileUploadError('FILE_SHA256_MISMATCH')
    return next(iter(ids), '')


def prepare_live_media(body: dict, media_store: MediaStore) -> dict:
    """将 OneBot 内嵌原始字节交给联测媒体库。后续携带摘要即可，不存储原始编码。"""
    if not isinstance(body, dict) or body.get('post_type') not in MESSAGE_POST_TYPES:
        return body
    segments = body.get('message')
    if not isinstance(segments, list):
        return body
    if len(segments) > MAX_SEGMENTS:
        raise ImEventError('MESSAGE_SEGMENTS_TOO_MANY')
    media = [(i, str(s.get('type')).strip().lower()) for i, s in enumerate(segments)
             if isinstance(s, dict) and str(s.get('type')).strip().lower() in MEDIA_SEGMENT_TYPES]
    if len(media) > MAX_ATTACHMENTS:
        raise ImEventError('ATTACHMENTS_TOO_MANY')
    prepared = list(segments)
    for i, kind in media:
        data = segments[i].get('data')
        if not isinstance(data, dict) or 'data_base64' not in data:
            continue
        encoded = data['data_base64']
        if not isinstance(encoded, str):
            raise FileUploadError('FILE_BASE64_INVALID')
        if media_store is None:
            raise FileUploadError('MEDIA_STORE_UNAVAILABLE', 503)
        if len(encoded) > 4 * ((media_store.max_bytes + 2) // 3):
            raise FileUploadError('FILE_TOO_LARGE', 413)
        try:
            raw = base64.b64decode(encoded.strip(), validate=True)
        except ValueError:
            raise FileUploadError('FILE_BASE64_INVALID') from None
        query = {
            'type': [kind], 'name': [str(data.get('name') or data.get('file_name') or '')],
            'sha256': [_file_id(data)], 'self_id': [live_account_id(body)],
            'message_id': [str(body.get('message_id') or '')],
        }
        if data.get('size') is not None:
            query['size'] = [str(data['size'])]
        upload = parse_upload('application/octet-stream', raw, query)
        saved = media_store.save(upload)
        prepared[i] = {'type': kind, 'data': {'file_id': saved['file_id'], 'name': upload['name']}}
    return {**body, 'message': prepared}


def _media_segment(kind: str, data: dict) -> dict:
    fid = _file_id(data)
    if not fid:
        raise ImEventError('ATTACHMENT_FILE_ID_REQUIRED')
    name = data.get('name') or data.get('file_name') or ''
    return {'type': kind, 'data': {'file_id': fid, 'name': name}}


def _onebot(body: dict, account: str) -> tuple[dict, str]:
    """有序消息保留标准校验。旧采集端可只发 raw_text，并省略发送时刻和序号。"""
    event = {**body, 'self_id': account}
    # 沿用旧采集端的会话优先级。补齐序号再投也应使用首次的业务会话。
    session = _ident(body.get('session_id') or body.get('conversation_id'), 'SESSION_ID', required=False)
    # 部分旧采集端会在重传时仅补上 message_seq，仍沿用原来的字段名。
    legacy = event.get('message_seq') is None or any(
        key in body for key in ('source_account_id', 'sender_id', 'message_direction', 'raw_text'))
    if legacy:
        if event.get('message_seq') is None:
            event['message_seq'] = 0
        event.setdefault('message_type', 'group' if body.get('group_id') is not None else 'private')
        if event.get('user_id') is None:
            event['user_id'] = body.get('sender_id')
        if event.get('post_type') == 'message' and event.get('message_direction') == 'sent':
            event['post_type'] = 'message_sent'
        if event.get('post_type') == 'message_sent':
            if event.get('target_id') is None and str(event['user_id']) != account:
                event['target_id'] = event['user_id']
            event['user_id'] = account
        if event.get('message') is None and event.get('raw_message') is None:
            event['message'] = body.get('raw_text')
        if event.get('time') is None:
            event['time'] = time.time_ns() // 1_000_000
    segments = event.get('message')
    if isinstance(segments, list):
        if len(segments) > MAX_SEGMENTS:
            raise ImEventError('MESSAGE_SEGMENTS_TOO_MANY')
        items = []
        has_text = False
        for seg in segments:
            kind = str(seg.get('type')).strip().lower() if isinstance(seg, dict) else ''
            if kind in MEDIA_SEGMENT_TYPES and isinstance(seg.get('data'), dict):
                seg = _media_segment(kind, seg['data'])
            if kind == 'text' and isinstance(seg.get('data'), dict) and seg['data'].get('text'):
                has_text = True
            items.append(seg)
        if legacy and not has_text and body.get('raw_text'):
            items.append({'type': 'text', 'data': {'text': body['raw_text']}})
        event['message'] = items
    for key in ('domain', 'target_parser', 'parser', 'route_decision'):
        event.pop(key, None)
    return event, session or ''


def _qtrade_segments(payload: dict) -> list[dict]:
    """QTrade 的 text 为纯文本。仅已解析的引用可关联本会话里的历史消息。"""
    parts = []
    reply = payload.get('reply')
    if isinstance(reply, dict) and reply.get('state') == 'ok' and reply.get('resolved_message_id'):
        sender = reply.get('sender')
        uid = sender.get('id') if isinstance(sender, dict) else None
        if uid is not None and uid == payload.get('native_account_uid'):
            uid = payload.get('account_id')
        parts.append({'type': 'reply', 'data': {
            'id': reply['resolved_message_id'], 'text': reply.get('text'),
            'time': reply.get('ts'), 'user_id': uid,
        }})
    text = payload.get('text')
    if text is not None:
        if not isinstance(text, str):
            raise ImEventError('MESSAGE_INVALID')
        parts.append({'type': 'text', 'data': {'text': text}})
    media = payload.get('media', [])
    if not isinstance(media, list) or len(media) > MAX_ATTACHMENTS:
        raise ImEventError('QTRADE_MEDIA_INVALID')
    if not media and payload.get('type') in ('image', 'voice', 'video', 'file'):
        raise ImEventError('ATTACHMENT_FILE_ID_REQUIRED')
    for item in media:
        if not isinstance(item, dict):
            raise ImEventError('QTRADE_MEDIA_INVALID')
        kind = item.get('kind')
        if kind == 'voice':
            kind = 'record'
        if kind not in MEDIA_SEGMENT_TYPES:
            raise ImEventError('QTRADE_MEDIA_INVALID')
        parts.append(_media_segment(kind, item))
    return parts


def _qtrade(body: dict, account: str) -> tuple[dict, str]:
    p = body['payload']
    session = p.get('session')
    sender = p.get('sender', {})
    if not isinstance(session, dict) or not isinstance(sender, dict):
        raise ImEventError('QTRADE_MESSAGE_INVALID')
    sid = session.get('id')
    if not isinstance(sid, str) or not sid.startswith(account + ':'):
        raise ImEventError('QTRADE_SESSION_INVALID')
    native = _ident(sid[len(account) + 1:], 'QTRADE_SESSION')
    sent = p.get('dir') == 'out'
    if p.get('dir') not in ('in', 'out') or p.get('self', sent) is not sent:
        raise ImEventError('QTRADE_DIRECTION_INVALID')
    group = session.get('kind') == 'group'
    uid = sender.get('id')
    if uid is None:
        uid = account if sent else (None if group else native)
    if not sent and str(uid).strip() == account:
        raise ImEventError('QTRADE_DIRECTION_INVALID')
    peer = session.get('name') or ('' if sent else sender.get('name')) or native
    message = {
        'post_type': 'message_sent' if sent else 'message',
        'message_type': session.get('kind'), 'self_id': account, 'user_id': uid,
        'message_id': p.get('id') or p.get('ext_msg_id'),
        'message_seq': body.get('seq'), 'time': p.get('ts'),
        'target_id': native, 'target_name': peer,
        'group_id': native if group else None, 'group_name': peer if group else '',
        'sender': {'nickname': sender.get('name')}, 'message': _qtrade_segments(p),
    }
    return message, sid


def _first_ident(source: dict, keys: tuple[str, ...], code: str) -> str:
    """按优先级取首个非空标识，主键为空字符串/空白/None 时回落到别名键。"""
    for key in keys:
        if key not in source:
            continue
        val = _ident(source[key], code, required=False)
        if val:
            return val
    return ''


def _hash(*values) -> str:
    return hashlib.sha256(json.dumps(values, separators=(',', ':')).encode('ascii')).hexdigest()


def normalize_live_message(body: dict, *, collector_id: str, parse: bool = True, identity_profile=None) -> dict:
    """返回可交给 build_dispatch_payload 的事件和独立于解析模式的首次受理键。"""
    collector = _ident(collector_id, 'COLLECTOR_ID')
    declared = live_collector_id(body)
    if declared and declared != collector:
        raise ImEventError('COLLECTOR_ID_MISMATCH')
    account = live_account_id(body)
    qt = 'event' in body
    if qt and 'post_type' in body:
        raise ImEventError('AMBIGUOUS_MESSAGE_PROTOCOL')
    if qt:
        if body['event'] != 'message':
            return {'ignored': True, 'post_type': str(body['event'])[:32]}
        p = body.get('payload')
        if not isinstance(p, dict):
            raise ImEventError('QTRADE_PAYLOAD_REQUIRED')
        if p.get('state') not in ('DELIVERED', 'SENDING', 'UNCONFIRMED', 'FAILED'):
            raise ImEventError('QTRADE_STATE_INVALID')
        if p.get('revoked') or p['state'] != 'DELIVERED' or p.get('type') == 'system':
            return {'ignored': True, 'post_type': 'message'}
    elif body.get('post_type') in (*IGNORED_POST_TYPES, 'heartbeat', 'lifecycle'):
        return {'ignored': True, 'post_type': body['post_type']}
    if not account:
        raise ImEventError('ACCOUNT_ID_REQUIRED')
    channel = _declarations(body, ('channel',), 'CHANNEL')
    if qt and not channel:
        raise ImEventError('CHANNEL_REQUIRED')
    event, session = (_qtrade if qt else _onebot)(body, account)
    event['collector_id'] = collector
    # 只使用测试实例配置的本方身份。采集器不能通过上报覆盖交易员清单。
    event.pop('identity_profile', None)
    # 部分私聊上报中 user_id 与 target_id 均填对方。发出消息的作者仍是本方账户，
    # 否则相邻两轮在应答和改成交的同人检查中会被误当成同一位发言人。
    if (event.get('message_type') == 'private' and event.get('post_type') == 'message_sent'
            and event.get('target_id') is not None and str(event.get('user_id')) == str(event['target_id'])):
        event['user_id'] = account
    if isinstance(event.get('time'), float) and not math.isfinite(event['time']):
        raise ImEventError('TIME_INVALID')
    try:
        ev = normalize_event(event, identity_profile=identity_profile)
    except (OverflowError, UnicodeError):
        raise ImEventError('MESSAGE_INVALID') from None
    if ev['ignored']:
        return ev
    if any(not a['file_id'] for a in ev['attachments']):
        raise ImEventError('ATTACHMENT_FILE_ID_REQUIRED')
    for att in ev['attachments']:
        att['ref'] = att['file_id']
    if qt:
        ev['peer_name'] = event['group_name'] or event['target_name']
    source = body['payload'] if qt else body
    # 终端列始终按本方、对方解释，收发方向、昵称和备注变化不改变采集端会话键。
    ev['self_name'] = _first_ident(source, ('our_party', 'our', 'self_name'), 'OUR_PARTY') or ev['self_name']
    ev['peer_name'] = _first_ident(source, ('counterparty', 'peer'), 'COUNTERPARTY') or ev['peer_name']
    party = {
        'counterparty_id': event['target_id'] if qt else ev['peer_id'],
        **{key: _first_ident(source, (key, alias), key.upper())
           for key, alias in (('counterparty_institution', 'peer_org'), ('counterparty_type', 'peer_type'),
                              ('counterparty_remark', 'peer_remark'))},
    }
    ev.update(party)
    # 联网重放历史私聊时，原表序号可以在同一时刻重新从 1 起算。
    # 排队只使用采集端 message_seq，交给工作流的源序号保持和模拟、跑批一致。
    if ev['message_type'] == 'private' and 'source_sequence' in source:
        ev['source_sequence'] = _parse_seq(source['source_sequence'])
    if ev['message_type'] == 'private' and source.get('preceding_private_messages'):
        context = private_context_rows(source['preceding_private_messages'])
        if context:
            ev['preceding_private_messages'] = context
    if identity_profile is not None:
        ev['identity_profile'] = identity_profile
    # 分开哈希各字段，避免消息号、群号包含分隔符时互相碰撞。
    epoch = body['payload'].get('identity_epoch', 0) if qt else 0
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
        raise ImEventError('IDENTITY_EPOCH_INVALID')
    chat = _hash(collector, channel, account, epoch, ev['message_type'],
                 event['target_id'] if qt else ev['peer_id'])
    # 旧版与标准版对同一默认会话有两种拼法。独立指定的会话则允许复用消息号。
    if not qt and session and session not in (ev['session_id'], f"{account}-{ev['peer_id']}"):
        chat = _hash(chat, session)
    mid = _hash(chat, ev['message_id'])
    display = session or ev['session_id']
    ev['session_id'] = chat
    ev['internal_message_id'] = mid
    reply = ev.get('reply')
    if reply:
        reply['internal_id'] = _hash(chat, reply['id'])
    # 重发时可补齐采集序号。显式提供的原表序号属于业务引用依据。
    digest = _hash(
        mid, ev['post_type'], ev['user_id'], ev['peer_id'], ev['raw_text'],
        ev['time_ms'] if qt or body.get('time') is not None else None,
        [(a['type'], a['file_id']) for a in ev['attachments']],
        reply['id'] if reply else None,
        *([ev['preceding_private_messages']] if ev.get('preceding_private_messages') else []),
        *([ev['source_sequence']] if 'source_sequence' in ev else []),
    )
    ev['immutable_sha256'] = digest
    return {
        'ignored': False, 'id': mid, 'conversation_id': chat, 'digest': digest,
        'message_id': ev['message_id'], 'collector_id': collector, 'account_id': account,
        'session_id': display, 'channel': channel, 'our_party': ev['self_name'] or account,
        'counterparty': ev['peer_name'], 'sender_name': ev['sender_name'] or ev['user_id'], **party,
        'message_type': ev['message_type'], 'group_id': ev['group_id'], 'sender_id': ev['user_id'],
        'reply_to_id': reply['internal_id'] if reply else None,
        'reply_to_message_id': reply['id'] if reply else None,
        'attachments': [{k: a[k] for k in ('type', 'file_id', 'name')} for a in ev['attachments']],
        'message_direction': ev['direction'], 'raw_text': ev['raw_text'],
        'occurred_at_ms': ev['time_ms'], 'sequence': ev['message_seq'],
        **({'source_sequence_text': str(ev['source_sequence'])} if 'source_sequence' in ev else {}),
        'should_parse': parse, 'event': ev,
    }
