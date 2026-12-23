"""repo_parser 请求/响应契约与错误定义（纯标准库）。"""
from __future__ import annotations

import copy
import dataclasses
from typing import Any

from huaxia.identity import resolve_sender_party

REPO_PARSER_SCHEMA_VERSION = 'repo-parser-2.0-fuzzy-mq'


class RepoParserError(Exception):
    """repo_parser 统一业务/运行时异常。"""

    def __init__(self, code: str, message: str = '', *, status: int = 500, detail: Any = None) -> None:
        super().__init__(message or code)
        self.code = code
        self.message = message or code
        self.status = int(status)
        self.detail = detail

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {'code': self.code, 'message': self.message}
        if self.detail is not None:
            out['detail'] = self.detail
        return {'error': out}


class RepoContractError(RepoParserError):
    """请求结构或参数校验失败（HTTP 400/422）。"""

    def __init__(self, code: str, message: str = '', *, status: int = 422, detail: Any = None) -> None:
        super().__init__(code, message, status=status, detail=detail)


@dataclasses.dataclass
class RepoParseOptions:
    llm_enabled: bool | None = None
    policy_mode: str | None = None  # 'off' | 'shadow' | 'assist'
    deadline_ms: int | None = None
    trace_level: str = 'compact'
    master_data_json: str = '[]'
    session_id: str = ''
    session_epoch: str = ''
    force_llm: bool = False


@dataclasses.dataclass
class RepoParseRequest:
    message: dict[str, Any]
    state: dict[str, Any]
    history: list[dict[str, Any]]
    options: RepoParseOptions = dataclasses.field(default_factory=RepoParseOptions)


@dataclasses.dataclass
class RepoParseResponse:
    result: dict[str, Any]
    state: dict[str, Any]
    parser_trace: dict[str, Any]
    mq_messages: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    es_resolved: dict[str, Any] = dataclasses.field(default_factory=dict)
    exec_tag: str = ''
    review_flags: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    review_pending: bool = False
    business_rows: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    schema_version: str = REPO_PARSER_SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        public_res = {k: v for k, v in self.result.items() if k != 'state'}
        return {
            'schema_version': self.schema_version,
            'exec_tag': self.exec_tag,
            'result': public_res,
            'state': self.state,
            'mq_messages': copy.deepcopy(self.mq_messages),
            'es_resolved': copy.deepcopy(self.es_resolved),
            'parser_trace': self.parser_trace,
            'review_flags': list(self.review_flags),
            'review_pending': bool(self.review_pending),
            'business_rows': list(self.business_rows),
        }


def parse_repo_request(payload: Any) -> RepoParseRequest:
    if isinstance(payload, RepoParseRequest):
        return payload
    if not isinstance(payload, dict):
        raise RepoContractError('INVALID_JSON_OBJECT', 'request payload must be a JSON object', status=400)
    msg = payload.get('message')
    if not isinstance(msg, dict):
        raise RepoContractError('MESSAGE_REQUIRED', 'message must be an object')
    for req_k in ('message_id', 'raw_text'):
        if req_k not in msg or msg[req_k] is None:
            raise RepoContractError(f'{req_k.upper()}_REQUIRED', f'message.{req_k} is required')
    direction = str(msg.get('message_direction') or '').strip().lower()
    if 'role' in msg:
        explicit, _ = resolve_sender_party(raw_role=msg['role'], our_party=msg.get('our_party') or msg.get('our_trader_name'),
                                           counterparty=msg.get('counterparty_name') or msg.get('counterparty'))
        if explicit == 'unknown' or (direction and direction != explicit):
            raise RepoContractError('INVALID_DIRECTION', 'invalid or conflicting role')
        direction = explicit
    elif 'message_direction' not in msg:
        direction = 'sent'
    if direction not in ('sent', 'received'):
        raise RepoContractError('INVALID_DIRECTION', 'message_direction must be sent or received')
    raw_txt = msg.get('raw_text')
    if not isinstance(raw_txt, str):
        raise RepoContractError('RAW_TEXT_REQUIRED', 'message.raw_text must be a string')
    if len(raw_txt) > 16000:
        raise RepoContractError('RAW_TEXT_TOO_LONG', 'message.raw_text exceeds 16000 chars')

    opts_raw = payload.get('options') or {}
    if not isinstance(opts_raw, dict):
        raise RepoContractError('INVALID_OPTIONS', 'options must be an object')
    pmode = opts_raw.get('policy_mode')
    if pmode is not None and str(pmode) not in ('off', 'shadow', 'assist'):
        raise RepoContractError('INVALID_POLICY_OVERRIDE', f'invalid policy_mode: {pmode!r}')

    norm_msg = copy.deepcopy(msg)
    norm_msg['message_direction'] = direction
    our_party = str(norm_msg.get('our_trader_name') or norm_msg.get('source_account_id') or '华夏资金交易员').strip()
    peer_party = str(norm_msg.get('counterparty_name') or '对手方资金台').strip()
    synthesized_conv = str(norm_msg.get('conversation_id') or opts_raw.get('session_id') or f'{our_party}-{peer_party}').strip()
    norm_msg['conversation_id'] = synthesized_conv
    norm_msg.setdefault('source_account_id', our_party)
    norm_msg.setdefault('our_trader_name', our_party)
    norm_msg.setdefault('counterparty_name', peer_party)
    norm_msg.setdefault('conversation_type', 'single')
    if not str(norm_msg.get('sender_id') or '').strip() and norm_msg['conversation_type'] != 'group':
        norm_msg['sender_id_is_display_name'] = True
        norm_msg['sender_id'] = our_party if direction == 'sent' else peer_party
    norm_msg.setdefault('sender_id', our_party if direction == 'sent' else peer_party)
    norm_msg.setdefault('sender_name', our_party if direction == 'sent' else peer_party)
    norm_msg.setdefault('message_time', '2026-12-10T09:00:00+08:00')
    norm_msg.setdefault('content_type', 'text')
    norm_msg.setdefault('source_text_complete', True)

    st = payload.get('state')
    if st is None:
        st = {}
    elif not isinstance(st, dict):
        raise RepoContractError('INVALID_STATE', 'state must be an object')

    hist = payload.get('history')
    if hist is None:
        hist = []
    elif not isinstance(hist, list):
        raise RepoContractError('INVALID_HISTORY', 'history must be a list')

    norm_hist: list[dict[str, Any]] = []
    for idx, h_item in enumerate(hist):
        if not isinstance(h_item, dict):
            continue
        hm = copy.deepcopy(h_item)
        h_dir = str(hm.get('message_direction') or 'sent').strip().lower()
        hm['message_direction'] = h_dir if h_dir in ('sent', 'received') else 'sent'
        hm.setdefault('message_id', f'hist-{idx + 1}')
        hm.setdefault('source_account_id', str(hm.get('our_trader_name') or our_party))
        hm.setdefault('our_trader_name', our_party)
        hm.setdefault('counterparty_name', str(hm.get('counterparty_name') or peer_party))
        hm.setdefault('conversation_id', str(norm_msg.get('conversation_id') or f'{our_party}-{peer_party}'))
        hm.setdefault('conversation_type', 'single')
        hm.setdefault('sender_id', hm['our_trader_name'] if hm['message_direction'] == 'sent' else hm['counterparty_name'])
        hm.setdefault('sender_name', hm['our_trader_name'] if hm['message_direction'] == 'sent' else hm['counterparty_name'])
        hm.setdefault('message_time', '2026-12-10T09:00:00+08:00')
        hm.setdefault('content_type', 'text')
        hm.setdefault('raw_text', str(hm.get('raw_text') or ''))
        hm.setdefault('source_text_complete', True)
        norm_hist.append(hm)

    opts = RepoParseOptions(
        llm_enabled=bool(opts_raw['llm_enabled']) if opts_raw.get('llm_enabled') is not None else None,
        policy_mode=str(pmode) if pmode is not None else None,
        deadline_ms=int(opts_raw['deadline_ms']) if opts_raw.get('deadline_ms') is not None else None,
        trace_level=str(opts_raw.get('trace_level') or 'compact'),
        master_data_json=(
            opts_raw['master_data_json']
            if isinstance(opts_raw.get('master_data_json'), str)
            else '[]'
        ),
        session_id=str(opts_raw.get('session_id') or norm_msg.get('conversation_id') or ''),
        session_epoch=str(opts_raw.get('session_epoch') or ''),
        force_llm=bool(opts_raw.get('force_llm', False)),
    )
    return RepoParseRequest(message=norm_msg, state=copy.deepcopy(st), history=norm_hist, options=opts)
