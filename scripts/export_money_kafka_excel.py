#!/usr/bin/env python3
"""资金跑批结果按 Kafka Topic 表结构导出 Excel（纯标准库）。

一个 Excel、每个 Topic 一张（或按 eventType 再分）工作表；每行就是一条真实 Kafka 报文：
- 报文来源：跑批结果里已有的 `result.repo_mq_messages`（repo_parser 实时构造），或用
  `huaxia.repo_parser.mq_format.build_repo_mq_messages` 按会话顺序离线重建；
  `huaxia.repo.message` 用 `build_repo_raw_message_mq_item` 由输入消息构造。不另造字段。
- 列 = 定位列（测试集/案例ID/会话/轮次/发言方/原文/报文来源/本轮报文序号）
       + 外层信封字段（eventId、eventType、eventTime、sendTime、sessionId、messageId、replyToMessageId）
       + data 内字段（文档字段在前、按文档顺序；文档外字段在后并标注）+ 完整报文 JSON。
- 同一实体多版本按 version 排列；一条消息产生多条报文就多行。

字段口径见 docs/资金业务Kafka接口说明.md，导出说明见 docs/资金Kafka主题解析结果Excel说明.md。

用法（离线重导）：
    python scripts/export_money_kafka_excel.py --runs-dir outputs/<跑批目录> [--output-dir 目录] [--tag 后缀]
        [--mq-source auto|stored|rebuild]
"""
from __future__ import annotations

import argparse
from collections import Counter, OrderedDict
from contextlib import ExitStack
import copy
from itertools import islice
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from typing import Any, Iterable, NamedTuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.repo_parser.mq_format import (  # noqa: E402
    REPO_TOPIC_COLLATERAL_MATCH_DEFAULT,
    REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT,
    REPO_TOPIC_DEAL_DEFAULT,
    REPO_TOPIC_MESSAGE_DEFAULT,
    REPO_TOPIC_QUOTE_DEFAULT,
    build_repo_mq_messages,
    build_repo_raw_message_mq_item,
)
from huaxia.repo_parser.contracts import parse_repo_request  # noqa: E402
from huaxia.workflow_candidates import effective_ocr_message  # noqa: E402
from scripts.batch_checkpoint import ReportRows, publish_workbook  # noqa: E402
from scripts.export_excel_results import Workbook, validate_file  # noqa: E402

DEFAULT_FILE_NAME = '资金语料_Kafka主题解析结果.xlsx'
DEFAULT_FILE_NAME_EN = 'money_market_kafka_topics.xlsx'
CELL_SAFE_LIMIT = 32000

SUITE_CN = {'repo_context': '回购多轮上下文', 'collateral_context': '验券对券专项'}

ENVELOPE_FIELDS: tuple[tuple[str, str], ...] = (
    ('eventId', '事件编号'),
    ('eventType', '事件类型'),
    ('eventTime', '写入Kafka时间'),
    ('sendTime', '消息发送时间'),
    ('sessionId', '会话编号'),
    ('messageId', '消息编号'),
    ('replyToMessageId', '引用消息编号'),
)
ENVELOPE_KEYS = tuple(k for k, _ in ENVELOPE_FIELDS) + ('data',)

FIELD_LABELS: dict[str, str] = {
    'inquiryId': '询价编号', 'dealId': '成交编号', 'version': '版本', 'status': '状态',
    'direction': '方向', 'tenor': '期限', 'amountWan': '金额(万元)', 'ratePct': '利率(%)',
    'ourProduct': '我方产品', 'counterpartyProduct': '对方产品', 'counterpartyInstitution': '对方机构',
    'ourTrader': '我方交易员', 'counterpartyTrader': '对方交易员', 'sourceQuoteId': '来源行情编号',
    'tradeDate': '成交日', 'quoteId': '行情编号', 'institution': '报价机构', 'quotedAt': '行情时间',
    'matchId': '对券编号', 'verifyId': '验券编号', 'bonds': '质押券列表',
    'bondCode': '债券代码', 'bondName': '债券名称', 'faceAmountWan': '面额(万元)',
    'eligible': '是否可押', 'discount': '折扣原文',
    'post_type': '收发类型', 'message_type': '会话类型', 'self_id': '本账号', 'message_id': '采集端消息编号',
    'message_seq': '会话内序号', 'time': '发送时间', 'user_id': '发送者', 'sender': '发送者信息',
    'message': '消息段', 'group_id': '群号',
    # mq_format 实际写出、文档未列的字段（业务库主键）
    'ourProductId': '我方产品主键', 'counterpartyProductId': '对方产品主键',
    'counterpartyInstitutionId': '对方机构主键', 'institutionId': '报价机构主键', 'bondId': '债券主键',
}

_DEAL_COMMON = (
    'status', 'direction', 'tenor', 'amountWan', 'ratePct', 'ourProduct', 'counterpartyProduct',
    'counterpartyInstitution', 'ourTrader', 'counterpartyTrader', 'sourceQuoteId',
)

# 各工作表的 data 字段（docs/资金业务Kafka接口说明.md 第 2.2 节；message 取 接口文档-上传消息与上传文件.md 2.1 + mq_format）
DOC_DATA_FIELDS: dict[str, tuple[str, ...]] = {
    'quote': ('quoteId', 'version', 'status', 'direction', 'tenor', 'amountWan', 'ratePct', 'institution', 'quotedAt'),
    'deal_inquiry': ('inquiryId', 'version', *_DEAL_COMMON),
    'deal_deal': ('inquiryId', 'dealId', 'version', *_DEAL_COMMON, 'tradeDate'),
    'match': ('matchId', 'inquiryId', 'version', 'bonds'),
    'verify': ('verifyId', 'matchId', 'inquiryId', 'version', 'bonds'),
    'message': ('post_type', 'message_type', 'self_id', 'message_id', 'message_seq', 'time', 'user_id', 'sender', 'message', 'group_id'),
}
# 文档允许按条件缺省的字段（不计为缺失）
CONDITIONAL_FIELDS: dict[str, dict[str, str]] = {
    'message': {'group_id': '仅群聊消息携带'},
}
DOC_BOND_FIELDS: dict[str, tuple[str, ...]] = {
    'match': ('bondCode', 'bondName', 'faceAmountWan'),
    'verify': ('bondCode', 'bondName', 'eligible', 'discount'),
}

SHEET_SPECS: tuple[dict[str, Any], ...] = (
    {'key': 'quote', 'name': 'repo.quote 资金行情', 'topic': REPO_TOPIC_QUOTE_DEFAULT, 'entity': 'quoteId',
     'note': 'Topic huaxia.repo.quote：资金行情（quote.created / quote.updated / quote.cancelled）。同一 quoteId 多版本按 version 排列。'},
    {'key': 'deal_inquiry', 'name': 'repo.deal 询价阶段', 'topic': REPO_TOPIC_DEAL_DEFAULT, 'entity': 'inquiryId',
     'note': 'Topic huaxia.repo.deal 中 eventType 为 inquiry.* 的报文：成交条件满足前，data 只有 inquiryId，没有 dealId。'},
    {'key': 'deal_deal', 'name': 'repo.deal 成交阶段', 'topic': REPO_TOPIC_DEAL_DEFAULT, 'entity': 'inquiryId',
     'note': 'Topic huaxia.repo.deal 中 eventType 为 deal.* 的报文：同一条数据增加 dealId 与 tradeDate，inquiryId 不变；version 接询价阶段继续累加。'},
    {'key': 'match', 'name': 'repo.collateral.match 对券', 'topic': REPO_TOPIC_COLLATERAL_MATCH_DEFAULT, 'entity': 'matchId',
     'note': 'Topic huaxia.repo.collateral.match：对券（collateral.match.created / updated）。bonds 原样 JSON，逐券展开见「对券验券 券明细」。'},
    {'key': 'verify', 'name': 'repo.collateral.verify 验券', 'topic': REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT, 'entity': 'verifyId',
     'note': 'Topic huaxia.repo.collateral.verify：验券（collateral.verify.created / updated）。eligible 写 true/false，空白为 null。'},
    {'key': 'message', 'name': 'repo.message 原始消息', 'topic': REPO_TOPIC_MESSAGE_DEFAULT, 'entity': 'message_id',
     'note': 'Topic huaxia.repo.message：采集端原始消息与 reply 引用段（message.created），每条输入消息一条，与业务 Topic 的 messageId 关联。'},
)
SHEET_BY_KEY = {s['key']: s for s in SHEET_SPECS}

LOCATOR_COLUMNS: tuple[tuple[str, str], ...] = (
    ('suite_cn', '测试集'),
    ('case_id', '案例ID'),
    ('session', '会话'),
    ('turn_index', '轮次'),
    ('speaker_role', '发言方'),
    ('raw_text', '原文'),
    ('mq_source', '报文来源'),
    ('seq_in_turn', '本轮报文序号'),
)

_ID_PATTERNS = {
    'inquiryId': re.compile(r'^INQ-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$'),
    'dealId': re.compile(r'^DL-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$'),
    'quoteId': re.compile(r'^QT-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$'),
    'matchId': re.compile(r'^CM-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$'),
    'verifyId': re.compile(r'^CV-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$'),
}
_EVENT_ID_RE = re.compile(r'^mq-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4,}-[0-9a-f]{6}$')
_STATUS_ALLOWED = {
    'quote': {'active', 'cancelled'},
    'deal_inquiry': {'open', 'cancelled'},
    'deal_deal': {'confirmed', 'cancelled'},
}

SOURCE_STORED = '跑批实时报文(result.repo_mq_messages)'
SOURCE_REBUILT = '离线重建(mq_format.build_repo_mq_messages)'
SOURCE_RAW = '输入消息构造(mq_format.build_repo_raw_message_mq_item)'


# ---------------------------------------------------------------------------
# 读取与分类
# ---------------------------------------------------------------------------
def _iter_runs(runs_dir: Path) -> Iterable[dict]:
    path = runs_dir / 'runs.jsonl'
    if not path.is_file():
        raise FileNotFoundError(f'RUNS_JSONL_NOT_FOUND: {path}')
    with path.open(encoding='utf-8') as fp:
        for line in fp:
            if line.strip():
                yield json.loads(line)


def load_runs(runs_dir: Path) -> list[dict]:
    return list(_iter_runs(runs_dir))


def sheet_key_for_event(event_type: str) -> str | None:
    et = str(event_type or '')
    if et.startswith('quote.'):
        return 'quote'
    if et.startswith('inquiry.'):
        return 'deal_inquiry'
    if et.startswith('deal.'):
        return 'deal_deal'
    if et.startswith('collateral.match.'):
        return 'match'
    if et.startswith('collateral.verify.'):
        return 'verify'
    if et.startswith('message.'):
        return 'message'
    return None


def _scope_key(turn: dict) -> tuple[str, str, str]:
    return (str(turn.get('suite') or ''), str(turn.get('case_id') or ''), str(turn.get('scope') or turn.get('session_key') or ''))


def _is_business_payload_current(payload: dict) -> bool:
    data = payload.get('data') if isinstance(payload.get('data'), dict) else {}
    if not isinstance(data.get('version'), int) or isinstance(data.get('version'), bool):
        return False
    for k, pat in _ID_PATTERNS.items():
        v = data.get(k)
        if isinstance(v, str) and v and not pat.match(v):
            return False
    return bool(_EVENT_ID_RE.match(str(payload.get('eventId') or '')))


def decide_mq_source(turns: list[dict], requested: str = 'auto') -> tuple[str, str]:
    """返回 (实际来源 stored|rebuild, 说明)。"""
    if requested == 'rebuild':
        return 'rebuild', '按要求用当前 mq_format 离线重建'
    has_stored = False
    stored_current = True
    for turn in turns:
        if turn.get('execution') != 'succeeded':
            continue
        payloads = (turn.get('result') or {}).get('repo_mq_messages')
        has_stored = isinstance(payloads, list)
        if not has_stored:
            break
        if stored_current:
            stored_current = all(_is_business_payload_current(item) for item in payloads)
    stored_current = has_stored and stored_current
    if requested == 'stored':
        if not has_stored:
            raise ValueError('MQ_SOURCE_STORED_UNAVAILABLE: 跑批结果里没有 result.repo_mq_messages，请用 --mq-source rebuild')
        return 'stored', '按要求使用跑批结果中已有报文' + ('' if stored_current else '（注意：报文不是当前编号/version 格式）')
    if stored_current:
        return 'stored', '跑批结果中已有当前格式报文，直接使用'
    if has_stored:
        return 'rebuild', '跑批结果中的报文为旧格式（缺 version 或编号无会话短哈希），改用当前 mq_format 离线重建'
    return 'rebuild', '跑批结果中没有 repo_mq_messages（Dify/本地 DSL 结果），用当前 mq_format 离线重建'


def normalize_message(msg: dict) -> dict:
    """与 repo_parser 入口一致的消息归一（补 counterparty_name / our_trader_name / sender_name 等缺省值）。"""
    try:
        return parse_repo_request({'message': copy.deepcopy(msg), 'state': {}, 'history': []}).message
    except Exception:  # noqa: BLE001
        return copy.deepcopy(msg)


def retain_batch_bond_lookup(result: dict, resolved: dict | None) -> None:
    """公开结果通常省略逐券映射。资金跑批须留存本次实际绑定，包括明确的零命中。"""
    if not result.get('collateral_results') or not isinstance(resolved, dict):
        return
    lookup = resolved.get('bond_lookup')
    if isinstance(lookup, dict):
        result['es_entity_recognitions'] = {
            **(result.get('es_entity_recognitions') or {}), 'bond_lookup': copy.deepcopy(lookup),
        }


def _rebuild_turn_messages(turn: dict, sess: dict, fuzzy_service: Any | None = None) -> list[dict]:
    """按会话重建报文。先还原本轮已提交的询价、成交和券单，再与上轮报文账本比较。"""
    res = turn.get('result') or {}
    authoritative = (turn.get('evidence') or {}).get('workflow_authoritative') is True
    state = sess['state']
    for inq in res.get('current_results') or []:
        if isinstance(inq, dict) and inq.get('inquiry_id'):
            sess['inqs'][str(inq['inquiry_id'])] = copy.deepcopy(inq)
    for d in res.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        dk = str(d.get('deal_id') or d.get('inquiry_id') or '')
        if dk:
            sess['deals'][dk] = copy.deepcopy(d)
        inquiry = sess['inqs'].get(str(d.get('inquiry_id'))) or {}
        qid = inquiry.get('business_quote_id')
        for ref in (d.get('source_message_id'), d.get('updated_message_id')):
            if qid and ref:
                group = state.setdefault('message_quote_links', {}).setdefault(ref, [])
                if qid not in group:
                    group.append(qid)
    state['inquiries'] = copy.deepcopy(list(sess['inqs'].values()))
    state['deals'] = copy.deepcopy(list(sess['deals'].values()))
    state['collateral_records'] = copy.deepcopy([r for r in res.get('collateral_results') or []
                                                 if not r.get('diagnostic_only')])
    enriched = {
        'processing_status': res.get('processing_status'),
        'deals_synced': res.get('deals_synced', False),
        'quote_results': copy.deepcopy(res.get('quote_results') or []),
        'current_results': copy.deepcopy(res.get('current_results') or []),
        'deal_results': copy.deepcopy(res.get('deal_results') or []),
        'collateral_results': copy.deepcopy(res.get('collateral_results') or []),
        'state': state,
    }
    if authoritative or enriched['deals_synced']:
        enriched['message_analysis'] = copy.deepcopy(res.get('message_analysis') or {})
        enriched['privacy_filtered'] = res.get('privacy_filtered')
    raw_msg = turn.get('message') or {}
    msg = normalize_message(effective_ocr_message(raw_msg, res))
    deal_rule = str(msg.get('deal_condition_rule') or raw_msg.get('deal_condition_rule') or '').strip() or None
    es_info = res.get('es_entity_recognitions') if isinstance(res.get('es_entity_recognitions'), dict) else None
    items = build_repo_mq_messages(
        enriched,
        message=msg,
        session_id=str(msg.get('conversation_id') or ''),
        es_resolved=es_info,
        # 有本轮主数据快照时尊重原始未命中、歧义及来源，不能改用重建机器的主数据。
        fuzzy_service=None if authoritative or es_info is not None else fuzzy_service,
        deal_condition_rule=deal_rule,
        workflow_authoritative=authoritative,
    )
    return [copy.deepcopy(it['payload']) for it in items]


def build_local_fuzzy_service(*, offline: bool = False) -> Any | None:
    """仅使用显式配置的来源。历史归档离线重建只允许显式选定的本地同步目录。"""
    sync_dir = (os.environ.get('ES_SYNC_DIR') or os.environ.get('SYNC_DATA_DIR') or '').strip()
    es_url = (os.environ.get('ES_BASE_URL') or '').strip()
    source_mode = (os.environ.get('MASTER_DATA_SOURCE_MODE') or 'file_schedule').strip().lower()
    if offline:
        mode = (os.environ.get('BUSINESS_ES_MODE') or '').strip().lower()
        if mode != 'configured' or not sync_dir or es_url or source_mode != 'file_schedule':
            return None
    elif not sync_dir and not es_url and source_mode != 'db_direct':
        return None
    try:
        from huaxia.repo_parser.pipeline import _default_fuzzy_service
        return _default_fuzzy_service()
    except Exception:  # noqa: BLE001
        return None


def attach_runtime_repo_mq(result: dict, message: dict, prev_state: dict | None, fuzzy_service: Any | None = None,
                           *, workflow_authoritative: bool = False, deal_condition_rule: str | None = None) -> int:
    """跑批实时构造资金四路业务报文并写入 result['repo_mq_messages']（Dify / 本地 DSL 模式用；repo_parser 已自带则跳过）。

    账本 `_repo_mq_ledger` 放在 result['state'] 里跨轮传递；若引擎返回的 state 没带账本，沿用上一轮的。返回报文条数。
    """
    if not isinstance(result, dict) or isinstance(result.get('repo_mq_messages'), list):
        return len(result.get('repo_mq_messages') or []) if isinstance(result, dict) else 0
    st = result.get('state')
    if not isinstance(st, dict):
        return 0
    prev_ledger = prev_state.get('_repo_mq_ledger') if isinstance(prev_state, dict) else None
    if prev_ledger and '_repo_mq_ledger' not in st:
        st['_repo_mq_ledger'] = copy.deepcopy(prev_ledger)
    es_info = result.get('es_entity_recognitions') if isinstance(result.get('es_entity_recognitions'), dict) else None
    eff_deal_rule = str(
        deal_condition_rule if deal_condition_rule is not None else (message or {}).get('deal_condition_rule') or ''
    ).strip() or None
    items = build_repo_mq_messages(
        result,
        message=normalize_message(message),
        session_id=str((message or {}).get('conversation_id') or ''),
        es_resolved=es_info,
        fuzzy_service=None if workflow_authoritative else fuzzy_service,
        deal_condition_rule=eff_deal_rule,
        workflow_authoritative=workflow_authoritative,
    )
    result['repo_mq_messages'] = [copy.deepcopy(it['payload']) for it in items]
    return len(items)


def collect_records(turns: list[dict], *, mq_source: str = 'auto', fuzzy: str = 'local', _compact: bool = False) -> dict:
    """把每轮的 Kafka 报文展开成记录（每条报文一条记录）。"""
    return _collect_into([], turns, mq_source, fuzzy, _compact)


def _collect_into(records, turns, mq_source, fuzzy, _compact):
    actual_source, source_note = decide_mq_source(turns, mq_source)
    with ExitStack() as resources:
        fuzzy_service = None
        if actual_source == 'rebuild':
            if fuzzy == 'local':
                fuzzy_service = build_local_fuzzy_service(offline=True)
            if fuzzy_service is not None:
                resources.callback(fuzzy_service.close)
                source_note += '，只在缺少原匹配记录时使用已配置的本地主数据'
            else:
                source_note += '，仅使用原匹配记录，未匹配的主键留空'
        return _collect_turns(records, turns, actual_source, source_note, fuzzy_service, _compact)


def _collect_turns(records, turns, actual_source, source_note, fuzzy_service, _compact):
    sessions: dict[tuple[str, str, str], dict] = {}
    remaining = (Counter(_scope_key(t) for t in turns if t.get('execution') == 'succeeded')
                 if _compact and actual_source == 'rebuild' else None)
    case_order: dict[str, int] = {}
    errors: list[dict] = []
    turn_stats = {'total': 0, 'succeeded': 0, 'cp_total': 0, 'cp_ok': 0, 'col_total': 0, 'col_ok': 0}
    for g_idx, turn in enumerate(turns):
        turn_stats['total'] += 1
        suite = turn.get('suite')
        if suite == 'repo_context':
            turn_stats['cp_total'] += int(turn.get('expected') is not None)
            turn_stats['cp_ok'] += int((turn.get('comparison') or {}).get('full_match') is True)
        elif suite == 'collateral_context':
            turn_stats['col_total'] += 1
            turn_stats['col_ok'] += int(bool(turn.get('passed')))
        cid = str(turn.get('case_id') or '')
        case_order.setdefault(f"{suite}|{cid}", len(case_order))
        msg = turn.get('message') or {}
        res = turn.get('result') or {}
        payloads: list[tuple[str, dict]] = []
        raw_item = build_repo_raw_message_mq_item(
            normalize_message(msg),
            session_id=str(msg.get('conversation_id') or ''),
            message_seq_default=int(turn.get('turn_index') or 1),
        )
        if raw_item is not None:
            payloads.append((SOURCE_RAW, copy.deepcopy(raw_item['payload'])))
        if turn.get('execution') == 'succeeded':
            turn_stats['succeeded'] += 1
            if actual_source == 'stored':
                for p in res.get('repo_mq_messages') or []:
                    payloads.append((SOURCE_STORED, copy.deepcopy(p)))
            else:
                sk = _scope_key(turn)
                sess = sessions.setdefault(sk, {'state': {}, 'inqs': OrderedDict(), 'deals': OrderedDict()})
                try:
                    for p in _rebuild_turn_messages(turn, sess, fuzzy_service):
                        payloads.append((SOURCE_REBUILT, p))
                except Exception as exc:  # noqa: BLE001
                    errors.append({'case_id': cid, 'turn_index': turn.get('turn_index'), 'error': f'{type(exc).__name__}: {exc}'[:300]})
                if remaining is not None:
                    remaining[sk] -= 1
                    if not remaining[sk]:
                        sessions.pop(sk, None)
                        del remaining[sk]
        # 仅导出时精简，保留定位列与报文关联核验需要的字段。公开收集接口仍返回完整轮次。
        locator_turn = turn
        if _compact:
            locator_turn = {k: turn.get(k) for k in ('suite', 'case_id', 'session_key', 'scope', 'turn_index')}
            locator_turn['message'] = {k: msg.get(k) for k in ('conversation_id', 'message_id', 'message_direction', 'raw_text')}
        for seq, (src, payload) in enumerate(payloads, 1):
            records.append({
                'turn': locator_turn,
                'turn_order': g_idx,
                'case_order': case_order[f"{suite}|{cid}"],
                'scope': _scope_key(turn),
                'source': src,
                'seq_in_turn': seq,
                'payload': payload,
                'sheet_key': sheet_key_for_event(str(payload.get('eventType') or '')),
            })
    return {
        'records': records,
        'mq_source': actual_source,
        'mq_source_note': source_note,
        'errors': errors,
        '_turn_stats': turn_stats,
    }


# ---------------------------------------------------------------------------
# 行展开
# ---------------------------------------------------------------------------
def _cell_value(v: Any) -> Any:
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, (list, dict)):
        return json.dumps(v, ensure_ascii=False, separators=(',', ':'))
    if isinstance(v, str) and len(v) > CELL_SAFE_LIMIT:
        return v[:CELL_SAFE_LIMIT] + '…[超长截断，完整内容见 runs.jsonl]'
    return v


def _locator(rec: dict) -> dict:
    turn = rec['turn']
    msg = turn.get('message') or {}
    return {
        'suite_cn': SUITE_CN.get(str(turn.get('suite') or ''), str(turn.get('suite') or '')),
        'case_id': turn.get('case_id'),
        'session': turn.get('session_key') or turn.get('scope') or msg.get('conversation_id'),
        'turn_index': turn.get('turn_index'),
        'speaker_role': '我方' if msg.get('message_direction') == 'sent' else '对方',
        'raw_text': _cell_value(str(msg.get('raw_text') or '')),
        'mq_source': rec['source'],
        'seq_in_turn': rec['seq_in_turn'],
    }


def _flatten_data(sheet_key: str, data: dict) -> dict:
    out: dict[str, Any] = {}
    for k, v in data.items():
        if sheet_key == 'message' and k == 'sender' and isinstance(v, dict):
            for sk, sv in v.items():
                out[f'data.sender.{sk}'] = _cell_value(sv)
            continue
        out[f'data.{k}'] = _cell_value(v)
    return out


def _sort_key(rec: dict, entity_field: str) -> tuple:
    data = rec['payload'].get('data') or {}
    ver = data.get('version') if isinstance(data.get('version'), int) else 0
    scope = tuple(rec['scope'])
    if rec['sheet_key'] == 'message':
        return (rec['case_order'], scope, rec['turn_order'], rec['seq_in_turn'])
    return (rec['case_order'], scope, str(data.get(entity_field) or ''), ver, rec['turn_order'], rec['seq_in_turn'])


def _detail_row(rec: dict) -> dict:
    payload = rec['payload']
    row = _locator(rec)
    for ek, _ in ENVELOPE_FIELDS:
        row[ek] = _cell_value(payload.get(ek))
    row.update(_flatten_data(rec['sheet_key'], payload.get('data') or {}))
    row['payload_json'] = _cell_value(json.dumps(payload, ensure_ascii=False, separators=(',', ':')))
    return row


class _SheetView:
    """原报文和 Excel 行共享同一顺序索引。写工作簿和逐格回读时均按需展开一行。"""

    def __init__(self, records: ReportRows, positions: list[int], *, detail=False):
        self.records = records
        self.positions = positions
        self.detail = detail

    def __len__(self):
        return len(self.positions)

    def __getitem__(self, index: int) -> dict:
        rec = self.records[self.positions[index]]
        if self.detail:
            return _detail_row(rec)
        rec['scope'] = tuple(rec['scope'])  # JSON 会把可作分组键的元组转成数组。
        return rec


class _IndexedRowsView:
    """基于磁盘 ReportRows 的轻量排序视图：仅保留整型下标，不把整表物化为 list。"""

    def __init__(self, rows: ReportRows, positions: list[int]):
        self._rows = rows
        self._positions = positions

    def __len__(self) -> int:
        return len(self._positions)

    def __getitem__(self, index: int | slice):
        if isinstance(index, slice):
            return [self[i] for i in range(*index.indices(len(self)))]
        return self._rows[self._positions[index]]

    def __iter__(self):
        for pos in self._positions:
            yield self._rows[pos]


def _make_sheet_columns(key: str, extra: list[str], sender_sub: list[str]) -> list[tuple[str, str]]:
    doc_fields = list(DOC_DATA_FIELDS[key])
    data_cols: list[tuple[str, str]] = []
    for k in doc_fields + extra:
        label = FIELD_LABELS.get(k, k) + ('（文档外）' if k in extra else '')
        if key == 'message' and k == 'sender':
            for sk in (sender_sub or ['user_id', 'nickname']):
                data_cols.append((f'data.sender.{sk}', f'{label}.{sk}'))
            continue
        data_cols.append((f'data.{k}', label))
    return [*LOCATOR_COLUMNS, *ENVELOPE_FIELDS, *data_cols, ('payload_json', '完整报文JSON')]


def build_sheet_rows(records: list[dict]) -> dict[str, dict]:
    """返回 {sheet_key: {'columns': [...], 'rows': [...], 'records': [...], 'extra_fields': [...]}}。"""
    out: dict[str, dict] = {}
    doc_sets = {k: frozenset(v) for k, v in DOC_DATA_FIELDS.items()}
    by_sheet: dict[str, list[tuple[tuple, int]]] = {s['key']: [] for s in SHEET_SPECS}
    extra_first_pos: dict[str, dict[str, tuple[tuple, int]]] = {s['key']: {} for s in SHEET_SPECS}
    sender_sub_first_pos: dict[str, tuple[tuple, int]] = {}
    for index, rec in enumerate(records):
        key = rec['sheet_key']
        if key not in by_sheet:
            continue
        spec = SHEET_BY_KEY[key]
        sk = _sort_key(rec, spec['entity'])
        order_tag = (sk, index)
        by_sheet[key].append(order_tag)
        data = rec['payload'].get('data') or {}
        dset = doc_sets[key]
        efp = extra_first_pos[key]
        for k, v in data.items():
            if k not in dset:
                prev = efp.get(k)
                if prev is None or order_tag < prev:
                    efp[k] = order_tag
            if key == 'message' and k == 'sender' and isinstance(v, dict):
                for sub_k in v:
                    prev_s = sender_sub_first_pos.get(sub_k)
                    if prev_s is None or order_tag < prev_s:
                        sender_sub_first_pos[sub_k] = order_tag
    for spec in SHEET_SPECS:
        key = spec['key']
        items = by_sheet.pop(key)
        items.sort()
        positions = [idx for _, idx in items]
        if isinstance(records, ReportRows):
            recs = _SheetView(records, positions)
            rows = _SheetView(records, positions, detail=True)
        else:
            recs = [records[i] for i in positions]
            rows = [_detail_row(r) for r in recs]
        efp = extra_first_pos[key]
        extra = sorted(efp, key=efp.get)
        sender_sub = sorted(sender_sub_first_pos, key=sender_sub_first_pos.get) if key == 'message' else []
        columns = _make_sheet_columns(key, extra, sender_sub)
        out[key] = {'spec': spec, 'columns': columns, 'rows': rows, 'records': recs, 'extra_fields': extra}
    return out


def build_bond_rows(sheets: dict[str, dict]) -> list[dict]:
    return _bonds_into([], sheets)


def _bonds_into(rows, sheets):
    for key in ('match', 'verify'):
        for r in sheets[key]['records']:
            p = r['payload']
            data = p.get('data') or {}
            for b_idx, b in enumerate(data.get('bonds') or [], 1):
                if not isinstance(b, dict):
                    continue
                loc = _locator(r)
                row = {
                    'suite_cn': loc['suite_cn'], 'case_id': loc['case_id'], 'session': loc['session'],
                    'turn_index': loc['turn_index'], 'topic': SHEET_BY_KEY[key]['topic'],
                    'eventId': p.get('eventId'), 'eventType': p.get('eventType'),
                    'data.matchId': data.get('matchId'), 'data.verifyId': data.get('verifyId'),
                    'data.inquiryId': data.get('inquiryId'), 'data.version': data.get('version'),
                    'bond_index': b_idx,
                }
                for bk, bv in b.items():
                    row[f'bond.{bk}'] = _cell_value(bv)
                rows.append(row)
    return rows


BOND_COLUMNS: tuple[tuple[str, str], ...] = (
    ('suite_cn', '测试集'), ('case_id', '案例ID'), ('session', '会话'), ('turn_index', '轮次'),
    ('topic', 'Topic'), ('eventId', '事件编号'), ('eventType', '事件类型'),
    ('data.matchId', '对券编号'), ('data.verifyId', '验券编号'), ('data.inquiryId', '询价编号'),
    ('data.version', '版本'), ('bond_index', '券序号'),
    ('bond.bondCode', '债券代码'), ('bond.bondName', '债券名称'), ('bond.bondId', '债券主键（文档外）'),
    ('bond.faceAmountWan', '面额(万元)'), ('bond.eligible', '是否可押'), ('bond.discount', '折扣原文'),
)


# ---------------------------------------------------------------------------
# 对账与校验
# ---------------------------------------------------------------------------
def _build_reconcile_rows_from_counts(
    sheet_counts: dict[str, int],
    env_seen_by_sheet: dict[str, Counter],
    data_seen_by_sheet: dict[str, Counter],
    extra_fields_by_sheet: dict[str, list[str]],
    b_seen_by_sheet: dict[str, Counter],
    nb_by_sheet: dict[str, int],
    bond_extra_by_sheet: dict[str, list[str]],
) -> list[dict]:
    rows: list[dict] = []
    for spec in SHEET_SPECS:
        key = spec['key']
        n = sheet_counts[key]
        env_seen = env_seen_by_sheet[key]
        data_seen = data_seen_by_sheet[key]
        for ek in ENVELOPE_KEYS:
            cnt = env_seen.get(ek, 0)
            rows.append({'sheet': spec['name'], 'level': '外层信封', 'field': ek, 'in_doc': '是', 'present': cnt, 'total': n,
                         'verdict': '一致' if cnt == n else ('无报文' if n == 0 else f'缺失 {n - cnt} 条'), 'note': ''})
        for ek in sorted(k for k in env_seen if k not in ENVELOPE_KEYS):
            rows.append({'sheet': spec['name'], 'level': '外层信封', 'field': ek, 'in_doc': '否', 'present': env_seen[ek], 'total': n,
                         'verdict': '文档外字段', 'note': ''})
        cond = CONDITIONAL_FIELDS.get(key, {})
        for fk in DOC_DATA_FIELDS[key]:
            cnt = data_seen.get(fk, 0)
            if n == 0:
                verdict = '无报文'
            elif cnt == n:
                verdict = '一致'
            elif fk in cond:
                verdict = f'条件字段（{cnt}/{n}）'
            else:
                verdict = f'缺失 {n - cnt} 条'
            rows.append({'sheet': spec['name'], 'level': 'data', 'field': fk, 'in_doc': '是', 'present': cnt, 'total': n,
                         'verdict': verdict, 'note': cond.get(fk, '')})
        for fk in extra_fields_by_sheet[key]:
            rows.append({'sheet': spec['name'], 'level': 'data', 'field': fk, 'in_doc': '否', 'present': data_seen.get(fk, 0), 'total': n,
                         'verdict': '文档外字段', 'note': 'mq_format 写出的业务库主键（模糊匹配命中时有值），文档 2.2 未列'})
        if key in DOC_BOND_FIELDS:
            b_seen = b_seen_by_sheet[key]
            nb = nb_by_sheet[key]
            for fk in DOC_BOND_FIELDS[key]:
                cnt = b_seen.get(fk, 0)
                rows.append({'sheet': spec['name'], 'level': 'data.bonds[]', 'field': fk, 'in_doc': '是', 'present': cnt, 'total': nb,
                             'verdict': '一致' if cnt == nb else ('无券' if nb == 0 else f'缺失 {nb - cnt} 只'), 'note': ''})
            for fk in bond_extra_by_sheet[key]:
                rows.append({'sheet': spec['name'], 'level': 'data.bonds[]', 'field': fk, 'in_doc': '否', 'present': b_seen[fk], 'total': nb,
                             'verdict': '文档外字段', 'note': 'mq_format 写出的债券业务库主键，文档 2.2 未列'})
    return rows


def reconcile_fields(sheets: dict[str, dict]) -> list[dict]:
    sheet_counts: dict[str, int] = {}
    env_seen_by_sheet: dict[str, Counter] = {}
    data_seen_by_sheet: dict[str, Counter] = {}
    extra_fields_by_sheet: dict[str, list[str]] = {}
    b_seen_by_sheet: dict[str, Counter] = {}
    nb_by_sheet: dict[str, int] = {}
    bond_extra_by_sheet: dict[str, list[str]] = {}
    for spec in SHEET_SPECS:
        key = spec['key']
        recs = sheets[key]['records']
        sheet_counts[key] = len(recs)
        env_seen: Counter = Counter()
        data_seen: Counter = Counter()
        b_seen: Counter = Counter()
        nb = 0
        has_bonds = key in DOC_BOND_FIELDS
        for r in recs:
            p = r['payload']
            data = p.get('data') or {}
            env_seen.update(p.keys())
            data_seen.update(data.keys())
            if has_bonds:
                for b in data.get('bonds') or []:
                    if isinstance(b, dict):
                        nb += 1
                        b_seen.update(b.keys())
        env_seen_by_sheet[key] = env_seen
        data_seen_by_sheet[key] = data_seen
        extra_fields_by_sheet[key] = sheets[key]['extra_fields']
        if has_bonds:
            b_seen_by_sheet[key] = b_seen
            nb_by_sheet[key] = nb
            bond_extra_by_sheet[key] = [k for k in b_seen if k not in DOC_BOND_FIELDS[key]]
    return _build_reconcile_rows_from_counts(
        sheet_counts,
        env_seen_by_sheet,
        data_seen_by_sheet,
        extra_fields_by_sheet,
        b_seen_by_sheet,
        nb_by_sheet,
        bond_extra_by_sheet,
    )


def _strip_prefix(mid: str, session_id: str) -> str:
    pref = f'{session_id}:'
    return mid[len(pref):] if session_id and mid.startswith(pref) else mid


class _VersionEntry(NamedTuple):
    order: tuple[int, int]
    sheet: str
    index: int
    version: Any
    deal_id: Any


def validate_records(sheets: dict[str, dict]) -> list[dict]:
    """报文级校验：eventId 唯一与格式、version 连续、dealId 出现时机、编号格式、状态码值、messageId 关联。"""
    return _validate_into([], sheets)


def _validate_into(issues, sheets):

    def add(rec: dict, rule: str, detail: str) -> None:
        t = rec['turn']
        issues.append({'case_id': t.get('case_id'), 'turn_index': t.get('turn_index'), 'sheet': SHEET_BY_KEY[rec['sheet_key']]['name'],
                       'eventId': rec['payload'].get('eventId'), 'eventType': rec['payload'].get('eventType'), 'rule': rule, 'detail': detail})

    seen_event = set()
    groups: dict[tuple, list[_VersionEntry]] = {}
    for spec in SHEET_SPECS:
        key = spec['key']
        for index, r in enumerate(sheets[key]['records']):
            p = r['payload']
            data = p.get('data') or {}
            eid = str(p.get('eventId') or '')
            ek = (r['scope'], eid)
            if ek in seen_event:
                add(r, 'eventId 重复', f'同一会话内 eventId 重复：{eid}')
            seen_event.add(ek)
            if key != 'message':
                group = (spec['topic'], r['scope'], data.get(spec['entity']))
                groups.setdefault(group, []).append(_VersionEntry(
                    (r['turn_order'], r['seq_in_turn']), key, index, data.get('version'), data.get('dealId'),
                ))
            if key != 'message' and not _EVENT_ID_RE.match(eid):
                add(r, 'eventId 格式', eid)
            sid = str(p.get('sessionId') or '')
            msg = r['turn'].get('message') or {}
            exp_mid = _strip_prefix(str(msg.get('message_id') or ''), sid)
            if str(p.get('messageId') or '') != exp_mid:
                add(r, 'messageId 关联', f"messageId={p.get('messageId')} 期望={exp_mid}")
            for fk, pat in _ID_PATTERNS.items():
                v = data.get(fk)
                if isinstance(v, str) and v and not pat.match(v):
                    add(r, f'{fk} 格式', v)
            if key in ('deal_inquiry',) and 'dealId' in data:
                add(r, 'dealId 出现时机', 'inquiry.* 报文不应带 dealId')
            if key == 'deal_deal' and (not data.get('dealId') or not data.get('tradeDate')):
                add(r, 'dealId 出现时机', 'deal.* 报文缺 dealId 或 tradeDate')
            allowed = _STATUS_ALLOWED.get(key)
            if allowed is not None and data.get('status') not in allowed:
                add(r, 'status 码值', f"status={data.get('status')}")
            if key != 'message' and (not isinstance(data.get('version'), int) or isinstance(data.get('version'), bool)):
                add(r, 'version 缺失', '业务 Topic 的 data 必须带整数 version')
            if key in ('quote', 'deal_inquiry', 'deal_deal'):
                for nk in ('amountWan', 'ratePct'):
                    if data.get(nk) == 0:
                        add(r, '未知值写 0', f'{nk}=0（文档要求未知写 null）')

    # 只留版本与行号。询价、成交仍合并按发送顺序检查，有问题才回读所属报文。
    def source(entry):
        return sheets[entry.sheet]['records'][entry.index]

    for (topic, _scope, eid), entries in groups.items():
        entries.sort(key=lambda entry: entry.order)
        vers = [x.version for x in entries]
        if all(isinstance(v, int) for v in vers) and any(v != i for i, v in enumerate(vers, 1)):
            add(source(entries[0]), 'version 连续', f'{topic} {eid} 按发送顺序的版本序列为 {vers}')
        if topic == REPO_TOPIC_DEAL_DEFAULT:
            deal_ids = {x.deal_id for x in entries if x.deal_id}
            if len(deal_ids) > 1:
                add(source(entries[0]), 'dealId 不变', f'{eid} 出现多个 dealId：{sorted(deal_ids)}')
            seen_deal = False
            for x in entries:
                if x.deal_id:
                    seen_deal = True
                elif seen_deal:
                    add(source(x), 'dealId 不变', f'{eid} 已成交后出现不带 dealId 的报文')
    return issues


# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------
def _accuracy_rows(
    turns: list[dict],
    batch_summary: dict | None,
    *,
    _turn_stats: dict | None = None,
) -> list[dict]:
    rows: list[dict] = []
    if _turn_stats is not None:
        cp_total = int(_turn_stats.get('cp_total') or 0)
        cp_ok = int(_turn_stats.get('cp_ok') or 0)
        col_total = int(_turn_stats.get('col_total') or 0)
        col_ok = int(_turn_stats.get('col_ok') or 0)
    else:
        cp_total = cp_ok = col_total = col_ok = 0
        for turn in turns:
            if turn.get('suite') == 'repo_context':
                cp_total += int(turn.get('expected') is not None)
                cp_ok += int((turn.get('comparison') or {}).get('full_match') is True)
            elif turn.get('suite') == 'collateral_context':
                col_total += 1
                col_ok += int(bool(turn.get('passed')))
    rows.append({'category': '准确率摘要', 'metric': '多轮回购逐消息检查点准确率', 'value': f'{cp_ok}/{cp_total} ({round(cp_ok * 100.0 / max(1, cp_total), 2)}%)', 'note': '取自 runs.jsonl 每轮 comparison.full_match'})
    rows.append({'category': '准确率摘要', 'metric': '验券对券专项轮次通过率', 'value': f'{col_ok}/{col_total} ({round(col_ok * 100.0 / max(1, col_total), 2)}%)', 'note': '取自 runs.jsonl 每轮 passed'})
    acc = (batch_summary or {}).get('accuracy_summary') or {}
    if acc:
        rows.append({'category': '准确率摘要', 'metric': '多轮回购会话终态完整匹配率', 'value': f"{acc.get('repo_context_final_matched')}/{acc.get('repo_context_cases')} ({acc.get('repo_context_final_pass_rate_pct')}%)", 'note': '取自 summary.json'})
        rows.append({'category': '准确率摘要', 'metric': '终态已标注业务字段级准确率', 'value': f"{acc.get('annotated_final_fields_matched')}/{acc.get('annotated_final_fields_total')} ({acc.get('annotated_final_fields_pass_rate_pct')}%)", 'note': '取自 summary.json'})
        rows.append({'category': '准确率摘要', 'metric': '验券对券专项会话通过率', 'value': f"{acc.get('collateral_cases_passed')}/{acc.get('collateral_cases_total')} ({acc.get('collateral_cases_pass_rate_pct')}%)", 'note': '取自 summary.json'})
    return rows


def build_summary_rows(
    turns: list[dict],
    collected: dict,
    sheets: dict[str, dict],
    bond_rows: list[dict],
    field_rows: list[dict],
    issues: list[dict],
    batch_summary: dict | None,
    source_label: str,
    *,
    _summary_stats: dict | None = None,
) -> list[dict]:
    rows: list[dict] = []
    bs = batch_summary or {}
    t_stats = collected.get('_turn_stats')
    if t_stats is not None:
        total_turns = int(t_stats['total'])
        succeeded_turns = int(t_stats['succeeded'])
    else:
        total_turns = len(turns)
        succeeded_turns = sum(1 for t in turns if t.get('execution') == 'succeeded')
    rows.append({'category': '数据来源', 'metric': '跑批结果', 'value': source_label, 'note': f"执行模式 {bs.get('execution_mode') or '-'}；生成于 {bs.get('generated_at') or '-'}"})
    rows.append({'category': '数据来源', 'metric': '业务报文来源', 'value': SOURCE_STORED if collected['mq_source'] == 'stored' else SOURCE_REBUILT, 'note': collected['mq_source_note']})
    rows.append({'category': '数据来源', 'metric': '消息轮次 / 成功轮次', 'value': f'{total_turns} / {succeeded_turns}', 'note': '失败轮次只写 huaxia.repo.message，不写业务 Topic'})
    if collected['errors']:
        rows.append({'category': '数据来源', 'metric': '离线重建异常轮次', 'value': len(collected['errors']), 'note': json.dumps(collected['errors'][:5], ensure_ascii=False)})
    total = 0
    ev_all = Counter()
    for spec in SHEET_SPECS:
        key = spec['key']
        recs = sheets[key]['records']
        total += len(recs)
        if _summary_stats is not None:
            ev = _summary_stats['ev_by_sheet'][key]
        else:
            ev = Counter(str(r['payload'].get('eventType')) for r in recs)
        if key != 'message':
            ev_all.update(ev)
        rows.append({'category': 'Topic 条数', 'metric': f"{spec['topic']}｜{spec['name']}", 'value': len(recs),
                     'note': '；'.join(f'{k} {v}' for k, v in sorted(ev.items())) or '无报文'})
    rows.append({'category': 'Topic 条数', 'metric': '报文合计', 'value': total, 'note': '每条报文一行'})
    rows.append({'category': 'Topic 条数', 'metric': '对券验券 券明细行数', 'value': len(bond_rows), 'note': 'match/verify 报文 bonds 数组逐券展开'})

    rows.append({'category': '事件类型分布', 'metric': '新建 *.created', 'value': sum(v for k, v in ev_all.items() if k.endswith('.created')), 'note': '；'.join(f'{k} {v}' for k, v in sorted(ev_all.items()) if k.endswith('.created'))})
    rows.append({'category': '事件类型分布', 'metric': '修改 *.updated', 'value': sum(v for k, v in ev_all.items() if k.endswith('.updated')), 'note': '；'.join(f'{k} {v}' for k, v in sorted(ev_all.items()) if k.endswith('.updated'))})
    rows.append({'category': '事件类型分布', 'metric': '撤销 *.cancelled', 'value': sum(v for k, v in ev_all.items() if k.endswith('.cancelled')), 'note': '；'.join(f'{k} {v}' for k, v in sorted(ev_all.items()) if k.endswith('.cancelled')) or '无'})
    if _summary_stats is not None:
        unknown = _summary_stats['unknown_events']
    else:
        unknown = Counter(str(r['payload'].get('eventType')) for r in collected['records'] if r['sheet_key'] is None)
    if unknown:
        rows.append({'category': '事件类型分布', 'metric': '无法归类的 eventType', 'value': sum(unknown.values()), 'note': ','.join(sorted(unknown))})

    ent_specs = (('quote', 'quoteId', '行情 quoteId'), ('deal_inquiry', 'inquiryId', '询价 inquiryId'), ('deal_deal', 'dealId', '成交 dealId'),
                 ('match', 'matchId', '对券 matchId'), ('verify', 'verifyId', '验券 verifyId'))
    if _summary_stats is not None:
        ent_ids = _summary_stats['ent_ids']
        ent_max_ver = _summary_stats['ent_max_ver']
        inq_all = _summary_stats['inq_all']
        for key, _ent, label in ent_specs:
            max_ver = 0 if ent_max_ver[key] is None else ent_max_ver[key]
            rows.append({'category': '业务实体', 'metric': label, 'value': len(ent_ids[key]), 'note': f'本表最大 version {max_ver}（按 案例+会话 区分）'})
    else:
        inq_all = set()
        for key, ent, label in ent_specs:
            ids = set()
            max_ver = 0
            for idx, rec in enumerate(sheets[key]['records']):
                data = rec['payload'].get('data') or {}
                if data.get(ent):
                    ids.add((rec['scope'], data[ent]))
                if key in ('deal_inquiry', 'deal_deal'):
                    inq_all.add((rec['scope'], data.get('inquiryId')))
                version = data.get('version') or 0
                max_ver = max(max_ver, version) if idx else version
            rows.append({'category': '业务实体', 'metric': label, 'value': len(ids), 'note': f'本表最大 version {max_ver}（按 案例+会话 区分）'})
    rows.append({'category': '业务实体', 'metric': '询价 inquiryId（询价+成交阶段合计）', 'value': len(inq_all), 'note': '同一 inquiryId 成交后仍沿用'})

    missing = [f for f in field_rows if f['in_doc'] == '是' and str(f['verdict']).startswith('缺失')]
    extra = sorted({f"{f['sheet']}:{f['level']}.{f['field']}" for f in field_rows if f['in_doc'] == '否'})
    rows.append({'category': '字段对账', 'metric': '文档字段缺失', 'value': len(missing), 'note': '；'.join(f"{f['sheet']} {f['level']}.{f['field']} {f['verdict']}" for f in missing) or '无'})
    rows.append({'category': '字段对账', 'metric': '文档外字段', 'value': len(extra), 'note': '；'.join(extra) or '无'})
    rule_cnt = _summary_stats['issue_rule_counts'] if _summary_stats is not None else Counter(i['rule'] for i in issues)
    rows.append({'category': '报文校验', 'metric': '校验问题条数', 'value': len(issues), 'note': '；'.join(f'{k} {v}' for k, v in sorted(rule_cnt.items())) or '全部通过（eventId 唯一/格式、编号格式、version 连续、dealId 时机、码值、messageId 关联）'})
    rows.extend(_accuracy_rows(turns, batch_summary, _turn_stats=t_stats))
    return rows


def _analyze_records_single_pass(records, new_rows):
    """单遍顺序扫描磁盘 ReportRows：一次完成分表排序键、券明细、字段对账、报文校验和统计汇总。"""
    sheet_order_map = {spec['key']: idx for idx, spec in enumerate(SHEET_SPECS)}
    doc_fields_set = {k: frozenset(v) for k, v in DOC_DATA_FIELDS.items()}
    bond_doc_set = {k: frozenset(v) for k, v in DOC_BOND_FIELDS.items()}
    ent_field_for_summary = {
        'quote': 'quoteId',
        'deal_inquiry': 'inquiryId',
        'deal_deal': 'dealId',
        'match': 'matchId',
        'verify': 'verifyId',
    }

    by_sheet: dict[str, list[tuple[tuple, int]]] = {s['key']: [] for s in SHEET_SPECS}
    extra_first_pos: dict[str, dict[str, tuple[tuple, int]]] = {s['key']: {} for s in SHEET_SPECS}
    sender_sub_first_pos: dict[str, tuple[tuple, int]] = {}

    env_seen_by_sheet: dict[str, Counter] = {s['key']: Counter() for s in SHEET_SPECS}
    data_seen_by_sheet: dict[str, Counter] = {s['key']: Counter() for s in SHEET_SPECS}
    b_seen_by_sheet: dict[str, Counter] = {k: Counter() for k in DOC_BOND_FIELDS}
    nb_by_sheet: dict[str, int] = {k: 0 for k in DOC_BOND_FIELDS}
    bond_extra_first_pos: dict[str, dict[str, tuple[tuple, int]]] = {k: {} for k in DOC_BOND_FIELDS}

    raw_bond_rows = new_rows()
    bond_entries: list[tuple[tuple, int]] = []
    bonds_sorted = True
    last_bond_tag = None

    ev_by_sheet: dict[str, Counter] = {s['key']: Counter() for s in SHEET_SPECS}
    unknown_events: Counter = Counter()
    ent_ids: dict[str, set] = {k: set() for k in ent_field_for_summary}
    ent_max_ver: dict[str, Any] = {k: None for k in ent_field_for_summary}
    inq_all: set = set()

    raw_issues = new_rows()
    issue_entries: list[tuple[tuple, int]] = []
    issue_rule_counts: Counter = Counter()
    seen_event_first: dict[tuple, tuple] = {}
    dup_event_buckets: dict[tuple, list[tuple]] = {}
    groups: dict[tuple, list[_VersionEntry]] = {}
    group_first_pos: dict[tuple, tuple] = {}

    def emit_issue(sort_tag: tuple, target_rec: dict, rule: str, detail: str) -> None:
        t = target_rec['turn']
        ipos = len(raw_issues)
        raw_issues.append({
            'case_id': t.get('case_id'),
            'turn_index': t.get('turn_index'),
            'sheet': SHEET_BY_KEY[target_rec['sheet_key']]['name'],
            'eventId': target_rec['payload'].get('eventId'),
            'eventType': target_rec['payload'].get('eventType'),
            'rule': rule,
            'detail': detail,
        })
        issue_rule_counts[rule] += 1
        issue_entries.append((sort_tag, ipos))

    for rec_idx, rec in enumerate(records):
        key = rec['sheet_key']
        p = rec['payload']
        if key not in sheet_order_map:
            if key is None:
                unknown_events[str(p.get('eventType'))] += 1
            continue
        spec = SHEET_BY_KEY[key]
        s_ord = sheet_order_map[key]
        scope = tuple(rec['scope'])
        data = p.get('data') or {}
        sk = _sort_key(rec, spec['entity'])
        order_tag = (sk, rec_idx)
        by_sheet[key].append(order_tag)

        # 1. 列发现（按排序后首见顺序）
        dset = doc_fields_set[key]
        efp = extra_first_pos[key]
        for k, v in data.items():
            if k not in dset:
                prev = efp.get(k)
                if prev is None or order_tag < prev:
                    efp[k] = order_tag
            if key == 'message' and k == 'sender' and isinstance(v, dict):
                for sub_k in v:
                    prev_s = sender_sub_first_pos.get(sub_k)
                    if prev_s is None or order_tag < prev_s:
                        sender_sub_first_pos[sub_k] = order_tag

        # 2. 字段对账计数
        env_seen_by_sheet[key].update(p.keys())
        data_seen_by_sheet[key].update(data.keys())

        # 3. 券明细展开与券字段计数
        if key in DOC_BOND_FIELDS:
            bonds_list = data.get('bonds') or []
            loc = None
            b_doc = bond_doc_set[key]
            b_efp = bond_extra_first_pos[key]
            sheet_bond_ord = 0 if key == 'match' else 1
            for b_idx, b in enumerate(bonds_list, 1):
                if not isinstance(b, dict):
                    continue
                nb_by_sheet[key] += 1
                b_seen_by_sheet[key].update(b.keys())
                for bk in b:
                    if bk not in b_doc:
                        prev_b = b_efp.get(bk)
                        if prev_b is None or order_tag < prev_b:
                            b_efp[bk] = order_tag
                if loc is None:
                    loc = _locator(rec)
                brow = {
                    'suite_cn': loc['suite_cn'], 'case_id': loc['case_id'], 'session': loc['session'],
                    'turn_index': loc['turn_index'], 'topic': spec['topic'],
                    'eventId': p.get('eventId'), 'eventType': p.get('eventType'),
                    'data.matchId': data.get('matchId'), 'data.verifyId': data.get('verifyId'),
                    'data.inquiryId': data.get('inquiryId'), 'data.version': data.get('version'),
                    'bond_index': b_idx,
                }
                for bk, bv in b.items():
                    brow[f'bond.{bk}'] = _cell_value(bv)
                bpos = len(raw_bond_rows)
                raw_bond_rows.append(brow)
                btag = (sheet_bond_ord, sk, rec_idx, b_idx)
                if bonds_sorted and last_bond_tag is not None and btag < last_bond_tag:
                    bonds_sorted = False
                last_bond_tag = btag
                bond_entries.append((btag, bpos))

        # 4. 汇总计数
        ev_by_sheet[key][str(p.get('eventType'))] += 1
        ent = ent_field_for_summary.get(key)
        if ent is not None:
            if data.get(ent):
                ent_ids[key].add((scope, data[ent]))
            if key in ('deal_inquiry', 'deal_deal'):
                inq_all.add((scope, data.get('inquiryId')))
            ver_val = data.get('version') or 0
            cur_max = ent_max_ver[key]
            ent_max_ver[key] = ver_val if cur_max is None else max(cur_max, ver_val)

        # 5. 单条报文校验与跨报文分组登记
        eid = str(p.get('eventId') or '')
        rec_val_tag = (s_ord, sk, rec_idx)
        ek = (scope, eid)
        first = seen_event_first.get(ek)
        if first is None:
            seen_event_first[ek] = rec_val_tag
        else:
            bucket = dup_event_buckets.get(ek)
            if bucket is None:
                dup_event_buckets[ek] = [first, rec_val_tag]
            else:
                bucket.append(rec_val_tag)
        if key != 'message':
            g_key = (spec['topic'], scope, data.get(spec['entity']))
            groups.setdefault(g_key, []).append(
                _VersionEntry((rec['turn_order'], rec['seq_in_turn']), key, rec_idx, data.get('version'), data.get('dealId'))
            )
            prev_gpos = group_first_pos.get(g_key)
            if prev_gpos is None or rec_val_tag < prev_gpos:
                group_first_pos[g_key] = rec_val_tag
        if key != 'message' and not _EVENT_ID_RE.match(eid):
            emit_issue((0, rec_val_tag, 1), rec, 'eventId 格式', eid)
        sid = str(p.get('sessionId') or '')
        msg = rec['turn'].get('message') or {}
        exp_mid = _strip_prefix(str(msg.get('message_id') or ''), sid)
        if str(p.get('messageId') or '') != exp_mid:
            emit_issue((0, rec_val_tag, 2), rec, 'messageId 关联', f"messageId={p.get('messageId')} 期望={exp_mid}")
        for p_idx, (fk, pat) in enumerate(_ID_PATTERNS.items(), 3):
            v = data.get(fk)
            if isinstance(v, str) and v and not pat.match(v):
                emit_issue((0, rec_val_tag, p_idx), rec, f'{fk} 格式', v)
        if key in ('deal_inquiry',) and 'dealId' in data:
            emit_issue((0, rec_val_tag, 10), rec, 'dealId 出现时机', 'inquiry.* 报文不应带 dealId')
        if key == 'deal_deal' and (not data.get('dealId') or not data.get('tradeDate')):
            emit_issue((0, rec_val_tag, 11), rec, 'dealId 出现时机', 'deal.* 报文缺 dealId 或 tradeDate')
        allowed = _STATUS_ALLOWED.get(key)
        if allowed is not None and data.get('status') not in allowed:
            emit_issue((0, rec_val_tag, 12), rec, 'status 码值', f"status={data.get('status')}")
        if key != 'message' and (not isinstance(data.get('version'), int) or isinstance(data.get('version'), bool)):
            emit_issue((0, rec_val_tag, 13), rec, 'version 缺失', '业务 Topic 的 data 必须带整数 version')
        if key in ('quote', 'deal_inquiry', 'deal_deal'):
            for n_idx, nk in enumerate(('amountWan', 'ratePct'), 14):
                if data.get(nk) == 0:
                    emit_issue((0, rec_val_tag, n_idx), rec, '未知值写 0', f'{nk}=0（文档要求未知写 null）')

    # 组装各 Topic 表视图（仅排序轻量元组，不再重读 records）
    sheets: dict[str, dict] = {}
    sheet_counts: dict[str, int] = {}
    extra_fields_by_sheet: dict[str, list[str]] = {}
    is_disk_rows = isinstance(records, ReportRows)
    for spec in SHEET_SPECS:
        key = spec['key']
        items = by_sheet.pop(key)
        items.sort()
        positions = [idx for _, idx in items]
        sheet_counts[key] = len(positions)
        if is_disk_rows:
            recs = _SheetView(records, positions)
            rows = _SheetView(records, positions, detail=True)
        else:
            recs = [records[i] for i in positions]
            rows = [_detail_row(r) for r in recs]
        efp = extra_first_pos[key]
        extra = sorted(efp, key=efp.get)
        extra_fields_by_sheet[key] = extra
        sender_sub = sorted(sender_sub_first_pos, key=sender_sub_first_pos.get) if key == 'message' else []
        columns = _make_sheet_columns(key, extra, sender_sub)
        sheets[key] = {'spec': spec, 'columns': columns, 'rows': rows, 'records': recs, 'extra_fields': extra}

    if bonds_sorted or not bond_entries:
        bond_rows = raw_bond_rows
    else:
        bond_entries.sort(key=lambda x: x[0])
        bond_rows = _IndexedRowsView(raw_bond_rows, [pos for _, pos in bond_entries])

    bond_extra_by_sheet = {
        k: sorted(bond_extra_first_pos[k], key=bond_extra_first_pos[k].get)
        for k in DOC_BOND_FIELDS
    }
    field_rows = _build_reconcile_rows_from_counts(
        sheet_counts,
        env_seen_by_sheet,
        data_seen_by_sheet,
        extra_fields_by_sheet,
        b_seen_by_sheet,
        nb_by_sheet,
        bond_extra_by_sheet,
    )

    # 仅在确实发现重复 eventId 或跨版本异常时回读个别异常记录
    for (_scope, eid), bucket in dup_event_buckets.items():
        bucket.sort()
        for dup_tag in bucket[1:]:
            dup_rec = records[dup_tag[2]]
            emit_issue((0, dup_tag, 0), dup_rec, 'eventId 重复', f'同一会话内 eventId 重复：{eid}')

    ordered_groups = sorted(groups.items(), key=lambda kv: group_first_pos[kv[0]])
    for g_seq, ((topic, _scope, eid), entries) in enumerate(ordered_groups):
        entries.sort(key=lambda entry: entry.order)
        vers = [x.version for x in entries]
        if all(isinstance(v, int) for v in vers) and any(v != i for i, v in enumerate(vers, 1)):
            emit_issue((1, g_seq, 0), records[entries[0].index], 'version 连续', f'{topic} {eid} 按发送顺序的版本序列为 {vers}')
        if topic == REPO_TOPIC_DEAL_DEFAULT:
            deal_ids = {x.deal_id for x in entries if x.deal_id}
            if len(deal_ids) > 1:
                emit_issue((1, g_seq, 1), records[entries[0].index], 'dealId 不变', f'{eid} 出现多个 dealId：{sorted(deal_ids)}')
            seen_deal = False
            sub_k = 2
            for x in entries:
                if x.deal_id:
                    seen_deal = True
                elif seen_deal:
                    emit_issue((1, g_seq, sub_k), records[x.index], 'dealId 不变', f'{eid} 已成交后出现不带 dealId 的报文')
                    sub_k += 1

    if not issue_entries:
        issues = raw_issues
    else:
        already_ordered = all(
            issue_entries[i - 1][0] <= issue_entries[i][0]
            for i in range(1, len(issue_entries))
        )
        if already_ordered:
            issues = raw_issues
        else:
            issue_entries.sort(key=lambda x: x[0])
            issues = _IndexedRowsView(raw_issues, [pos for _, pos in issue_entries])

    summary_stats = {
        'ev_by_sheet': ev_by_sheet,
        'unknown_events': unknown_events,
        'ent_ids': ent_ids,
        'ent_max_ver': ent_max_ver,
        'inq_all': inq_all,
        'issue_rule_counts': issue_rule_counts,
    }
    return sheets, bond_rows, field_rows, issues, summary_stats


# ---------------------------------------------------------------------------
# 导出入口
# ---------------------------------------------------------------------------
def export_money_kafka_workbook(
    turns: list[dict],
    output_path: Path,
    *,
    mq_source: str = 'auto',
    fuzzy: str = 'local',
    batch_summary: dict | None = None,
    source_label: str = '',
) -> dict:
    """生成按 Kafka Topic 分 sheet 的 Excel，返回对账结果字典（可写入 summary.json）。"""
    output_path = Path(output_path).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        def new_rows():
            return ReportRows(stack.enter_context(tempfile.TemporaryFile(dir=output_path.parent)))

        collected = _collect_into(new_rows(), turns, mq_source, fuzzy, True)
        return _write_workbook(turns, output_path, batch_summary, source_label, collected, new_rows)


def _write_workbook(turns, output_path, batch_summary, source_label, collected, new_rows):
    sheets, bond_rows, field_rows, issues, summary_stats = _analyze_records_single_pass(collected['records'], new_rows)
    summary_rows = build_summary_rows(
        turns,
        collected,
        sheets,
        bond_rows,
        field_rows,
        issues,
        batch_summary,
        source_label,
        _summary_stats=summary_stats,
    )

    src_note = f"来源：{source_label or '-'}｜业务报文：{SOURCE_STORED if collected['mq_source'] == 'stored' else SOURCE_REBUILT}｜字段口径：docs/资金业务Kafka接口说明.md"
    wb = Workbook('华夏理财资金Kafka主题解析结果')
    wb.sheet('跑批统计汇总', [('category', '统计维度'), ('metric', '指标'), ('value', '数值'), ('note', '说明')], summary_rows,
             note='资金跑批结果按 Kafka Topic 表结构展开：每张 Topic 表一行一条报文；本表汇总各 Topic 条数、事件类型分布、撤销/修改计数、字段对账与准确率。',
             source=src_note, freeze=2)
    for spec in SHEET_SPECS:
        sh = sheets[spec['key']]
        wb.sheet(spec['name'], sh['columns'], sh['rows'],
                 note=spec['note'] + ' 列：定位列｜外层信封｜data 字段（文档字段在前，标「文档外」的为 mq_format 额外写出）｜完整报文JSON。空白单元格 = null 或空字符串，以完整报文JSON为准。',
                 source=src_note, freeze=6)
    wb.sheet('对券验券 券明细', list(BOND_COLUMNS), bond_rows,
             note='huaxia.repo.collateral.match / verify 报文中 data.bonds 逐券展开，一只券一行，用 eventId 关联上游报文行。', source=src_note, freeze=4)
    wb.sheet('字段对账', [('sheet', '工作表'), ('level', '层级'), ('field', '字段'), ('in_doc', '文档定义'), ('present', '出现条数'),
                       ('total', '应出现条数'), ('verdict', '结论'), ('note', '说明')], field_rows,
             note='逐 Topic 对照 docs/资金业务Kafka接口说明.md 2.2 节字段：文档有而报文缺 = 缺失；报文有而文档无 = 文档外字段。', source=src_note, freeze=3)
    wb.sheet('报文校验', [('case_id', '案例ID'), ('turn_index', '轮次'), ('sheet', '工作表'), ('eventId', '事件编号'), ('eventType', '事件类型'),
                       ('rule', '校验规则'), ('detail', '明细')],
             issues or [{'case_id': '-', 'turn_index': None, 'sheet': '-', 'eventId': '-', 'eventType': '-', 'rule': '全部通过', 'detail': '无校验问题'}],
             note='报文级校验：eventId 会话内唯一且格式正确；编号 INQ-/DL-/QT-/CM-/CV-{日期}-{会话短哈希}-{序号}；同一实体 version 从 1 连续加 1；dealId 只在 deal.* 出现且之后不变；状态码值；未知金额/利率不写 0；messageId 与输入消息关联。',
             source=src_note, freeze=3)

    out_path, verify = publish_workbook(output_path, wb.save, lambda path: validate_file(path, wb))

    topic_counts = {spec['name']: len(sheets[spec['key']]['records']) for spec in SHEET_SPECS}
    row_counts = {s['name']: s['data_rows'] for s in verify['sheets']}
    reconciliation = {
        name: {'mq_messages': cnt, 'excel_rows': row_counts.get(name), 'match': row_counts.get(name) == cnt}
        for name, cnt in topic_counts.items()
    }
    try:
        file_label = out_path.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        file_label = out_path.name
    verify['file'] = file_label
    return {
        'file': file_label,
        'file_abs': str(out_path),
        'mq_source': collected['mq_source'],
        'mq_source_note': collected['mq_source_note'],
        'rebuild_errors': collected['errors'],
        'topic_counts': topic_counts,
        'bond_rows': len(bond_rows),
        'row_reconciliation': reconciliation,
        'missing_doc_fields': [f"{f['sheet']}:{f['level']}.{f['field']}:{f['verdict']}" for f in field_rows if f['in_doc'] == '是' and str(f['verdict']).startswith('缺失')],
        'extra_fields': sorted({f"{f['sheet']}:{f['level']}.{f['field']}" for f in field_rows if f['in_doc'] == '否'}),
        'validation_issues': len(issues),
        'validation_issue_rules': dict(summary_stats['issue_rule_counts']),
        'validation_issue_samples': list(islice(issues, 20)),
        'columns': {spec['name']: [k for k, _ in sheets[spec['key']]['columns']] for spec in SHEET_SPECS},
        'xlsx_verification': verify,
    }


def main(argv: Iterable[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='资金跑批结果（runs.jsonl）按 Kafka Topic 表结构离线导出 Excel')
    ap.add_argument('--runs-dir', type=Path, required=True, help='跑批输出目录（含 runs.jsonl，可含 summary.json）')
    ap.add_argument('--output-dir', type=Path, help='输出目录（默认与 --runs-dir 相同）')
    ap.add_argument('--tag', default='', help='文件名后缀，如 difytest_full → 资金语料_Kafka主题解析结果_difytest_full.xlsx')
    ap.add_argument('--file-name', default='', help='完整文件名（优先于 --tag）')
    ap.add_argument('--mq-source', choices=('auto', 'stored', 'rebuild'), default='auto',
                    help='auto：已有当前格式报文则直接用，否则离线重建；stored：只用已有报文；rebuild：总是用当前 mq_format 重建')
    ap.add_argument('--fuzzy', choices=('local', 'none'), default='local',
                    help='离线重建沿用原匹配记录。local 允许缺失时查询显式配置的本地同步目录，none 不补查')
    ap.add_argument('--report-json', type=Path, help='可选：把对账结果写到该 JSON 文件')
    args = ap.parse_args(list(argv) if argv is not None else None)

    runs_dir = args.runs_dir if args.runs_dir.is_absolute() else (ROOT / args.runs_dir)
    summary_path = runs_dir / 'summary.json'
    batch_summary = json.loads(summary_path.read_text(encoding='utf-8')) if summary_path.is_file() else None
    out_dir = args.output_dir or runs_dir
    out_dir = out_dir if out_dir.is_absolute() else (ROOT / out_dir)
    if args.file_name:
        name = args.file_name
    else:
        stem = Path(DEFAULT_FILE_NAME).stem
        name = f'{stem}_{args.tag}.xlsx' if args.tag else DEFAULT_FILE_NAME
    try:
        label = runs_dir.resolve().relative_to(ROOT.resolve()).as_posix() + '/runs.jsonl'
    except ValueError:
        label = str(runs_dir / 'runs.jsonl')
    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryFile(dir=out_dir) as fp:
        turns = ReportRows(fp)
        for turn in _iter_runs(runs_dir):
            turns.append(turn)
        report = export_money_kafka_workbook(turns, out_dir / name, mq_source=args.mq_source, fuzzy=args.fuzzy,
                                             batch_summary=batch_summary, source_label=label)
    if args.report_json:
        rp = args.report_json if args.report_json.is_absolute() else (ROOT / args.report_json)
        rp.parent.mkdir(parents=True, exist_ok=True)
        rp.write_text(json.dumps({k: v for k, v in report.items() if k != 'file_abs'}, ensure_ascii=False, indent=2), encoding='utf-8')
    brief = {k: v for k, v in report.items() if k not in ('columns', 'validation_issue_samples', 'file_abs')}
    print(json.dumps(brief, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
