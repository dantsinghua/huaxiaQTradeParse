"""安琳 2026-12-22 裁决。仅在已固定的资金 222 条中替换第 28 条的判定。

python -B scripts/score_money_28_ruling_1222.py ARCHIVE
ARCHIVE 为同一次运行的 0001.gz 至 0222.gz。仅输出白名单汇总，禁止回显输入。
退出码 0 表示新口径全通过，1 表示有未通过项，2 表示证据不完整或无法复算。
"""

import argparse
from copy import deepcopy
import gzip
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if __name__ == '__main__':
    sys.path.insert(0, str(ROOT))

from huaxia.workflow_wire import loads_workflow_object
from scripts.export_money_kafka_excel import attach_runtime_repo_mq
from scripts.test_context_dify import compare, returned_view, scope

VERSION = 'money-28-2026-12-22-v1'
TOTAL = 222
TARGET = 28
DATASET = ROOT / 'datasets/context/cases.jsonl'
DATASET_SHA256 = '68b0c8aa051401ad4df6d2e794911783ee829defc97c4c0ee49a41f3117fabde'


def _one(rows):
    if isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict):
        return rows[0]
    return {}


def _matches(row, **values):
    return isinstance(row, dict) and all(row.get(k) == v for k, v in values.items())


def _terms(row):
    return _matches(row.get('fields'), funding_direction='借', tenor='1D',
                    amount_wan=42770, rate_pct=1.48, amount_parts_wan=[18780, 8610, 15380])


def _mq_payloads(message, result, state, supplied):
    if supplied is not None:
        return supplied, 'provided'
    if 'repo_mq_messages' in result:
        return result['repo_mq_messages'], 'recorded'
    # 第 28 条是该会话首轮。Dify 原始返回未存 MQ 时只在副本构造业务报文，不访问 Kafka。
    projected = deepcopy(dict(result, state=state))
    attach_runtime_repo_mq(projected, message, {}, workflow_authoritative=True)
    return projected.get('repo_mq_messages'), 'rebuilt_offline'


def _one_mq_inquiry(message, payloads):
    event = _one(payloads)
    data = event.get('data')
    session = message.get('conversation_id')
    im = message.get('im')
    wire_id = im.get('message_id') if isinstance(im, dict) else None
    wire_id = wire_id or str(message.get('message_id')).removeprefix(f'{session}:')
    return (
        _matches(event, eventType='inquiry.created', messageId=wire_id, sessionId=session)
        and _matches(data, status='open', direction='借', tenor='1D', amountWan=42770, ratePct=1.48)
        and bool(data.get('inquiryId')) and 'dealId' not in data
    )


def check_turn(message, result, state, *, mq_messages=None):
    """核对第 28 条的独立单轮快照，不修改传入对象。"""
    current = _one(result.get('current_results'))
    inquiry = _one(state.get('inquiries'))
    row = _one(result.get('business_rows'))
    wide = _one(result.get('money_rows'))
    record = _one(result.get('business_records'))
    registry = state.get('business_quotes')
    registered = _one(list(registry.values())) if isinstance(registry, dict) else {}
    iid, qid = current.get('inquiry_id'), current.get('quote_id')
    mid, sender = message.get('message_id'), message.get('sender_id')
    sources, quote_links = state.get('sources'), state.get('message_quote_links')
    links = dict(entity_type='inquiry', entity_id=iid, quote_id=qid, active=True)
    origin = dict(created_message_id=mid, counterparty_sender_id=sender, status='draft')
    checks = {
        'received': bool(mid and sender) and message.get('message_direction') == 'received'
                    and isinstance(sources, dict) and _matches(sources.get(mid), message_direction='received'),
        'message_links': isinstance(quote_links, dict) and quote_links.get(mid) == [qid],
        'processed': _matches(result, processing_status='ok', message_id=mid)
                     and _matches(state, last_message_id=mid, conversation_id=message.get('conversation_id'),
                                  source_account_id=message.get('source_account_id')),
        'one_open': bool(iid and qid) and _matches(_one(result.get('changes')), event_type='open', inquiry_id=iid),
        'current': _matches(current, **origin) and _terms(current),
        'ledger': _matches(inquiry, **origin, inquiry_id=iid, business_quote_id=qid) and _terms(inquiry),
        'record': _matches(record, **links) and _terms(record),
        'registry': bool(registered) and list(registry) == [qid] and _matches(registered, **links)
                    and _terms(registered),
        'no_market': result.get('quote_results') == [] and state.get('quotes') == []
                     and not result.get('independent_market')
                     and not (result.get('message_analysis') or {}).get('observation_only'),
        'no_deal': result.get('deal_results') == [] and result.get('final_results') == []
                   and state.get('deals') == []
                   and not any(item.get('deal_id') for item in (current, inquiry, row, wide, record, registered)),
        'business': _matches(row, intent_category='询价', sub_intent='对方新增询价', inquiry_id=iid,
                             our_direction='借', repo_direction='正回购', tenor='1D',
                             counter_amount_wan=42770, counter_rate_pct=1.48,
                             our_rate_pct=None, our_amount_wan=None, deal_amount_wan=None, deal_rate_pct=None),
        'wide': _matches(wide, intent='询价', our_direction='借', repo_direction='正回购', tenor='1D',
                         counter_amount=42770, counter_rate=1.48, our_rate=None, our_amount=None,
                         deal_amount=None, deal_rate=None),
    }
    mq, source = _mq_payloads(message, result, state, mq_messages)
    checks['mq'] = _one_mq_inquiry(message, mq)
    if mq_messages is not None and 'repo_mq_messages' in result:
        checks['recorded_mq'] = _one_mq_inquiry(message, result['repo_mq_messages'])
    counts = {
        key: len(obj[key]) if isinstance(obj.get(key), list) else None
        for obj, keys in ((result, ('current_results', 'business_records', 'business_rows', 'money_rows',
                                    'quote_results', 'deal_results', 'final_results')),
                          (state, ('inquiries', 'quotes', 'deals'))) for key in keys
    }
    counts['business_quotes'] = len(registry) if isinstance(registry, dict) else None
    counts['mq_total'] = len(mq) if isinstance(mq, list) else None
    for kind in ('inquiry', 'quote', 'deal'):
        counts['mq_' + kind] = sum(
            isinstance(item, dict) and str(item.get('eventType')).startswith(kind + '.')
            for item in mq
        ) if isinstance(mq, list) else None
    return {'passed': all(checks.values()), 'checks': checks, 'counts': counts, 'mq_source': source}


def summarize(original, turn_28):
    """以逐消息布尔判定重算两列。保留前后两次失败，不将裁决视作固定加分。"""
    if (len(original) != TOTAL or any(type(v) is not bool for v in original)
            or type(turn_28.get('passed')) is not bool):
        raise ValueError('INCOMPLETE_VERDICTS')

    def column(scores):
        return {
            'total': len(scores), 'matched': sum(scores), 'match_28': scores[TARGET - 1],
            'failed_indices': [i for i, ok in enumerate(scores, 1) if not ok],
        }

    updated = list(original)
    updated[TARGET - 1] = turn_28['passed']
    return {
        'version': VERSION, 'original': column(original), 'adjudicated': column(updated),
        'changed_indices': [i for i, (a, b) in enumerate(zip(original, updated), 1) if a != b],
        'turn_28': turn_28,
    }


def score_archive(directory):
    """按原评分器逐会话、逐日期保留最近返回视图，不向第 29 条以后注入新状态。"""
    directory = Path(directory)
    if {p.name for p in directory.glob('*.gz')} != {f'{i:04d}.gz' for i in range(1, TOTAL + 1)}:
        raise ValueError('ARCHIVE_INCOMPLETE')
    raw = DATASET.read_bytes().replace(b'\r\n', b'\n')
    if hashlib.sha256(raw).hexdigest() != DATASET_SHA256:
        raise ValueError('DATASET_VERSION_MISMATCH')
    original = []
    turn_28 = None
    runs, conversations, messages = set(), set(), set()
    digest = hashlib.sha256()
    for line in raw.splitlines():
        case = json.loads(line)
        checkpoints = {x['after_message_id']: x['expected'] for x in case['checkpoints']}
        conversation, views = None, {}
        for source in case['messages']:
            index = len(original) + 1
            compressed = (directory / f'{index:04d}.gz').read_bytes()
            digest.update(hashlib.sha256(compressed).digest())
            entry = json.loads(gzip.decompress(compressed))
            db, turn = entry['db'], entry['turn']
            rid = db['rid']
            if (db['status'] != 'succeeded' or db['fails'] or not rid or rid in runs
                    or rid != turn['workflow_run_id']):
                raise ValueError('EXECUTION_EVIDENCE_INVALID')
            runs.add(rid)
            message = json.loads(db['payload'])
            # 上传时重编 ID。逐条核对原表顺序、时间、收发方向和全文，另核实请求与回执身份。
            if (any(message[k] != source[k] for k in ('raw_text', 'message_direction', 'message_time'))
                    or any(message[k] != turn['message'][k] for k in (
                        'message_id', 'conversation_id', 'source_account_id', 'sender_id',
                        'raw_text', 'message_direction', 'message_time'))):
                raise ValueError('MESSAGE_EVIDENCE_MISMATCH')
            identity = (message['source_account_id'], message['conversation_id'])
            key = (*identity, message['message_id'])
            if key in messages:
                raise ValueError('MESSAGE_REUSED')
            messages.add(key)
            if conversation is None:
                if identity in conversations:
                    raise ValueError('CONVERSATION_REUSED')
                conversation = identity
                conversations.add(identity)
            elif conversation != identity:
                raise ValueError('CONVERSATION_CHANGED')
            result = loads_workflow_object(db['result'], 'result')
            state = loads_workflow_object(db['out'], 'state')
            views[scope(message)] = returned_view(message, dict(result, state=state))
            actual = [row for rows in views.values() for row in rows]
            original.append(compare(checkpoints[source['message_id']], actual)['full_match'])
            if index == TARGET:
                turn_28 = check_turn(message, result, state)
    report = summarize(original, turn_28)
    report.update(dataset_sha256=DATASET_SHA256, archive_sha256=digest.hexdigest(),
                  rule_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    args = parser.parse_args()
    try:
        report = score_archive(args.archive)
    except Exception:  # 物料不可信，异常文本和 traceback 可能含原文。
        print(json.dumps({'version': VERSION, 'error': 'ARCHIVE_VALIDATION_FAILED'}))
        return 2
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 1 if report['adjudicated']['failed_indices'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
