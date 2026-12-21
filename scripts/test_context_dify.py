#!/usr/bin/env python3
"""Sequential real Dify context acceptance; gold never enters the client input."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sys
import threading
import time
from urllib.parse import urlparse
import zipfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.context_client import DifyContextClient
from scripts.export_excel_results import Workbook, scalar, NS

MESSAGE_FIELDS = ('message_id', 'conversation_id', 'source_account_id', 'sender_id',
                  'message_direction', 'message_time', 'raw_text')
REFERENCE_FIELDS = ('reply_to_message_id', 'reference_source_account_id', 'reference_conversation_id')
REPLY_FIELDS = ('message_id', 'source_account_id', 'conversation_id', 'status')
BUSINESS_FIELDS = ('our_account_raw', 'funding_direction', 'huaxia_repo_direction',
                   'tenor', 'amount_wan', 'rate_pct', 'counterparty_account_raw',
                   'counterparty_institution_raw', 'our_trader_raw', 'counterparty_trader_raw')
FIELDS = BUSINESS_FIELDS + ('status',)
NOTE = ('真实本地Dify序列回放；confirmed仅表示解析要素完整。仅对独立金标已标注字段评分；'
        '实际值为每个scope最近一次API返回的current_results，内部state仅用于后续请求，不参与评分。'
        '所有旧内部state口径的222/222均不能作为实际接口返回结果验收，须从留存响应重新评分；旧报告保留。'
        '未标注字段单列缺口。忽略测试inquiry_id；缺失、多余记录均失败。'
        'dslhash为调用前后本地发布元数据声明，非服务端运行图哈希证明；跨发布不能宣称同版本通过。'
        '汇总为JSON证据快照，不含Excel计算公式。')


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def core_message(message):
    result = {key: message[key] for key in MESSAGE_FIELDS}
    if any(not isinstance(value, str) for value in result.values()):
        raise ValueError('CORE_MESSAGE_FIELDS_MUST_BE_STRINGS')
    # 仅转发实际被引消息的定位信息，其他标注、快照正文和预期字段不进请求。
    for key in REFERENCE_FIELDS:
        if message.get(key) is not None:
            if not isinstance(message[key], str):
                raise ValueError('REFERENCE_INVALID')
            result[key] = message[key]
    if message.get('reply_reference') is not None:
        ref = message['reply_reference']
        if not isinstance(ref, dict) or any(not isinstance(ref[k], str) for k in REPLY_FIELDS if k in ref):
            raise ValueError('REFERENCE_INVALID')
        result['reply_reference'] = {k: ref[k] for k in REPLY_FIELDS if k in ref}
    return result


def historical_correction(message):
    """日期词只用于验收未引用的历史修改请求，不决定选取哪一天。"""
    text = message['raw_text']
    if not re.search(r'昨天|昨日(?!中债)|前天|前日|上(?:一)?个?交易日', text):
        return False
    # 明确表示不改旧单时，新一笔当日需求照常验收。
    action = r'(?:修改|更改|改|更正|写错|调整|调到|调为|换户|换成|换为|撤|取消|作废|确认成交|成交了|\bdone\b)'
    negative = r'(?:不需要|不用|不必|无需|不要|没有|未曾|没|不|未|别)(?:再|另行)?\s*'
    return bool(re.search(action, re.sub(negative + action, '', text, flags=re.I), re.I))


def local_scope(message):
    stamp = datetime.fromisoformat(message['message_time'].replace('Z', '+00:00'))
    zone = timezone(timedelta(hours=8))
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=zone)
    day = stamp.astimezone(zone).date()
    return message['source_account_id'], message['conversation_id'], day.isoformat()


def reference_id(message):
    ref = message.get('reply_reference', {})
    if not isinstance(ref, dict):
        raise ValueError('REFERENCE_INVALID')
    direct, nested = message.get('reply_to_message_id'), ref.get('message_id')
    for value in (direct, nested):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ValueError('REFERENCE_INVALID')
    if direct and nested and direct != nested:
        raise ValueError('REFERENCE_ID_CONFLICT')
    for field in ('source_account_id', 'conversation_id'):
        for owner in (message.get('reference_' + field), ref.get(field)):
            if owner is not None and owner != message[field]:
                raise ValueError('REFERENCE_SCOPE_MISMATCH')
    if ref.get('status') in ('unresolved', 'ambiguous', 'unsupported'):
        raise ValueError('REFERENCE_UNRESOLVED')
    target = direct or nested
    if not target and (message.get('reply_reference') is not None
                       or any(message.get(k) is not None for k in REFERENCE_FIELDS)):
        raise ValueError('REFERENCE_UNRESOLVED')
    return target


def scope(message, accepted=None):
    """只认本次回放中已核验成功的同账户、同会话消息。"""
    today = local_scope(message)
    ref = reference_id(message)
    if not ref:
        return today
    key = (accepted or {}).get(ref)
    if not key or ref == message['message_id']:
        raise ValueError('REFERENCE_UNRESOLVED')
    if len(key) != 3 or tuple(key[:2]) != today[:2] or key[2] > today[2]:
        raise ValueError('REFERENCE_SCOPE_MISMATCH')
    return tuple(key)


def request_scope(request, accepted):
    message = request['message']
    key = scope(message, accepted)
    state = request['state']
    if not isinstance(state, dict) or (not state and reference_id(message)):
        raise ValueError('REFERENCE_STATE_UNAVAILABLE')
    if state and (state.get('source_account_id'), state.get('conversation_id'), state.get('business_date')) != key:
        raise ValueError('REQUEST_SCOPE_MISMATCH')
    for previous in request.get('history', ()):
        if ((previous.get('source_account_id'), previous.get('conversation_id')) != key[:2]
                or (accepted or {}).get(previous.get('message_id')) not in (None, key)):
            raise ValueError('REQUEST_HISTORY_SCOPE_MISMATCH')
    return key


def check_reference_notice(message, result, prior, key):
    if not historical_correction(message) or key != local_scope(message):
        return
    analysis = result.get('message_analysis') or {}
    warned = (analysis.get('fact_kind') == 'HISTORICAL_REFERENCE_REQUIRED'
              or any(isinstance(item, dict) and item.get('code') == 'HISTORICAL_REFERENCE_REQUIRED'
                     for item in result.get('issues') or []))
    if result.get('processing_status') != 'needs_clarification' or not warned:
        raise ValueError('HISTORICAL_REFERENCE_NOTICE_MISSING')
    if any(result.get(k) for k in ('amendment_results', 'quote_results', 'deal_results', 'collateral_results')):
        raise ValueError('UNREFERENCED_HISTORICAL_ACTION')
    # 仅有单条 API 返回的只读评分调用没有前态。顺序回放和快照始终传入真实请求前态。
    if prior is None:
        return
    for field in ('inquiries', 'quotes', 'deals', 'collateral_records'):
        if result['state'].get(field, []) != prior.get(field, []):
            raise ValueError('UNREFERENCED_HISTORICAL_CHANGE')


def fields(record):
    values = dict(record.get('fields', record))
    values['status'] = record.get('status')
    return {key: values[key] for key in FIELDS if key in values}


def returned_view(message, result, *, accepted=None, prior=None):
    """Validate the response, but never score its persistent inquiry state."""
    if result.get('message_id') != message['message_id']:
        raise ValueError('RESPONSE_MESSAGE_MISMATCH')
    state = result['state']
    key = scope(message, accepted)
    if (state.get('source_account_id'), state.get('conversation_id'),
            state.get('business_date')) != key:
        raise ValueError('RESPONSE_SCOPE_MISMATCH')
    if not isinstance(state.get('inquiries'), list):
        raise ValueError('RESPONSE_INQUIRIES_INVALID')
    current = result.get('current_results')
    if not isinstance(current, list) or any(not isinstance(r, dict)
            or not isinstance(r.get('fields'), dict) or not isinstance(r.get('status'), str)
            for r in current):
        raise ValueError('RESPONSE_CURRENT_RESULTS_INVALID')
    check_reference_notice(message, result, prior, key)
    return deepcopy(current)


def accept_response(request, result, accepted):
    """先验请求与返回的作用域，再把成功消息加入后续可引用索引。"""
    message = request['message']
    mid = message['message_id']
    if mid in accepted:
        raise ValueError('DUPLICATE_MESSAGE_IN_REPLAY')
    key = request_scope(request, accepted)
    current = returned_view(message, result, accepted=accepted, prior=request['state'])
    accepted[mid] = key
    return key, current


def rescore_case_views(case):
    """Reconstruct saved API views for export, including legacy raw-state actuals."""
    case = deepcopy(case)
    views, accepted = {}, {}
    invalid = False
    for row in case['messages']:
        if row['execution'] == 'succeeded':
            try:
                key, current = accept_response(row['request'], row.get('result', {}), accepted)
                views[key] = current
            except (ValueError, KeyError, TypeError, AttributeError):
                # 旧档保持原始请求和回执。缺少显式引用的跨日旧账不得混入新回放。
                invalid = True
        row['actual'] = deepcopy([r for current in views.values() for r in current])
        row['comparison'] = compare(row['expected'], row['actual'])
        if row['execution'] != 'succeeded' or invalid:
            row['comparison'].update(full_match=False, reason='RETURNED_VIEW_UNAVAILABLE_OR_EXECUTION_INCOMPLETE')
    expected_final = ([r['expected'] for r in case['final']['records'] if r['expected'] is not None]
                      if case['final'].get('reason') != 'NO_INDEPENDENT_GOLD' else None)
    case['final'] = compare(expected_final, [r for current in views.values() for r in current])
    if invalid or any(r['execution'] != 'succeeded' for r in case['messages']):
        case['final'].update(full_match=False, reason='RETURNED_VIEW_UNAVAILABLE_OR_EXECUTION_INCOMPLETE')
    return case


def equivalent(expected, actual):
    return all(key in actual and actual[key] == value for key, value in expected.items())


def compare(expected, actual):
    """Exact multiset matches first; account matches only aid difference diagnosis."""
    if expected is None:
        return {'full_match': None, 'reason': 'NO_INDEPENDENT_GOLD', 'records': [],
                'expected_count': None, 'actual_count': len(actual)}
    want, got = [fields(x) for x in expected], [fields(x) for x in actual]
    remaining = set(range(len(got)))
    pairs = {}
    # Maximum bipartite matching avoids greedy errors with partially annotated gold.
    owners = {}

    def assign(i, seen):
        for j in sorted(remaining):
            if j in seen or not equivalent(want[i], got[j]):
                continue
            seen.add(j)
            if j not in owners or assign(owners[j], seen):
                owners[j] = i
                return True
        return False

    for i in range(len(want)):
        assign(i, set())
    for j, i in owners.items():
        pairs[i] = j
        remaining.remove(j)
    for i, item in enumerate(want):
        if i in pairs:
            continue
        candidates = [j for j in remaining if item.get('our_account_raw') is not None
                      and got[j].get('our_account_raw') == item['our_account_raw']]
        if candidates:
            j = max(candidates, key=lambda j: (sum(k in got[j] and got[j][k] == v
                                                   for k, v in item.items()), -j))
            pairs[i] = j
            remaining.remove(j)
    rows = []
    for i, item in enumerate(want):
        j = pairs.get(i)
        observed = got[j] if j is not None else None
        differences = {key: {'expected': value, 'actual': (observed or {}).get(key),
                             'actual_present': observed is not None and key in observed}
                       for key, value in item.items()
                       if observed is None or key not in observed or observed[key] != value}
        rows.append({'expected_index': i, 'actual_index': j, 'expected': item,
                     'actual': observed, 'differences': differences,
                     'match': observed is not None and not differences,
                     'kind': 'matched_candidate' if observed is not None else 'missing_record',
                     'unannotated_fields': [key for key in FIELDS if key not in item]})
    for j in sorted(remaining):
        rows.append({'expected_index': None, 'actual_index': j, 'expected': None,
                     'actual': got[j], 'differences': {'record': 'UNEXPECTED_RECORD'},
                     'match': False, 'kind': 'unexpected_record', 'unannotated_fields': []})
    return {'full_match': all(row['match'] for row in rows), 'records': rows,
            'expected_count': len(want), 'actual_count': len(got)}


def publication(metadata_path):
    data = json.loads(metadata_path.read_text(encoding='utf-8'))
    return {key: data.get(key) for key in ('app_id', 'base_url', 'model_policy',
                                         'dsl_sha256', 'published_at')}


def attempt_summary(rows):
    attempts = [attempt for row in rows for attempt in row.get('attempts', [])]
    return {'logical_messages': len(rows),
            'actual_attempts_recorded': len(attempts),
            'failed_attempts': sum(a['status'] == 'failed' for a in attempts),
            'successful_attempts': sum(a['status'] == 'succeeded' for a in attempts),
            'retried_messages': sum(len(row.get('attempts', [])) > 1 for row in rows),
            'retry_succeeded_messages': sum(row['execution'] == 'succeeded'
                                            and len(row.get('attempts', [])) > 1 for row in rows),
            'failed_after_retry_messages': sum(row['execution'] == 'failed'
                                               and len(row.get('attempts', [])) > 1 for row in rows),
            'attempts_without_run_id': sum(not a.get('workflow_run_id') for a in attempts),
            'attempt_evidence_complete': all(row.get('attempt_evidence_complete', False) for row in rows)}


def run_case(case, config, metadata_path, output, timeout):
    client = DifyContextClient(config['base_url'], config['key_file'], timeout=timeout)
    states, views, histories, rows, accepted = {}, {}, {}, [], {}
    checkpoints = {cp['after_message_id']: cp['expected'] for cp in case['checkpoints']}
    blocked = False
    for index, source in enumerate(case['messages'], 1):
        message = core_message(source)
        before = publication(metadata_path)
        request = {'message': message, 'state': {}, 'history': []}
        row = {'case_id': case['case_id'], 'index': index, 'message_id': message['message_id'],
               'raw_text': message['raw_text'], 'request': request,
               'started_at': datetime.now(timezone.utc).isoformat(),
               'publication_before': before, 'dsl_sha256': before['dsl_sha256'],
               'workflow_run_id': None, 'workflow_id': None, 'elapsed_seconds': None,
               'attempts': [], 'attempt_evidence_complete': True,
               'gold_image_gap': bool(source.get('contains_image_placeholder')
                                      and not source.get('image_available'))}
        started = time.monotonic()
        try:
            if blocked:
                row['execution'] = 'blocked_after_failed_message'
            else:
                key = scope(message, accepted)
                if message['message_id'] in accepted:
                    raise ValueError('DUPLICATE_MESSAGE_IN_REPLAY')
                request.update(state=deepcopy(states.get(key, {})), history=deepcopy(histories.get(key, [])[-16:]))
                request_scope(request, accepted)
                row['attempt_evidence_complete'] = False
                result, proof = client.parse(**request)
                row.update(result=result, evidence=proof, execution='succeeded',
                           workflow_run_id=proof['workflow_run_id'], workflow_id=proof['workflow_id'],
                           attempts=proof.get('attempts', []), attempt_evidence_complete='attempts' in proof)
                key, current = accept_response(request, result, accepted)
                state = result['state']
                states[key] = state
                views[key] = current
                histories.setdefault(key, []).append(message)
        except Exception as exc:
            blocked = True
            detail = str(exc)
            for secret_prefix in ('Bearer ', 'sk-', 'app-'):
                if secret_prefix in detail:
                    detail = '<redacted>'
            row.update(execution='failed', error_type=type(exc).__name__,
                       error_detail=detail[:500] or None,
                       workflow_run_id=getattr(exc, 'run_id', row['workflow_run_id']))
            if hasattr(exc, 'attempts'):
                row.update(attempts=exc.attempts, attempt_evidence_complete=True)
            if hasattr(exc, 'elapsed_seconds'):
                row['client_elapsed_seconds'] = exc.elapsed_seconds
        row['elapsed_seconds'] = time.monotonic() - started if row['execution'] != 'blocked_after_failed_message' else None
        row['publication_after'] = publication(metadata_path)
        row['publication_changed_during_call'] = before != row['publication_after']
        actual = deepcopy([item for current in views.values() for item in current])
        row['actual'] = actual
        row['actual_basis'] = 'latest_returned_current_results_per_scope'
        row['expected'] = checkpoints.get(message['message_id']) if case.get('expectation_available') else None
        row['comparison'] = compare(row['expected'], actual)
        if row['execution'] != 'succeeded':
            row['comparison']['full_match'] = False
            row['comparison']['reason'] = 'EXECUTION_INCOMPLETE_STATE_IS_STALE'
        rows.append(row)
        with (output / 'messages.jsonl').open('a', encoding='utf-8') as stream:
            stream.write(encoded(row) + '\n')
        print(encoded({'case': case['case_id'], 'message': index, 'total': len(case['messages']),
                       'execution': row['execution'], 'match': row['comparison']['full_match'],
                       'seconds': row['elapsed_seconds'], 'workflow_id': row['workflow_id'],
                       'dsl_sha256': row['dsl_sha256']}), flush=True)
    actual = [item for current in views.values() for item in current]
    final = compare(case.get('expected_final') if case.get('expectation_available') else None, actual)
    if blocked:
        final.update(full_match=False, reason='EXECUTION_INCOMPLETE')
    result = {'case_id': case['case_id'], 'messages': rows, 'final': final,
              'delivery_replay_not_executed': bool(case.get('delivery_replay'))}
    write_json(output / 'case.json', result)
    return result


def export_excel(results, summary, output):
    results = [rescore_case_views(case) for case in results]
    summary = dict(summary)
    summary['checkpoints_matched'] = sum(r['comparison']['full_match'] is True for c in results for r in c['messages'])
    summary['final_cases_matched'] = sum(c['final']['full_match'] is True for c in results)
    summary['all_annotated_fields_and_status_match'] = all(
        c['final']['full_match'] is True and all(r['comparison']['full_match'] is True for r in c['messages'])
        for c in results)
    if not summary['all_annotated_fields_and_status_match']:
        summary['same_version_all_green'] = False
    summary['actual_basis'] = 'latest_returned_current_results_per_scope'
    book = Workbook('华夏上下文真实Dify验收')
    detail, checks, gaps, attempt_rows = [], [], [], []
    for case in results:
        for row in case['messages']:
            base = {key: row[key] for key in ('case_id', 'index', 'message_id', 'raw_text',
                    'execution', 'workflow_run_id', 'workflow_id', 'dsl_sha256', 'elapsed_seconds')}
            detail.append(dict(base, full_match=row['comparison']['full_match'],
                               expected=row['expected'], actual=[fields(x) for x in row['actual']],
                               differences=[r for r in row['comparison']['records'] if not r['match']],
                               publication_after=row['publication_after'],
                               publication_changed=row['publication_changed_during_call'],
                               error_type=row.get('error_type'),
                               error_code=row.get('error_code'),
                               attempts=row.get('attempts', []),
                               attempt_evidence_complete=row.get('attempt_evidence_complete', False),
                               processing_status=row.get('result', {}).get('processing_status')))
            for attempt in row.get('attempts', []):
                attempt_rows.append(dict(base, logical_run_id=row['workflow_run_id'],
                                         workflow_run_id=attempt.get('workflow_run_id'),
                                         workflow_id=attempt.get('workflow_id'),
                                         attempt=attempt['attempt'], status=attempt['status'],
                                         error_type=attempt.get('error_type'), transient=attempt.get('transient'),
                                         latency_scope='elapsed_seconds is the whole logical message including retries'))
            comparisons = [('checkpoint', row['comparison'])]
            if row is case['messages'][-1]:
                comparisons.append(('expected_final', case['final']))
            for stage, comparison in comparisons:
                for record in comparison['records']:
                    for field in FIELDS:
                        expected = record['expected'] or {}
                        actual = record['actual'] or {}
                        annotated = field in expected
                        checks.append(dict(base, stage=stage, expected_index=record['expected_index'],
                                           actual_index=record['actual_index'], field=field,
                                           expected=expected.get(field), actual=actual.get(field),
                                           annotated=annotated, actual_present=field in actual,
                                           match=(record['actual'] is not None and field in actual
                                                  and expected[field] == actual[field]) if annotated else None,
                                           record_kind=record['kind'],
                                           difference=record['differences'].get(field)))
                    if record['unannotated_fields']:
                        gaps.append(dict(base, stage=stage, kind='gold_field_coverage',
                                         detail=record['unannotated_fields']))
            if row['gold_image_gap']:
                gaps.append(dict(base, kind='original_image_missing', detail='仅回放原始图片占位文本；未上传不存在的原图'))
        if case['delivery_replay_not_executed']:
            gaps.append({'case_id': case['case_id'], 'kind': 'delivery_replay_not_executed',
                         'detail': '本轮仅按messages规范顺序执行；额外delivery_replay未验收'})
    sheets = [('运行汇总', [{'metric': k, 'value': v} for k, v in summary.items()]),
              ('逐消息实际预期差异', detail), ('逐笔逐字段核对', checks),
              ('逐次真实调用', attempt_rows), ('验收缺口', gaps)]
    for name, rows in sheets:
        keys = list(dict.fromkeys(key for row in rows for key in row)) or ['detail']
        book.sheet(name, [(key, key) for key in keys], rows, note=NOTE,
                   source='datasets/context/cases.jsonl + 本目录messages.jsonl')
    path = output / '上下文Dify验收.xlsx'
    book.save(path)
    # Read every data cell back using the existing writer's scalar contract.
    checked = 0
    with zipfile.ZipFile(path) as archive:
        for number, sheet in enumerate(book.sheets, 1):
            xml = ET.fromstring(archive.read(f'xl/worksheets/sheet{number}.xml'))
            data_rows = xml.findall(f'{{{NS}}}sheetData/{{{NS}}}row')[4:]
            if len(data_rows) != len(sheet['rows']):
                raise ValueError('XLSX_ROW_COUNT_MISMATCH')
            for source, xmlrow in zip(sheet['rows'], data_rows):
                cells = list(xmlrow)
                if len(cells) != len(sheet['columns']):
                    raise ValueError('XLSX_COLUMN_COUNT_MISMATCH')
                for (key, _), cell in zip(sheet['columns'], cells):
                    expected = scalar(source.get(key))
                    if cell.get('t') == 'inlineStr':
                        actual = ''.join(cell.itertext())
                    else:
                        value = cell.find(f'{{{NS}}}v')
                        actual = None if value is None else float(value.text)
                    if actual != expected:
                        raise ValueError('XLSX_CELL_MISMATCH')
                    checked += 1
    return {'path': path.name, 'sha256': digest(path), 'cells_verified': checked}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', type=Path, default=ROOT / 'datasets/context/cases.jsonl')
    parser.add_argument('--app-record', type=Path, default=ROOT / 'artifacts/dify-context-app.json')
    parser.add_argument('--case', action='append', dest='case_ids', help='Exact case ID; repeatable')
    parser.add_argument('--limit', type=int, help='Maximum number of cases, never truncates messages')
    parser.add_argument('--workers', type=int, default=4, help='跨不同会话(a1-b1/a1-b2)并行工作线程数，同会话内严格串行')
    parser.add_argument('--timeout', type=float, default=180)
    parser.add_argument('--output', type=Path, required=True, help='Must not already exist')
    args = parser.parse_args(argv)
    if args.limit is not None and args.limit < 1 or args.timeout <= 0 or args.workers < 1:
        parser.error('limit, workers and timeout must be positive')
    metadata_path = args.app_record
    config = json.loads(metadata_path.read_text(encoding='utf-8'))
    if urlparse(config['base_url']).scheme not in ('http', 'https'):
        parser.error('Valid HTTP/HTTPS Dify URL required')
    dataset_bytes = args.dataset.read_bytes()
    cases = [json.loads(line) for line in dataset_bytes.decode('utf-8').splitlines() if line.strip()]
    if args.case_ids:
        unknown = set(args.case_ids) - {c['case_id'] for c in cases}
        if unknown:
            parser.error('Unknown case IDs: ' + ', '.join(sorted(unknown)))
        cases = [c for c in cases if c['case_id'] in args.case_ids]
    if args.limit:
        cases = cases[:args.limit]
    if not cases:
        parser.error('No selected cases')
    for case in cases:
        if not case['messages']:
            parser.error('Empty case')
        for message in case['messages']:
            core_message(message)
        ids = [cp['after_message_id'] for cp in case['checkpoints']]
        if len(ids) != len(set(ids)):
            parser.error('Duplicate checkpoint IDs')
    args.output.mkdir(parents=True, exist_ok=True)
    tracked = [args.dataset, Path(__file__), ROOT / 'huaxia/context_client.py',
               ROOT / 'huaxia/context_engine.py', ROOT / 'dify/huaxia-context.yml', metadata_path]
    before = {str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path): digest(path)
              for path in tracked}
    manifest = {'started_at': datetime.now(timezone.utc).isoformat(), 'files_before': before,
                'dataset_snapshot_sha256': hashlib.sha256(dataset_bytes).hexdigest(),
                'case_ids': [case['case_id'] for case in cases], 'workers': args.workers,
                'message_allowlist': MESSAGE_FIELDS + REFERENCE_FIELDS + ('reply_reference',),
                'reply_allowlist': REPLY_FIELDS, 'publication': publication(metadata_path),
                'scope_policy': 'account/conversation/Shanghai day; explicit yesterday correction reuses existing prior-day state',
                'note': NOTE}
    write_json(args.output / 'manifest.json', manifest)
    # Gold snapshot is for audit only; run_case passes only core DTOs and model state.
    write_json(args.output / 'gold-snapshot.json', cases)
    for index in range(len(cases)):
        (args.output / f'case-{index + 1:03d}').mkdir()
    started = time.monotonic()
    # 按会话键 (source_account_id, conversation_id) 即 a1-b1 加互斥锁：
    # 不同会话并行调用 Dify，涉及相同会话的多个用例严格按序串行执行。
    session_locks = {}

    def _run_case_session_safe(index, case):
        sess_keys = sorted({
            f"{m['source_account_id']}-{m['conversation_id']}"
            for m in case['messages']
        })
        locks = [session_locks[k] for k in sess_keys]
        for lk in locks:
            lk.acquire()
        try:
            return run_case(case, config, metadata_path, args.output / f'case-{index + 1:03d}', args.timeout)
        finally:
            for lk in reversed(locks):
                lk.release()

    for case in cases:
        for m in case['messages']:
            sk = f"{m['source_account_id']}-{m['conversation_id']}"
            session_locks.setdefault(sk, threading.Lock())

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(_run_case_session_safe, index, case) for index, case in enumerate(cases)]
        results = [future.result() for future in futures]
    rows = [row for case in results for row in case['messages']]
    publications = {encoded(row[key]) for row in rows for key in ('publication_before', 'publication_after')}
    workflows = sorted({row['workflow_id'] for row in rows if row['workflow_id']})
    latencies = sorted(row['elapsed_seconds'] for row in rows if row['execution'] == 'succeeded')
    summary = {'cases': len(cases), 'messages': len(rows),
               'succeeded': sum(row['execution'] == 'succeeded' for row in rows),
               'failed': sum(row['execution'] == 'failed' for row in rows),
               'blocked': sum(row['execution'].startswith('blocked') for row in rows),
               'checkpoints_matched': sum(row['comparison']['full_match'] is True for row in rows),
               'checkpoints_with_gold': sum(row['expected'] is not None for row in rows),
               'final_cases_matched': sum(case['final']['full_match'] is True for case in results),
               'workflow_ids': workflows, 'publication_versions_observed': len(publications),
               'single_version_observed': len(publications) == 1 and len(workflows) == 1,
               'wall_seconds': time.monotonic() - started,
               'latency_mean_seconds': sum(latencies) / len(latencies) if latencies else None,
               'latency_max_seconds': max(latencies) if latencies else None,
               'all_annotated_fields_and_status_match': all(row['comparison']['full_match'] is True for row in rows)
                   and all(case['final']['full_match'] is True for case in results),
               'gold_coverage_gaps': sorted({field for case in results for record in case['final']['records']
                                            for field in record['unannotated_fields']}),
               'note': NOTE}
    summary.update(attempt_summary(rows))
    after = {str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path): digest(path)
             for path in tracked}
    manifest.update(files_after=after, changed_files=[key for key in before if before[key] != after[key]],
                    finished_at=datetime.now(timezone.utc).isoformat())
    write_json(args.output / 'manifest.json', manifest)
    summary['changed_files_during_run'] = manifest['changed_files']
    summary['same_version_all_green'] = (summary['all_annotated_fields_and_status_match']
                                         and summary['single_version_observed'] and not manifest['changed_files'])
    write_json(args.output / 'summary.json', summary)
    write_json(args.output / 'excel-verification.json', export_excel(results, summary, args.output))
    print(encoded(summary), flush=True)
    return 0 if summary['same_version_all_green'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
