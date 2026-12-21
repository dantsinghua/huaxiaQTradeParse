#!/usr/bin/env python3
"""One fixed-arrival-rate run of independent, captured Dify state snapshots."""
import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import sys
import threading
import time
from urllib.parse import urlparse
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.context_client import DifyContextClient
from scripts.test_context_dify import (FIELDS, accept_response, core_message, compare, fields,
                                       attempt_summary, publication, digest, reference_id, request_scope, write_json,
                                       returned_view, rescore_case_views)
from scripts.export_excel_results import Workbook, NS, scalar

NOTICE = ('Dify携带独立前态快照的API并发；不是企点采集串行队列吞吐，'
          '也不是跨消息乱序执行。仅发送冻结实测留存的message/state/history，不由gold生成输入。'
          '评分使用真实返回current_results；其他scope仅沿用此前该scope真实返回视图，不参与本次API调用。'
          '端到端时延从计划到达至完整响应，含客户端排队及客户端既有有限重试；'
          '逐次尝试表中的时延是整条逻辑消息时延。固定gold未标注字段不计为通过。')


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def publication_identity(record):
    return record.get('app_id'), record.get('dsl_sha256')


def captured_other_views(case, *, references=None):
    """Scope identity, not inquiry IDs, defines the unsubmitted saved views."""
    views, before, accepted = {}, {}, {}
    for row in case['messages']:
        message = row['request']['message']
        if row['execution'] != 'succeeded' or row['message_id'] != message['message_id']:
            raise ValueError('SOURCE_REQUEST_UNAVAILABLE')
        key, current = accept_response(row['request'], row.get('result', {}), accepted)
        ref = reference_id(message)
        if references is not None:
            references[row['message_id']] = {ref: accepted[ref]} if ref else {}
        before[row['message_id']] = deepcopy([r for other, records in views.items()
                                              if other != key for r in records])
        views[key] = current
    return before


def load_snapshots(source):
    manifest, summary = read_json(source / 'manifest.json'), read_json(source / 'summary.json')
    if not summary['same_version_all_green']:
        raise ValueError('SOURCE_MUST_BE_VERIFIED_GREEN')
    snapshots, hashes = [], {}
    for path in sorted(source.glob('case-*/case.json')):
        hashes[str(path)] = digest(path)
        case = read_json(path)
        corrected = rescore_case_views(case)
        if corrected['final']['full_match'] is not True or any(
                row['comparison']['full_match'] is not True for row in corrected['messages']):
            raise ValueError('SOURCE_RETURNED_VIEW_NOT_GREEN: ' + case['case_id'])
        references = {}
        other_views = captured_other_views(case, references=references)
        for row in case['messages']:
            request = deepcopy(row['request'])
            if set(request) != {'message', 'state', 'history'}:
                raise ValueError('REQUEST_KEYS_NOT_ALLOWED')
            if request['message'] != core_message(request['message']):
                raise ValueError('MESSAGE_KEYS_NOT_ALLOWED')
            if any(message != core_message(message) for message in request['history']):
                raise ValueError('HISTORY_KEYS_NOT_ALLOWED')
            if row['execution'] != 'succeeded' or row['expected'] is None:
                raise ValueError('SOURCE_REQUEST_OR_EXPECTATION_UNAVAILABLE')
            other_scopes = other_views[row['message_id']]
            # Other scopes come only from the preceding REAL result, never from gold.
            snapshots.append({'case_id': case['case_id'], 'index': row['index'],
                              'message_id': row['message_id'], 'request': request,
                              'reference_scopes': references[row['message_id']],
                              'other_scope_actual': other_scopes, 'expected': deepcopy(row['expected']),
                              'source_run_id': row['workflow_run_id'], 'source_file': str(path),
                              'source_workflow_id': row['workflow_id']})
    if len(snapshots) != summary['messages'] or len({(s['case_id'], s['message_id']) for s in snapshots}) != len(snapshots):
        raise ValueError('SOURCE_COVERAGE_MISMATCH')
    for name in ('manifest.json', 'summary.json', 'gold-snapshot.json'):
        hashes[str(source / name)] = digest(source / name)
    return snapshots, manifest, hashes


def percentile(values, fraction):
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * fraction) - 1)] if values else None


def call_snapshot(snapshot, client, scheduled, origin, wall_origin, metadata, active, lock):
    started = time.monotonic()
    with lock:
        active['current'] += 1
        active['peak'] = max(active['peak'], active['current'])
    row = {key: snapshot[key] for key in ('case_id', 'index', 'message_id', 'expected',
                                         'source_run_id', 'source_file', 'source_workflow_id')}
    row.update(request=deepcopy(snapshot['request']), other_scope_actual=deepcopy(snapshot['other_scope_actual']),
               scheduled_offset_seconds=scheduled-origin, started_offset_seconds=started-origin,
               scheduled_at=datetime.fromtimestamp(wall_origin+scheduled-origin, timezone.utc).isoformat(),
               started_at=datetime.fromtimestamp(wall_origin+started-origin, timezone.utc).isoformat(),
               queue_seconds=started-scheduled, workflow_run_id=None, workflow_id=None,
               attempts=[], attempt_evidence_complete=False, execution='failed')
    try:
        row['publication_before'] = publication(metadata)
        accepted = snapshot.get('reference_scopes') or {}
        request_scope(snapshot['request'], accepted)
        result, evidence = client.parse(**deepcopy(snapshot['request']))
        row.update(result=result, evidence=evidence, attempts=evidence.get('attempts', []),
                   attempt_evidence_complete='attempts' in evidence,
                   workflow_run_id=evidence['workflow_run_id'], workflow_id=evidence['workflow_id'])
        if evidence['workflow_id'] != snapshot['source_workflow_id']:
            row['error_code'] = 'WORKFLOW_ID_MISMATCH'
            raise ValueError(row['error_code'])
        current = returned_view(snapshot['request']['message'], result, accepted=accepted,
                                prior=snapshot['request']['state'])
        row.update(execution='succeeded', actual=deepcopy(snapshot['other_scope_actual'])+current,
                   actual_basis='latest_returned_current_results_per_scope')
    except Exception as exc:
        row.update(error_type=type(exc).__name__, workflow_run_id=getattr(exc, 'run_id', row['workflow_run_id']))
        if hasattr(exc, 'attempts'):
            row.update(attempts=exc.attempts, attempt_evidence_complete=True)
    finally:
        ended = time.monotonic()
        row.update(elapsed_seconds=ended-scheduled, request_seconds=ended-started,
                   finished_offset_seconds=ended-origin,
                   finished_at=datetime.fromtimestamp(wall_origin+ended-origin, timezone.utc).isoformat())
        with lock:
            active['current'] -= 1
    row['publication_after'] = publication(metadata)
    row['comparison'] = compare(snapshot['expected'], row.get('actual', []))
    if row['execution'] != 'succeeded':
        row['comparison'].update(full_match=False, reason='EXECUTION_FAILED')
    return row


def export_book(rows, summary, output):
    rows, sources = deepcopy(rows), {}
    for row in rows:
        path = row['source_file']
        if path not in sources:
            references = {}
            sources[path] = captured_other_views(read_json(Path(path)), references=references), references
        views, references = sources[path]
        row['other_scope_actual'] = views[row['message_id']]
        row['actual'] = deepcopy(row['other_scope_actual'])
        if row['execution'] == 'succeeded':
            accepted = references[row['message_id']]
            request_scope(row['request'], accepted)
            row['actual'] += returned_view(row['request']['message'], row.get('result', {}),
                                           accepted=accepted, prior=row['request']['state'])
        row['comparison'] = compare(row['expected'], row['actual'])
        if row['execution'] != 'succeeded':
            row['comparison'].update(full_match=False, reason='EXECUTION_FAILED')
    summary = dict(summary)
    summary['checkpoints_matched'] = sum(r['comparison']['full_match'] is True for r in rows)
    summary['correct_under5s'] = sum(r['comparison']['full_match'] is True and r['elapsed_seconds'] < 5 for r in rows)
    summary['all_annotated_fields_and_status_match'] = summary['checkpoints_matched'] == len(rows)
    summary['all_correct_under5s'] = summary['correct_under5s'] == len(rows)
    if not summary['all_correct_under5s']:
        summary['acceptance_passed'] = False
    summary['actual_basis'] = 'latest_returned_current_results_per_scope'
    book = Workbook('华夏上下文Dify独立快照10rps验收')
    messages, details, attempts = [], [], []
    for row in rows:
        base = {key: row.get(key) for key in ('case_id', 'index', 'message_id', 'execution',
                'workflow_run_id', 'workflow_id', 'source_run_id', 'elapsed_seconds', 'queue_seconds', 'request_seconds')}
        messages.append(dict(base, raw_text=row['request']['message']['raw_text'],
                             expected=row['expected'], actual=[fields(x) for x in row.get('actual', [])],
                             matched=row['comparison']['full_match'],
                             differences=[x for x in row['comparison']['records'] if not x['match']],
                             error_type=row.get('error_type'), attempts=row['attempts'],
                             attempt_evidence_complete=row['attempt_evidence_complete'],
                             scheduled_at=row['scheduled_at'], started_at=row['started_at'], finished_at=row['finished_at'],
                             publication_before=row.get('publication_before'), publication_after=row['publication_after']))
        for record in row['comparison']['records']:
            for key in FIELDS:
                expected, actual = record['expected'] or {}, record['actual'] or {}
                details.append(dict(base, expected_index=record['expected_index'], actual_index=record['actual_index'],
                                    kind=record['kind'], field=key, expected=expected.get(key), actual=actual.get(key),
                                    annotated=key in expected, actual_present=key in actual,
                                    matched=(key in actual and expected[key] == actual[key]) if key in expected else None))
        for attempt in row['attempts']:
            attempts.append(dict(base, logical_run_id=row['workflow_run_id'],
                                 workflow_run_id=attempt.get('workflow_run_id'), workflow_id=attempt.get('workflow_id'),
                                 attempt=attempt['attempt'], status=attempt['status'],
                                 error_type=attempt.get('error_type'), transient=attempt.get('transient'),
                                 http_status=attempt.get('http_status'), server_outcome=attempt.get('server_outcome')))
    sheets = [('运行汇总', [{'metric': k, 'value': v} for k, v in summary.items()]),
              ('逐请求结果与时延', messages), ('逐笔字段对比', details), ('逐次真实调用', attempts)]
    for name, data in sheets:
        keys = list(dict.fromkeys(key for row in data for key in row)) or ['detail']
        book.sheet(name, [(key, key) for key in keys], data, note=NOTICE, source='snapshots.json + results.jsonl')
    path = output / '上下文Dify并发10rps.xlsx'
    book.save(path)
    checked = 0
    with zipfile.ZipFile(path) as archive:
        for index, sheet in enumerate(book.sheets, 1):
            tree = ET.fromstring(archive.read(f'xl/worksheets/sheet{index}.xml'))
            saved = tree.findall(f'{{{NS}}}sheetData/{{{NS}}}row')[4:]
            assert len(saved) == len(sheet['rows']), 'XLSX_ROW_COUNT_MISMATCH'
            for expected_row, saved_row in zip(sheet['rows'], saved):
                assert len(saved_row) == len(sheet['columns']), 'XLSX_COLUMN_COUNT_MISMATCH'
                for (key, _), cell in zip(sheet['columns'], saved_row):
                    value = cell.find(f'{{{NS}}}v')
                    actual = ''.join(cell.itertext()) if cell.get('t') == 'inlineStr' else None if value is None else float(value.text)
                    assert actual == scalar(expected_row.get(key)), 'XLSX_VALUE_MISMATCH'
                    checked += 1
    return {'path': path.name, 'sha256': digest(path), 'cells_verified': checked}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, default=ROOT / 'outputs/上下文Dify验收-20261114/冻结终验-7cb7a5b7')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rps', type=float, default=10)
    parser.add_argument('--max-inflight', type=int, default=40)
    parser.add_argument('--timeout', type=float, default=180)
    parser.add_argument('--base-url', help='Local execution replica; does not modify the app record')
    args = parser.parse_args(argv)
    if args.rps <= 0 or not 1 <= args.max_inflight <= 40 or args.timeout <= 0:
        parser.error('positive rps/timeout and max-inflight 1..40 required')
    snapshots, source_manifest, tracked = load_snapshots(args.source)
    metadata = ROOT / 'artifacts/dify-context-app.json'
    config = read_json(metadata)
    execution_base_url = (args.base_url or config['base_url']).rstrip('/')
    parsed_url = urlparse(execution_base_url)
    if parsed_url.scheme not in ('http', 'https') or not parsed_url.hostname:
        parser.error('Valid HTTP/HTTPS Dify app URL required')
    if publication_identity(publication(metadata)) != publication_identity(source_manifest['publication']):
        parser.error('Published app differs from frozen source')
    source_workflow_ids = read_json(args.source / 'summary.json')['workflow_ids']
    if sorted({snapshot['source_workflow_id'] for snapshot in snapshots}) != source_workflow_ids:
        parser.error('Frozen workflow identities are inconsistent')
    if digest(ROOT / 'dify/huaxia-context.yml') != config['dsl_sha256']:
        parser.error('Local DSL differs from published metadata')
    if digest(ROOT / 'datasets/context/cases.jsonl') != source_manifest['dataset_snapshot_sha256']:
        parser.error('Gold hash changed; inputs still come only from real requests')
    for path in (Path(__file__), ROOT / 'scripts/test_context_dify.py', ROOT / 'huaxia/context_client.py',
                 ROOT / 'huaxia/context_engine.py', ROOT / 'dify/huaxia-context.yml',
                 ROOT / 'datasets/context/cases.jsonl', metadata):
        tracked[str(path)] = digest(path)
    args.output.mkdir(parents=True, exist_ok=True)
    manifest = {'scope': NOTICE, 'source': str(args.source), 'source_gold_sha256': source_manifest['dataset_snapshot_sha256'],
                'publication': publication(metadata), 'files_before': tracked,
                'execution_base_url': execution_base_url, 'source_base_url': source_manifest['publication']['base_url'],
                'source_workflow_ids': source_workflow_ids, 'client_sha256': digest(ROOT / 'huaxia/context_client.py'),
                'requested_rps': args.rps, 'max_inflight': args.max_inflight,
                'logical_messages': len(snapshots), 'started_at': datetime.now(timezone.utc).isoformat()}
    write_json(args.output / 'manifest.json', manifest)
    write_json(args.output / 'snapshots.json', snapshots)
    client = DifyContextClient(execution_base_url, config['key_file'], timeout=args.timeout)
    active, lock, rows = {'current': 0, 'peak': 0}, threading.Lock(), []
    origin, wall_origin = time.monotonic(), time.time()
    with (args.output / 'results.jsonl').open('w', encoding='utf-8') as stream:
        def save(future):
            row = future.result()
            rows.append(row)
            stream.write(json.dumps(row, ensure_ascii=False) + '\n')
            stream.flush()
            if len(rows) % 25 == 0 or len(rows) == len(snapshots):
                print(json.dumps({'completed': len(rows), 'total': len(snapshots), 'peak_inflight': active['peak']}, ensure_ascii=False), flush=True)
        with ThreadPoolExecutor(max_workers=args.max_inflight) as pool:
            pending = set()
            for index, snapshot in enumerate(snapshots):
                # 提交背压：在途数量触顶时先等待至少一个请求完成再继续提交，避免大队列 OOM
                while len(pending) >= args.max_inflight:
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for future in done:
                        save(future)
                scheduled = origin + index / args.rps
                delay = scheduled - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                pending.add(pool.submit(call_snapshot, snapshot, client, scheduled, origin,
                                        wall_origin, metadata, active, lock))
                ready = {f for f in pending if f.done()}
                for future in ready:
                    save(future)
                pending.difference_update(ready)
            for future in as_completed(pending):
                save(future)
    rows.sort(key=lambda r: r['scheduled_offset_seconds'])
    elapsed = [r['elapsed_seconds'] for r in rows]
    starts = [r['started_offset_seconds'] for r in rows]
    duration = max(r['finished_offset_seconds'] for r in rows)
    summary = dict(attempt_summary(rows), execution_mode='real_dify_independent_captured_state_snapshots',
                   requested_rps=args.rps, max_inflight=args.max_inflight, observed_peak_inflight=active['peak'],
                   execution_base_url=execution_base_url, source_base_url=manifest['source_base_url'],
                   client_sha256=manifest['client_sha256'],
                   scheduled_span_seconds=(len(rows)-1)/args.rps,
                   actual_start_window_rps=(len(rows)-1)/(max(starts)-min(starts)) if len(rows)>1 else None,
                   completed_rps=len(rows)/duration, wall_seconds=duration,
                   successful_messages=sum(r['execution']=='succeeded' for r in rows),
                   failed_messages=sum(r['execution']!='succeeded' for r in rows),
                   checkpoints_matched=sum(r['comparison']['full_match'] is True for r in rows),
                   successful_under5s=sum(r['execution']=='succeeded' and r['elapsed_seconds']<5 for r in rows),
                   correct_under5s=sum(r['comparison']['full_match'] is True and r['elapsed_seconds']<5 for r in rows),
                   latency_p50_seconds=percentile(elapsed, .5), latency_p95_seconds=percentile(elapsed, .95),
                   latency_p99_seconds=percentile(elapsed, .99), latency_max_seconds=max(elapsed),
                   latency_mean_seconds=sum(elapsed)/len(elapsed),
                   queue_p95_seconds=percentile([r['queue_seconds'] for r in rows], .95),
                   queue_max_seconds=max(r['queue_seconds'] for r in rows),
                   workflow_ids=sorted({r['workflow_id'] for r in rows if r['workflow_id']}), note=NOTICE)
    after = {name: digest(Path(name)) for name in tracked}
    manifest.update(files_after=after, changed_files=[name for name in tracked if tracked[name]!=after[name]],
                    finished_at=datetime.now(timezone.utc).isoformat())
    publications = {publication_identity(r.get(key) or {}) for r in rows for key in ('publication_before', 'publication_after')}
    summary.update(changed_files_during_run=manifest['changed_files'],
                   single_version_observed=len(publications)==1 and summary['workflow_ids']==source_workflow_ids,
                   all_annotated_fields_and_status_match=summary['checkpoints_matched']==len(rows),
                   all_correct_under5s=summary['correct_under5s']==len(rows),
                   gold_sha256=source_manifest['dataset_snapshot_sha256'])
    summary['acceptance_passed'] = (summary['all_correct_under5s'] and summary['attempt_evidence_complete']
                                    and summary['single_version_observed'] and not manifest['changed_files'])
    write_json(args.output / 'manifest.json', manifest)
    write_json(args.output / 'summary.json', summary)
    write_json(args.output / 'excel-verification.json', export_book(rows, summary, args.output))
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return 0 if summary['acceptance_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
