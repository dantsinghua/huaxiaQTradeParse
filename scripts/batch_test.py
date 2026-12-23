#!/usr/bin/env python3
"""Dify Workflow batch evaluation and fixed-arrival-rate load test."""
import argparse
import concurrent.futures
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
import re
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.evaluation import score, summarize
from huaxia.guard import result
from huaxia.workflow_wire import loads_workflow_object

_OPENER_TLS = threading.local()
_TRANSIENT_CODES = frozenset({408, 429, 500, 502, 503, 504})
_MAX_ATTEMPTS = 3


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, 'REDIRECT_BLOCKED', headers, fp)


def _get_opener():
    op = getattr(_OPENER_TLS, 'opener', None)
    if op is None:
        ca_file = (os.environ.get('HTTP_CA_FILE') or '').strip() or None
        ctx = ssl.create_default_context(cafile=ca_file)
        op = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _NoRedirectHandler(),
            urllib.request.HTTPSHandler(context=ctx),
        )
        _OPENER_TLS.opener = op
    return op


def _is_deterministic_tls_failure(exc):
    """证书校验失败是确定性错误（CA/主机名不对），重试只会白白浪费退避时间。"""
    if isinstance(exc, ssl.SSLCertVerificationError):
        return True
    return isinstance(exc, urllib.error.URLError) and isinstance(
        getattr(exc, 'reason', None), ssl.SSLCertVerificationError
    )


def call_workflow(case, url, key, timeout, scheduled, *, opener=None, max_attempts=_MAX_ATTEMPTS,
                  sleep=time.sleep):
    """调用 Dify Workflow（blocking）。

    `opener` 是测试缝：任何带 `open(request, timeout=...)` 的对象；缺省用本线程的
    `_get_opener()`（禁代理、禁重定向、认 HTTP_CA_FILE）。`max_attempts`/`sleep` 控制瞬时错误重试。
    """
    started = time.perf_counter()
    wall_started = time.time()
    error, actual, workflow_elapsed = None, None, None
    workflow_run_id, workflow_id, workflow_status, workflow_error = None, None, None, None
    dify_created_at, dify_finished_at = None, None
    try:
        inputs = dict(case['input'])
        if inputs.get('content_type') in ('image', 'mixed') and not inputs.get('images'):
            raise ValueError('IMAGE_UPLOAD_REQUIRED')
        payload = {'inputs': inputs, 'response_mode': 'blocking', 'user': 'huaxia-evaluation'}
        raw_body = json.dumps(payload, ensure_ascii=False).encode()
        if opener is None:
            opener = _get_opener()
        max_attempts = max(1, int(max_attempts))
        body = None
        for attempt in range(max_attempts):
            request = urllib.request.Request(
                url.rstrip('/') + '/workflows/run',
                data=raw_body,
                headers={'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'},
                method='POST',
            )
            try:
                with opener.open(request, timeout=timeout) as response:
                    body = json.load(response)
                break
            except urllib.error.HTTPError as he:
                try:
                    he.close()
                except Exception:
                    pass
                if he.code in _TRANSIENT_CODES and attempt < max_attempts - 1:
                    sleep(0.5 * (2 ** attempt))
                    continue
                raise
            except (urllib.error.URLError, TimeoutError, http.client.HTTPException, ConnectionError, ssl.SSLError) as exc:
                if not _is_deterministic_tls_failure(exc) and attempt < max_attempts - 1:
                    sleep(0.5 * (2 ** attempt))
                    continue
                raise
        if not isinstance(body, dict):
            body = {}
        data = body.get('data')
        if not isinstance(data, dict):
            data = {}
        workflow_run_id = body.get('workflow_run_id') or data.get('id')
        if not workflow_run_id:
            raise ValueError('WORKFLOW_RUN_ID_MISSING')
        workflow_id=data.get('workflow_id')
        workflow_status=data.get('status')
        dify_created_at=data.get('created_at')
        dify_finished_at=data.get('finished_at')
        workflow_elapsed=data.get('elapsed_time')
        workflow_error=re.sub(r'\b(?:sk-|app-)[A-Za-z0-9_-]+','<redacted>',str(data.get('error') or ''))[:2000] or None
        if data.get('status') != 'succeeded':
            raise ValueError('WORKFLOW_NOT_SUCCEEDED')
        outputs = data.get('outputs')
        raw = outputs.get('result_json') if isinstance(outputs, dict) else None
        if not isinstance(raw, str):
            raise ValueError('RESULT_JSON_MISSING')
        actual = loads_workflow_object(raw, 'result')
        if not isinstance(actual, dict) or actual.get('message_id') != str(inputs['message_id']):
            raise ValueError('MESSAGE_ID_MISMATCH')
        workflow_elapsed = data.get('elapsed_time')
    except Exception as exc:
        error = ('HTTP_'+str(exc.code)) if isinstance(exc, urllib.error.HTTPError) else type(exc).__name__
        workflow_error = workflow_error or re.sub(r'\b(?:sk-|app-)[A-Za-z0-9_-]+|Bearer\s+\S+', '<redacted>', str(exc))[:500] or None
        actual = result(case['input']['message_id'], 'parse_error', issues=[error])
    ended = time.perf_counter()
    return {'case_id': case['case_id'], 'sample_type': case.get('sample_type', 'unknown'),
            'content_type': case['input'].get('content_type', 'text'), 'split': case.get('split', 'unknown'),
            'elapsed_seconds': ended-scheduled, 'request_seconds': ended-started,
            'queue_seconds': started-scheduled, 'dify_elapsed_seconds': workflow_elapsed,
            'workflow_run_id': workflow_run_id, 'workflow_id': workflow_id,
            'workflow_status': workflow_status, 'workflow_error': workflow_error,
            'request_started_at_utc': datetime.fromtimestamp(wall_started, timezone.utc).isoformat(),
            'scheduled_at_utc': datetime.fromtimestamp(wall_started-(started-scheduled), timezone.utc).isoformat(),
            'response_received_at_utc': datetime.now(timezone.utc).isoformat(),
            'dify_created_at': dify_created_at, 'dify_finished_at': dify_finished_at,
            'error': error, 'actual': actual, 'score': score(case['expected'], actual, transport_error=bool(error))}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--dataset', default=str(ROOT/'datasets/gold.jsonl'))
    p.add_argument('--output', required=True)
    p.add_argument('--base-url', default=os.environ.get('HUAXIA_DIFY_BASE_URL'))
    p.add_argument('--key-file', default=os.environ.get('HUAXIA_DIFY_KEY_FILE'))
    p.add_argument('--rps', type=float, default=1)
    p.add_argument('--max-inflight', type=int, default=64)
    p.add_argument('--timeout', type=float, default=120)
    p.add_argument('--limit', type=int)
    p.add_argument('--split', choices=['dev','test','all'], default='all')
    p.add_argument('--predictions', help='Score previously captured actual outputs; does not execute a model.')
    args = p.parse_args()
    if args.rps <= 0 or args.max_inflight < 1:
        p.error('rps and max-inflight must be positive')
    dataset_path = Path(args.dataset)
    cases = [json.loads(line) for line in dataset_path.read_text().splitlines() if line.strip()]
    if args.split != 'all': cases = [c for c in cases if c.get('split') == args.split]
    if args.limit is not None: cases = cases[:args.limit]
    if not cases: p.error('No cases selected')
    if len({c['case_id'] for c in cases}) != len(cases): p.error('Duplicate case_id')
    output = Path(args.output); output.mkdir(parents=True, exist_ok=True)
    if (output/'results.jsonl').exists() or (output/'summary.json').exists():
        p.error('Use a new output directory to preserve previous evidence')
    rows, started = [], time.perf_counter()
    with (output/'results.jsonl').open('w', encoding='utf-8') as stream:
        if args.predictions:
            predictions = [json.loads(line) for line in Path(args.predictions).read_text().splitlines() if line.strip()]
            if len({r['case_id'] for r in predictions}) != len(predictions): p.error('Duplicate prediction ID')
            by_id = {r['case_id']: r for r in predictions}
            for case in cases:
                pred = by_id.get(case['case_id'], {})
                actual = pred.get('actual', result(case['input']['message_id'], 'parse_error'))
                error = pred.get('error') or (None if pred else 'MISSING_PREDICTION')
                row = {'case_id': case['case_id'], 'sample_type': case.get('sample_type', 'unknown'),
                       'content_type': case['input'].get('content_type', 'text'), 'split': case.get('split', 'unknown'),
                       'actual': actual, 'elapsed_seconds': pred.get('elapsed_seconds'),
                       'error': error, 'score': score(case['expected'], actual, transport_error=bool(error))}
                rows.append(row); stream.write(json.dumps(row, ensure_ascii=False)+'\n')
        else:
            if not args.base_url or not args.key_file: p.error('Dedicated HUAXIA Dify base URL and key file required')
            key = Path(args.key_file).read_text().strip()
            if not key: p.error('Empty key file')
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.max_inflight) as pool:
                futures = set()
                def save(future):
                    row = future.result(); rows.append(row)
                    stream.write(json.dumps(row, ensure_ascii=False)+'\n'); stream.flush()
                    if len(rows) % 25 == 0: print(json.dumps({'completed':len(rows),'total':len(cases)}), flush=True)
                for i, case in enumerate(cases):
                    # 提交背压：在途达到 max_inflight 时先等待至少一个完成，防止慢服务导致内存无限堆积
                    while len(futures) >= args.max_inflight:
                        done, futures = concurrent.futures.wait(futures, return_when=concurrent.futures.FIRST_COMPLETED)
                        for future in done:
                            save(future)
                    scheduled = started+i/args.rps
                    delay = scheduled-time.perf_counter()
                    if delay > 0: time.sleep(delay)
                    futures.add(pool.submit(call_workflow, case, args.base_url, key, args.timeout, scheduled))
                    ready = {f for f in futures if f.done()}
                    for future in ready: save(future)
                    futures.difference_update(ready)
                for future in concurrent.futures.as_completed(futures):
                    save(future)
    summary = summarize(rows)
    duration = time.perf_counter()-started
    summary.update({'execution_mode': 'score_saved_outputs' if args.predictions else 'real_dify_workflow',
                    'dataset_sha256': hashlib.sha256(dataset_path.read_bytes()).hexdigest(),
                    'requested_rps': None if args.predictions else args.rps,
                    'wall_seconds': duration, 'completed_rps': None if args.predictions else len(rows)/duration,
                    'max_inflight': args.max_inflight,
                    'latency_scope': 'scheduled submission to complete blocking response including client queue; image upload is separate',
                    'notes': ['All failed and missing requests remain in accuracy denominators.', 'Model/Workflow accuracy is not established by local guard tests.']})
    (output/'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
