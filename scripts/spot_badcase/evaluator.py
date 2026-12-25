"""现券 Bad Case 主评测流程、格式化行情/批量语料检查与零恶化门禁比对。"""
from __future__ import annotations

from collections import OrderedDict, defaultdict
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Callable

from huaxia.workflow_wire import restore_workflow_object
from scripts.spot_badcase import _facade_attr
from scripts.spot_badcase.constants import (
    BASE_TIME,
    COMPARE_SCHEMA,
    DOMAINS,
    FIELDS,
    LEDGER_PATH,
    MESSAGES_PATH,
    REPORT_SCHEMA,
    ROOT,
    SCORING_VERSION,
    SUBTYPE_TO_DOMAIN,
    _norm,
    _now_iso,
    _num_eq,
    build_message,
    code_fingerprint,
    load_benchmark,
    split_segments,
)
from scripts.spot_badcase.drivers import Driver, get_driver, project_result
from scripts.spot_badcase.overrides import CONFIRMED_OVERRIDES
from scripts.spot_badcase.scoring import apply_override, make_keep_resolver, score_case, score_expectation

_YIELD_KEYS = ('yield_pct', 'bid_yield_pct', 'ofr_yield_pct')


def load_formatted_samples(ledger_path: Path | str | None = None) -> list[dict]:
    """从 04 号台账 §1.1/§1.2 读取 S01–S20 原文、模板与期望券数。"""
    default_ledger = _facade_attr('LEDGER_PATH', LEDGER_PATH)
    p = Path(ledger_path) if ledger_path else default_ledger
    text = p.read_text(encoding='utf-8')
    counts = {}
    for m in re.finditer(r'^\| `(S\d{2})` \| (.+?) \| (\d+) \|', text, re.M):
        counts[m.group(1)] = (m.group(2).strip(), int(m.group(3)))
    out = []
    for m in re.finditer(r'#### `(S\d{2})` — (.+?)\n```text\n(.*?)\n```', text, re.S):
        sid = m.group(1)
        tmpl, cnt = counts.get(sid, (m.group(2).strip(), None))
        out.append({'id': sid, 'template': tmpl, 'expected_quotes': cnt, 'text': m.group(3)})
    return out


def _ws(s: str) -> str:
    return re.sub(r'\s+', ' ', s or '').strip()


def load_batch_corpus(benchmark: dict, messages_path: Path | str | None = None) -> list[dict]:
    """29 条批量语料：期望条数取基准集 batch_quote_corpus_29，全文从 datasets/spot_bond/messages.jsonl（批量语料表）回取。"""
    default_msgs = _facade_attr('MESSAGES_PATH', MESSAGES_PATH)
    p = Path(messages_path) if messages_path else default_msgs
    texts = []
    if p.is_file():
        for ln in p.read_text(encoding='utf-8').splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            if rec.get('source_sheet') == '批量语料':
                texts.append(str(rec.get('raw_text') or ''))
    out = []
    for b in benchmark.get('batch_quote_corpus_29') or []:
        prev = _ws(b.get('preview') or '')[:60]
        full = next((t for t in texts if _ws(t).startswith(prev)), None)
        out.append({
            'id': b['row_id'], 'expected_quotes': b.get('parsed_quote_count'), 'expected_sides': b.get('quote_sides'),
            'line_count': b.get('line_count'), 'text': full, 'text_found': full is not None,
        })
    return out


def _run_single(driver: Driver, text: str, direction: str, conv: str, mid: str) -> tuple[dict, dict]:
    msg = {
        'message_id': mid, 'conversation_id': conv, 'source_account_id': 'huaxia-spot-badcase-eval',
        'sender_id': 'our-trader' if direction == 'sent' else 'counterparty', 'message_direction': direction,
        'message_time': BASE_TIME.isoformat(), 'raw_text': text,
    }
    res, st = driver.process(msg, None, [])
    res = restore_workflow_object(res, 'result')
    return res, restore_workflow_object(st or res.get('state') or {}, 'state')


def evaluate_formatted(driver: Driver, samples: list[dict]) -> dict:
    from huaxia.spot_bond_parser import parse_market_quotes

    identity_keys = ("bond_code", "bond_name", "market")

    def identity(record):
        return tuple(record.get(k) or "" for k in identity_keys)

    rows = []
    for s in samples:
        for role in ('sent', 'received'):
            expected_quotes = 0 if role == "sent" else s["expected_quotes"]
            row = {"id": s["id"], "role": role, "template": s["template"], "expected_quotes": expected_quotes}
            try:
                res, st = _run_single(driver, s['text'], role, f"fmt-{s['id']}-{role}", f"{s['id']}-{role}")
            except Exception as exc:  # noqa: BLE001
                row.update({'error': f'{type(exc).__name__}: {exc}'})
                rows.append(row)
                continue
            inqs = [i for i in (st.get('inquiries') or []) if i.get('status') not in ('cancelled',)]
            quotes = res.get('quote_results') or []
            row['quotes'] = len(quotes)
            row['inquiries'] = len(inqs)
            row['intents'] = list(res.get('message_intents') or [])
            violations = []
            if role == 'sent' and inqs:
                violations.append('SENT_FALSE_INQUIRY')
            if role == 'received' and inqs and s['id'] != 'S14':
                violations.append('RECEIVED_FALSE_INQUIRY')
            if role == "sent":
                # 原表中的条数约束逐券身份，不能再作为本方建行情的依据。
                parsed, _ = parse_market_quotes(s["text"])
                expected = [identity(q) for q in parsed]
                ma = res.get("message_analysis") or {}
                mentions = ma.get("bond_mentions") or []
                row["expected_bonds"] = s["expected_quotes"]
                row["bond_count"] = len(mentions)
                if (not expected or len(expected) != row["expected_bonds"]
                        or any(not (code or name) for code, name, _ in expected)
                        or any(set(m) != set(identity_keys) for m in mentions)
                        or [identity(m) for m in mentions] != expected):
                    violations.append("SENT_BOND_IDENTITY_MISMATCH")
                if (row["intents"] != ["BOND_INFO"] or ma.get("intents") != ["BOND_INFO"]
                        or ma.get("target_quote_ids") or ma.get("target_inquiry_ids")
                        or st.get("quotes") or st.get("inquiries") or res.get("current_results")
                        or res.get("deal_results")):
                    violations.append("SENT_NOT_BOND_ONLY")
            if expected_quotes is not None and len(quotes) != expected_quotes:
                violations.append('QUOTE_COUNT_MISMATCH')
            if s['id'] == 'S15':
                vals = [((q.get('fields') or {}).get(k)) for q in quotes for k in _YIELD_KEYS]
                vals += [((i.get('fields') or {}).get('yield_pct')) for i in inqs]
                if any(v is not None for v in vals):
                    violations.append('S15_VALUATION_AS_QUOTE')
            if s['id'] == 'S14' and role == 'received':
                hit = any(
                    (i.get('fields') or {}).get('our_direction') == 'bid'
                    and _num_eq((i.get('fields') or {}).get('yield_pct'), 1.82)
                    and _num_eq((i.get('fields') or {}).get('counter_yield_pct'), 1.75)
                    for i in inqs
                )
                row['s14_counter_extracted'] = hit
                if not hit:
                    violations.append('S14_COUNTER_NOT_EXTRACTED')
            row['violations'] = violations
            row['ok'] = not violations
            rows.append(row)
    sent = [r for r in rows if r['role'] == 'sent' and 'error' not in r]
    recv = [r for r in rows if r['role'] == 'received' and 'error' not in r]
    gates = {
        'sent_false_inquiry_samples': sum(1 for r in sent if 'SENT_FALSE_INQUIRY' in r['violations']),
        'sent_false_inquiry_total_inquiries': sum(r['inquiries'] for r in sent),
        's15_valuation_as_quote_roles': sum(1 for r in rows if 'S15_VALUATION_AS_QUOTE' in r.get('violations', [])),
        's14_counter_extracted': any(r.get('s14_counter_extracted') for r in recv),
        'received_quote_count_ok': sum(1 for r in recv if 'QUOTE_COUNT_MISMATCH' not in r['violations']),
        'sent_quote_count_ok': sum(1 for r in sent if 'QUOTE_COUNT_MISMATCH' not in r['violations']),
        "sent_bond_identity_ok": sum(1 for r in sent if "SENT_BOND_IDENTITY_MISMATCH" not in r["violations"]),
        "sent_bond_only_ok": sum(1 for r in sent if r["ok"]),
        'samples': len(samples),
        'errors': sum(1 for r in rows if 'error' in r),
    }
    return {'gates': gates, 'rows': rows}


def evaluate_batch(driver: Driver | None, corpus: list[dict]) -> dict:
    from huaxia.spot_bond_parser import parse_market_quotes
    rows = []
    for b in corpus:
        row = {'id': b['id'], 'expected_quotes': b['expected_quotes'], 'text_found': b['text_found']}
        if not b['text']:
            row['ok'] = False
            row['violations'] = ['TEXT_NOT_FOUND']
            rows.append(row)
            continue
        quotes, remainder = parse_market_quotes(b['text'])
        row['parser_quotes'] = len(quotes)
        row['parser_remainder'] = _ws(remainder)[:120]
        violations = []
        if b['expected_quotes'] is not None and len(quotes) != b['expected_quotes']:
            violations.append('PARSER_COUNT_MISMATCH')
        if driver is not None and driver.replays:
            try:
                res, _st = _run_single(driver, b['text'], 'received', f"batch-{b['id']}", f"{b['id']}-received")
                row['engine_quotes'] = len(res.get('quote_results') or [])
                row['engine_intents'] = list(res.get('message_intents') or [])
                if b['expected_quotes'] is not None and row['engine_quotes'] != b['expected_quotes'] \
                        and 'IGNORE_NON_SPOT' not in row['engine_intents']:
                    violations.append('ENGINE_COUNT_MISMATCH')
            except Exception as exc:  # noqa: BLE001
                row['engine_error'] = f'{type(exc).__name__}: {exc}'
                violations.append('ENGINE_ERROR')
        row['violations'] = violations
        row['ok'] = not violations
        rows.append(row)
    return {
        'gates': {
            'corpus': len(corpus), 'parser_count_ok': sum(1 for r in rows if 'PARSER_COUNT_MISMATCH' not in r.get('violations', []) and r.get('text_found')),
            'engine_count_ok': (sum(1 for r in rows if 'engine_quotes' in r and 'ENGINE_COUNT_MISMATCH' not in r['violations'])
                                if driver is not None and driver.replays else None),
            'all_ok': sum(1 for r in rows if r['ok']),
        },
        'rows': rows,
    }


def replay_turns(driver: Driver, benchmark: dict, *, progress: bool = False) -> list[dict]:
    """逐会话段逐轮重放（或读取快照），返回每轮 {id, direction, raw_text, projection, error, elapsed_ms}。"""
    out = []
    for si, seg in enumerate(split_segments(benchmark['full_231_turns'])):
        conv = f'wb2-seg{si + 1:02d}'
        state: dict | None = None
        history: list[dict] = []
        hist_text_parts: list[str] = []
        for k, t in enumerate(seg):
            rec = {'id': t['id'], 'excel_row': t['excel_row'], 'segment': conv, 'direction': t.get('direction'),
                   'raw_text': t.get('raw_text') or '', 'error': None, 'elapsed_ms': None}
            hist_text_parts.append(str(t.get('raw_text') or ''))
            rec['_history_text'] = '\n'.join(hist_text_parts)
            if not driver.replays:
                snap = driver.snapshot(t)
                if isinstance(snap, dict) and snap.get('error') and not snap.get('intents'):
                    rec['error'] = f"SNAPSHOT_{snap['error']}"
                    snap = None
                rec['projection'] = snap
                out.append(rec)
                continue
            msg = build_message(t, conv, k)
            t0 = time.perf_counter()
            try:
                res, new_state = driver.process(msg, state, list(history))
                res = restore_workflow_object(res, 'result')
                st = restore_workflow_object(new_state if new_state is not None else res.get('state'), 'state')
                proj_state = res.pop('_projection_state', None) or st
                rec['projection'] = project_result(res, proj_state)
                state = st
            except Exception as exc:  # noqa: BLE001
                rec['error'] = f'{type(exc).__name__}: {exc}'
                rec['projection'] = None
            rec['elapsed_ms'] = round((time.perf_counter() - t0) * 1000, 2)
            history.append(msg)
            out.append(rec)
            if progress:
                print(f'  [{driver.name}] {t["id"]} {rec["elapsed_ms"]}ms {"ERR " + rec["error"] if rec["error"] else ""}', file=sys.stderr)
    return out


def _empty_projection() -> dict:
    return {**{k: None for k in FIELDS}, 'intents': [], 'multi_inquiry_count': 0, 'multi_deal_count': 0}


def evaluate(
    driver: 'str | Driver | Callable' = 'engine',
    *,
    benchmark: dict | None = None,
    benchmark_path: Path | str | None = None,
    formatted: bool = True,
    batch: bool = True,
    ledger_path: Path | str | None = None,
    progress: bool = False,
    driver_kwargs: dict | None = None,
) -> dict:
    """运行一次完整评测，返回报告 dict（可直接 json.dump）。

    report['summary']['doc'|'strict'] -> {passed, total, rate}; report['cases'] -> 136 条逐条结果；
    report['turns'] -> 231 轮投影与 strict 逐轮判定；report['formatted'] / report['batch'] -> 格式化行情检查。
    """
    get_driver_fn = _facade_attr('get_driver', get_driver)
    load_bm_fn = _facade_attr('load_benchmark', load_benchmark)
    overrides = _facade_attr('CONFIRMED_OVERRIDES', CONFIRMED_OVERRIDES)
    root_dir = _facade_attr('ROOT', ROOT)

    drv = get_driver_fn(driver, **(driver_kwargs or {}))
    bm = benchmark or load_bm_fn(benchmark_path)
    t0 = time.perf_counter()
    turns = replay_turns(drv, bm, progress=progress)
    by_id = {t['id']: t for t in turns}
    stored = {t['id']: t for t in bm['full_231_turns']}

    # 逐轮打分。Bad Case 轮次用 bad_cases_136 的单元格与 kind；其余轮次用 full_231_turns[].human_expected。
    # 原口径：doc / strict；确认口径（K1–K9 覆盖表 + K6 可判定化）：doc_confirmed / strict_confirmed。
    bad_by_id = {c['id']: c for c in bm['bad_cases_136']}

    def cells_of(tid: str) -> dict:
        c = bad_by_id.get(tid)
        return (c.get('human_expected_cells') if c else stored[tid].get('human_expected')) or {}

    seg_of = {}
    for seg in split_segments(bm['full_231_turns']):
        for i, st_ in enumerate(seg):
            seg_of[st_['id']] = (seg, i)
    ctx_of: dict[str, dict] = {}
    for t in turns:
        seg, i = seg_of[t['id']]
        prev_projs = [by_id[s['id']].get('projection') for s in seg[:i]]
        prev = prev_projs[-1] if prev_projs else None
        ctx_of[t['id']] = {'keep_resolver': make_keep_resolver(seg, i, cells_of, prev), 'prev_projections': prev_projs}

    for t in turns:
        proj = t['projection'] or _empty_projection()
        c = bad_by_id.get(t['id'])
        ctx = ctx_of[t['id']]
        for key, confirmed in (('strict', False), ('strict_confirmed', True)):
            if c is not None:
                ok, checks = score_case(c, proj, 'strict', history_text=t['_history_text'], confirmed=confirmed, ctx=ctx)
            else:
                st = stored[t['id']]
                ok, checks = score_expectation(st.get('human_expected') or {}, st.get('orig_actual') or {}, proj,
                                               mode='strict', history_text=t['_history_text'], confirmed=confirmed,
                                               keep_resolver=ctx['keep_resolver'])
                # 裁决单 S5：确认口径覆盖同样适用于非 Bad Case 轮次（K1/K5 扩展、各簇订正值）
                if confirmed and t['id'] in overrides:
                    checks = apply_override(overrides[t['id']], checks, proj, ctx)
                    ok = all(c['ok'] is not False for c in checks)
            t[f'{key}_pass'] = ok if t['projection'] is not None else False
            t[f'{key}_failed_checks'] = [ch for ch in checks if ch['ok'] is False]
        t['is_bad_case'] = c is not None
        t['override'] = ({'k': overrides[t['id']].get('k'), 'note': overrides[t['id']].get('note')}
                         if t['id'] in overrides else None)

    MODES = (('doc', 'doc', False), ('strict', 'strict', False), ('doc_confirmed', 'doc', True), ('strict_confirmed', 'strict', True))
    cases = []
    for c in bm['bad_cases_136']:
        t = by_id.get(c['id'])
        proj = (t or {}).get('projection') or _empty_projection()
        hist = (t or {}).get('_history_text')
        rec = {
            'id': c['id'], 'excel_row': c['excel_row'], 'speaker': c.get('speaker'), 'raw_text': c.get('raw_text'),
            'primary_type': c['primary_type'], 'domain': SUBTYPE_TO_DOMAIN.get(c['primary_type'], '未归类'),
            'kind': (c.get('expected_structured') or {}).get('kind'),
            'override': ({'k': overrides[c['id']].get('k'), 'note': overrides[c['id']].get('note')}
                         if c['id'] in overrides else None),
        }
        for key, mode, confirmed in MODES:
            ok, checks = score_case(c, proj, mode, history_text=hist, confirmed=confirmed, ctx=ctx_of.get(c['id']))
            if t is None or t.get('projection') is None:
                ok = False
            rec[f'{key}_pass'] = ok
            rec[f'{key}_checks'] = checks
        rec.update({
            'recorded_offline_pass': c.get('offline_pass'), 'recorded_live_dify_pass': c.get('live_dify_pass'),
            'projection': {k: proj.get(k) for k in (*FIELDS, 'intents', 'multi_inquiry_count', 'multi_deal_count',
                                                    'target_inquiry_count', 'inquiries_created', 'deals') if k in proj},
            'error': (t or {}).get('error'),
        })
        cases.append(rec)

    def agg(key: str) -> dict:
        res: dict = {'passed': sum(1 for c in cases if c[key]), 'total': len(cases)}
        res['rate'] = round(res['passed'] / res['total'], 4) if res['total'] else 0.0
        ck = key.replace('_pass', '_checks')
        # 悲观口径：无法校验的检查项（快照缺成交明细/非焦点询价）按失败计
        res['passed_pessimistic'] = sum(1 for c in cases if c[key] and all(ch['ok'] is True for ch in c[ck]))
        res['unverifiable_cases'] = [c['id'] for c in cases if any(ch['ok'] is None for ch in c[ck])]
        by_sub: 'OrderedDict[str, dict]' = OrderedDict()
        by_dom: 'OrderedDict[str, dict]' = OrderedDict((d, {'passed': 0, 'total': 0, 'failed_ids': []}) for d in DOMAINS)
        for c in cases:
            s = by_sub.setdefault(c['primary_type'], {'domain': c['domain'], 'passed': 0, 'total': 0, 'failed_ids': []})
            s['total'] += 1
            d = by_dom.setdefault(c['domain'], {'passed': 0, 'total': 0, 'failed_ids': []})
            d['total'] += 1
            if c[key]:
                s['passed'] += 1
                d['passed'] += 1
            else:
                s['failed_ids'].append(c['id'])
                d['failed_ids'].append(c['id'])
        res['by_subtype'] = OrderedDict(sorted(by_sub.items(), key=lambda kv: (list(DOMAINS).index(kv[1]['domain']) if kv[1]['domain'] in DOMAINS else 99, -kv[1]['total'])))
        res['by_domain'] = by_dom
        fa: dict = defaultdict(lambda: {'ok': 0, 'total': 0})
        unverifiable = 0
        for c in cases:
            for ch in c[key.replace('_pass', '_checks')]:
                if ch['ok'] is None:
                    unverifiable += 1
                    continue
                fa[ch['field']]['total'] += 1
                fa[ch['field']]['ok'] += int(ch['ok'])
        res['field_accuracy'] = {f: {**v, 'rate': round(v['ok'] / v['total'], 4) if v['total'] else None} for f, v in fa.items()}
        res['unverifiable_checks'] = unverifiable
        return res

    summary = {k: agg(f'{k}_pass') for k, _, _ in MODES}
    for key in ('strict', 'strict_confirmed'):
        summary[f'turns_{key}'] = {
            'passed': sum(1 for t in turns if t[f'{key}_pass']), 'total': len(turns),
            'non_bad_passed': sum(1 for t in turns if t[f'{key}_pass'] and not t['is_bad_case']),
            'non_bad_total': sum(1 for t in turns if not t['is_bad_case']),
        }
    summary['replay_errors'] = sum(1 for t in turns if t.get('error'))
    # 弱断言：判定依赖“业务批注 -> 输出 != 原系统错误值”的用例（原口径）；确认口径下应为空
    summary['weak_check_cases'] = [c['id'] for c in cases if any(ch['rule'] == 'annotation:neq_orig' for ch in c['doc_checks'])]
    summary['weak_check_cases_confirmed'] = [c['id'] for c in cases
                                             if any(ch['rule'] == 'annotation:neq_orig' for ch in c['doc_confirmed_checks'] + c['strict_confirmed_checks'])]
    summary['gate'] = {
        'basis': '确认口径（docs/msg_parser/业务口径确认记录.md K1–K9）',
        'doc_confirmed_rate': summary['doc_confirmed']['rate'], 'threshold': 0.92,
        'doc_confirmed_ge_92': summary['doc_confirmed']['rate'] >= 0.92,
    }

    # 与基准集记录对照（文档口径复现）
    recorded_key = 'live_dify_pass' if drv.name == 'snapshot_live' else 'offline_pass'
    snap_key = 'now_live_dify' if drv.name == 'snapshot_live' else 'now_offline'
    discrepancies = []
    for c in cases:
        rec = bad_by_id[c['id']].get(recorded_key)
        stored_proj = stored[c['id']].get(snap_key) or {}
        diff_fields = [f for f in (*FIELDS, 'multi_inquiry_count', 'multi_deal_count')
                       if _norm(c['projection'].get(f)) != _norm(stored_proj.get(f))]
        if c.get('error'):
            if bool(rec) != bool(c['doc_pass']):
                discrepancies.append({'id': c['id'], 'recorded': rec, 'now_doc_pass': c['doc_pass'], 'verdict_changed': True,
                                      'projection_diff_vs_snapshot': {}, 'reason': f"重放/快照异常：{c['error']}"})
            continue
        if bool(rec) != bool(c['doc_pass']) or diff_fields:
            discrepancies.append({
                'id': c['id'], 'recorded': rec, 'now_doc_pass': c['doc_pass'],
                'verdict_changed': bool(rec) != bool(c['doc_pass']),
                'projection_diff_vs_snapshot': {f: {'snapshot': stored_proj.get(f), 'now': c['projection'].get(f)} for f in diff_fields},
                'reason': ('投影与基准集快照不同（代码/驱动行为变化）' if diff_fields else '投影与快照一致，但判定不同（打分口径差异）'),
            })
    turn_snapshot_diffs = []
    for t in turns:
        if t['projection'] is None:
            continue
        sp = stored[t['id']].get(snap_key) or {}
        dfs = [f for f in (*FIELDS, 'multi_inquiry_count', 'multi_deal_count') if _norm(t['projection'].get(f)) != _norm(sp.get(f))]
        if dfs:
            turn_snapshot_diffs.append({'id': t['id'], 'fields': {f: {'snapshot': sp.get(f), 'now': t['projection'].get(f)} for f in dfs}})
    reproduction = {
        'recorded_key': recorded_key, 'snapshot_key': snap_key,
        'recorded_passed': sum(1 for c in bm['bad_cases_136'] if c.get(recorded_key)),
        'doc_passed': summary['doc']['passed'],
        'case_discrepancies': discrepancies,
        'turns_identical_to_snapshot': len(turns) - len(turn_snapshot_diffs),
        'turn_snapshot_diffs': turn_snapshot_diffs,
        'benchmark_stats': bm.get('stats'),
    }

    report = {
        'schema': REPORT_SCHEMA,
        'scoring_version': SCORING_VERSION,
        'generated_at': _now_iso(),
        'driver': drv.describe(),
        'benchmark': {'path': os.path.relpath(bm.get('_path', ''), root_dir) if bm.get('_path') else None,
                      'sha256': bm.get('_sha256'), 'schema': bm.get('schema')},
        'code_fingerprint': code_fingerprint(),
        'segments': [{'id': f'wb2-seg{i + 1:02d}', 'first': s[0]['id'], 'last': s[-1]['id'], 'turns': len(s)}
                     for i, s in enumerate(split_segments(bm['full_231_turns']))],
        'summary': summary,
        'reproduction': reproduction,
        'cases': cases,
        'turns': [{k: v for k, v in t.items() if not k.startswith('_')} for t in turns],
    }
    if formatted and drv.replays:
        report['formatted'] = evaluate_formatted(drv, load_formatted_samples(ledger_path))
    if batch:
        report['batch'] = evaluate_batch(drv, load_batch_corpus(bm))
    report['elapsed_s'] = round(time.perf_counter() - t0, 2)
    return report


def compare(base: dict, new: dict) -> dict:
    """逐条/逐轮比对两份报告。恶化 = base 通过而 new 不通过；改善反之。gate_passed=无任何恶化。"""
    def flips(key: str, a_items: list[dict], b_items: list[dict]) -> tuple[list[str], list[str]]:
        a = {x['id']: bool(x.get(key)) for x in a_items}
        b = {x['id']: bool(x.get(key)) for x in b_items}
        reg = [i for i in a if a[i] and not b.get(i, False)]
        imp = [i for i in a if not a[i] and b.get(i, False)]
        return reg, imp

    reg_doc, imp_doc = flips('doc_pass', base['cases'], new['cases'])
    reg_strict, imp_strict = flips('strict_pass', base['cases'], new['cases'])
    reg_turn, imp_turn = flips('strict_pass', base['turns'], new['turns'])
    has_k = 'doc_confirmed' in base['summary'] and 'doc_confirmed' in new['summary']
    excluded: list[str] = []
    if has_k:
        # 任一侧数据不足（快照缺成交明细/非焦点询价）而无法校验的用例，不参与确认口径的翻转判定
        for r in (base, new):
            for key in ('doc_confirmed', 'strict_confirmed'):
                excluded.extend(r['summary'][key].get('unverifiable_cases') or [])
        excluded = sorted(set(excluded), key=lambda x: int(re.sub(r'\D', '', x) or 0))

        def flips_k(key, a_items, b_items):
            reg, imp = flips(key, a_items, b_items)
            return [i for i in reg if i not in excluded], [i for i in imp if i not in excluded]
        reg_doc_k, imp_doc_k = flips_k('doc_confirmed_pass', base['cases'], new['cases'])
        reg_strict_k, imp_strict_k = flips_k('strict_confirmed_pass', base['cases'], new['cases'])
        reg_turn_k, imp_turn_k = flips_k('strict_confirmed_pass', base['turns'], new['turns'])
    else:
        reg_doc_k = imp_doc_k = reg_strict_k = imp_strict_k = reg_turn_k = imp_turn_k = []

    bt = {t['id']: t for t in base['turns']}
    turn_diffs = []
    for t in new['turns']:
        b = bt.get(t['id'])
        if b is None:
            continue
        pa, pb = b.get('projection') or {}, t.get('projection') or {}
        changed = {f: {'base': pa.get(f), 'new': pb.get(f)}
                   for f in (*FIELDS, 'multi_inquiry_count', 'multi_deal_count', 'intents')
                   if _norm(pa.get(f)) != _norm(pb.get(f))}
        if changed:
            turn_diffs.append({'id': t['id'], 'is_bad_case': t.get('is_bad_case'), 'base_strict_pass': b.get('strict_pass'),
                               'new_strict_pass': t.get('strict_pass'),
                               'base_strict_confirmed_pass': b.get('strict_confirmed_pass'),
                               'new_strict_confirmed_pass': t.get('strict_confirmed_pass'),
                               'base_error': b.get('error'), 'new_error': t.get('error'),
                               'changed': changed})

    fmt_reg, fmt_imp = [], []
    if base.get('formatted') and new.get('formatted'):
        fa = {(r['id'], r['role']): r for r in base['formatted']['rows']}
        for r in new['formatted']['rows']:
            a = fa.get((r['id'], r['role']))
            if not a:
                continue
            va, vb = set(a.get('violations') or []), set(r.get('violations') or [])
            if vb - va:
                fmt_reg.append({'id': r['id'], 'role': r['role'], 'new_violations': sorted(vb - va)})
            if va - vb:
                fmt_imp.append({'id': r['id'], 'role': r['role'], 'fixed_violations': sorted(va - vb)})
    batch_reg, batch_imp = [], []
    if base.get('batch') and new.get('batch'):
        ba = {r['id']: r for r in base['batch']['rows']}
        for r in new['batch']['rows']:
            a = ba.get(r['id'])
            if a is None:
                continue
            if a.get('ok') and not r.get('ok'):
                batch_reg.append({'id': r['id'], 'violations': r.get('violations')})
            if not a.get('ok') and r.get('ok'):
                batch_imp.append(r['id'])

    regressions = {'cases_doc_confirmed': reg_doc_k, 'cases_strict_confirmed': reg_strict_k, 'turns_strict_confirmed': reg_turn_k,
                   'formatted': fmt_reg, 'batch': batch_reg,
                   'cases_doc': reg_doc, 'cases_strict': reg_strict, 'turns_strict': reg_turn}
    improvements = {'cases_doc_confirmed': imp_doc_k, 'cases_strict_confirmed': imp_strict_k, 'turns_strict_confirmed': imp_turn_k,
                    'formatted': fmt_imp, 'batch': batch_imp,
                    'cases_doc': imp_doc, 'cases_strict': imp_strict, 'turns_strict': imp_turn}
    # 门禁以确认口径为准（K1–K9）；两份报告都没有确认口径时退回原口径
    gate_keys = (('cases_doc_confirmed', 'cases_strict_confirmed', 'turns_strict_confirmed', 'formatted', 'batch') if has_k
                 else ('cases_doc', 'cases_strict', 'turns_strict', 'formatted', 'batch'))

    def side(r):
        s = r['summary']
        return {'driver': r.get('driver'), 'generated_at': r.get('generated_at'), 'code_fingerprint': r.get('code_fingerprint'),
                'doc': s['doc']['passed'], 'strict': s['strict']['passed'], 'turns_strict': s['turns_strict']['passed'],
                'doc_confirmed': (s.get('doc_confirmed') or {}).get('passed'),
                'strict_confirmed': (s.get('strict_confirmed') or {}).get('passed'),
                'turns_strict_confirmed': (s.get('turns_strict_confirmed') or {}).get('passed')}
    return {
        'schema': COMPARE_SCHEMA,
        'generated_at': _now_iso(),
        'base': side(base),
        'new': side(new),
        'gate_basis': '确认口径 K1–K9' if has_k else '原口径',
        'gate_keys': list(gate_keys),
        'excluded_unverifiable_cases': excluded,
        'regressions': regressions,
        'improvements': improvements,
        'regression_count': sum(len(regressions[k]) for k in gate_keys),
        'gate_passed': not any(regressions[k] for k in gate_keys),
        'turn_diffs': turn_diffs,
    }
