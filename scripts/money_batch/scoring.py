"""资金跑批消息构造、会话作用域路由、延迟分位统计与多轮/验券打分。"""
from __future__ import annotations

from copy import deepcopy
import math

from huaxia.context_engine import _scope_date, validate_deal_condition_rule
from huaxia.conversation_storage import (
    money_turn_input,
    physical_reference,
    same_private_source,
    state_peer_conflict,
)
from huaxia.terminal_messages import history_message
from huaxia.workflow_wire import validate_workflow_identity
from scripts.money_batch.client import FIELDS, MESSAGE_FIELDS


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    val = sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (rank - lo)
    return round(val, 2)


def _latency_stats(values_ms: list[float]) -> dict:
    if not values_ms:
        return {
            'count': 0,
            'mean_ms': 0.0,
            'std_ms': 0.0,
            'p50_ms': 0.0,
            'p90_ms': 0.0,
            'p95_ms': 0.0,
            'p99_ms': 0.0,
            'min_ms': 0.0,
            'max_ms': 0.0,
        }
    s = sorted(values_ms)
    mean_v = sum(s) / len(s)
    var_v = sum((x - mean_v) ** 2 for x in s) / len(s)
    return {
        'count': len(s),
        'mean_ms': round(mean_v, 2),
        'std_ms': round(math.sqrt(var_v), 2),
        'p50_ms': _percentile(s, 50),
        'p90_ms': _percentile(s, 90),
        'p95_ms': _percentile(s, 95),
        'p99_ms': _percentile(s, 99),
        'min_ms': round(s[0], 2),
        'max_ms': round(s[-1], 2),
    }


def _core_message(source: dict, *, profile=None, deal_rule='') -> dict:
    out = {k: source[k] for k in MESSAGE_FIELDS}
    for key in ('content_type', 'source_text_complete', 'conversation_type', 'reply_reference',
                'reply_to_message_id', 'reply_snapshot', 'reference_conversation_id', 'reference_source_account_id',
                'target_ordinal', 'target_quote_id', 'counterparty_id', 'reference_counterparty_id',
                'target_record_id', 'collateral_record_id', 'list_revision',
                'counterparty_type', 'counterparty_name', 'counterparty_institution', 'counterparty_remark',
                'our_institution', 'our_trader_name', 'sender_name', 'sender_party_role', 'identity_profile',
                'source_sequence', 'deal_condition_rule'):
        if source.get(key) not in (None, ''):
            out[key] = source[key]
    if profile:
        out.setdefault('identity_profile', profile)
    rule = validate_deal_condition_rule(source.get('deal_condition_rule')) or validate_deal_condition_rule(deal_rule)
    if rule:
        out['deal_condition_rule'] = rule
    if source.get('original_images') and out.get('content_type', 'text') == 'text':
        out['content_type'] = 'mixed' if out['raw_text'].strip() else 'image'
    # 支持接收器原消息的精确回放。路由仅作来源记录，绝不据此切换客户端。
    if type(source.get('send_time_ms')) is int:
        out['send_time_ms'] = source['send_time_ms']
    route = source.get('route_decision')
    if isinstance(route, dict) and route.get('domain') == 'money_market' and route.get('target_parser') == 'repo_parser':
        out['route_decision'] = {k: route[k] for k in (
            'target_parser', 'domain', 'matched_layer', 'reason', 'collector_id', 'confidence', 'signals'
        ) if k in route}
    return out


def _scope(message: dict) -> tuple[str, str, str]:
    return message['source_account_id'], message['conversation_id'], _scope_date(message)


def _case_input(message, states, histories):
    scope = _scope(message)
    keys = [scope]
    if message.get('reply_to_message_id') or message.get('reply_reference') or message.get('reply_snapshot'):
        keys = [key for key in states if key[:2] == scope[:2]]
        ref, error = physical_reference(message)
        if ref and not error:
            # 无版本的旧单日协议不认识双日输入。只允许沿用已校验的原消息物理日。
            matched = [key for key in keys if any(
                item.get('message_id') == ref and same_private_source(message, item)
                for item in histories.get(key, ()))]
            if len(matched) == 1 and matched[0][2] < scope[2] and message.get('conversation_type', 'single') == 'single':
                old = states[matched[0]]
                if (not old.get('schema_version') and not state_peer_conflict(message, old)
                        and old.get('business_date', matched[0][2]) == matched[0][2]):
                    validate_workflow_identity(message, {}, old)
                    return matched[0][2], deepcopy(old), deepcopy(histories[matched[0]])
    return money_turn_input(message, {key[2]: states.get(key) for key in keys},
                            {key[2]: histories.get(key, ()) for key in keys})


def _remember_message(message, scope, histories):
    defaults = {'conversation_type': 'single', 'content_type': 'text', 'source_text_complete': True}
    history = histories.setdefault(scope, [])
    facts = history_message({**defaults, **message})
    facts.update({key: message[key] for key in ('counterparty_id', 'source_sequence') if key in message})
    history.append(facts)
    del history[:-16]


def _extract_fields(record: dict) -> dict:
    values = dict(record.get('fields', record))
    values['status'] = record.get('status')
    return {k: values[k] for k in FIELDS if k in values}


def _equivalent(expected: dict, actual: dict) -> bool:
    return all(k in actual and actual[k] == v for k, v in expected.items())


def _compare_records(expected: list[dict] | None, actual: list[dict]) -> dict:
    """最大二分图精确匹配 + 账户辅助差异诊断（与 test_context_dify.py 官方评分口径完全一致）。"""
    if expected is None:
        return {
            'full_match': None,
            'reason': 'NO_INDEPENDENT_GOLD',
            'records': [],
            'expected_count': None,
            'actual_count': len(actual),
        }
    want = [_extract_fields(x) for x in expected]
    got = [_extract_fields(x) for x in actual]
    remaining = set(range(len(got)))
    pairs: dict[int, int] = {}
    owners: dict[int, int] = {}

    def assign(i: int, seen: set[int]) -> bool:
        for j in sorted(remaining):
            if j in seen or not _equivalent(want[i], got[j]):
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
        candidates = [
            j
            for j in remaining
            if item.get('our_account_raw') is not None and got[j].get('our_account_raw') == item['our_account_raw']
        ]
        if candidates:
            j = max(candidates, key=lambda idx: (sum(k in got[idx] and got[idx][k] == v for k, v in item.items()), -idx))
            pairs[i] = j
            remaining.remove(j)

    rows = []
    for i, item in enumerate(want):
        j = pairs.get(i)
        observed = got[j] if j is not None else None
        differences = {
            k: {
                'expected': v,
                'actual': (observed or {}).get(k),
                'actual_present': observed is not None and k in observed,
            }
            for k, v in item.items()
            if observed is None or k not in observed or observed[k] != v
        }
        rows.append({
            'expected_index': i,
            'actual_index': j,
            'expected': item,
            'actual': observed,
            'differences': differences,
            'match': observed is not None and not differences,
            'kind': 'matched_candidate' if observed is not None else 'missing_record',
            'unannotated_fields': [k for k in FIELDS if k not in item],
        })
    for j in sorted(remaining):
        rows.append({
            'expected_index': None,
            'actual_index': j,
            'expected': None,
            'actual': got[j],
            'differences': {'record': 'UNEXPECTED_RECORD'},
            'match': False,
            'kind': 'unexpected_record',
            'unannotated_fields': [],
        })
    return {
        'full_match': all(r['match'] for r in rows),
        'records': rows,
        'expected_count': len(want),
        'actual_count': len(got),
    }


def _fmt_inquiry_summary(records: list[dict]) -> str:
    if not records:
        return '（无活跃询价单）'
    lines = []
    for r in records:
        f = r.get('fields', r)
        iid = r.get('inquiry_id') or '--'
        st = r.get('status') or '--'
        acct = f.get('our_account_raw') or '未定本方户'
        fdir = f.get('funding_direction') or '--'
        rdir = f.get('huaxia_repo_direction') or '--'
        tenor = f.get('tenor') or '--'
        amt = f"{f['amount_wan']:g}万" if isinstance(f.get('amount_wan'), (int, float)) else '--'
        rate = f"{f['rate_pct']}%" if f.get('rate_pct') is not None else '--'
        cp = f.get('counterparty_account_raw') or f.get('counterparty_institution_raw') or '--'
        lines.append(f"[{iid} | {st}] {acct} | {fdir}({rdir}) | {tenor} | {amt} | {rate} | 对手:{cp}")
    return '\n'.join(lines)


def _score_collateral_step(step: dict, public: dict, previous_records: list[dict], known_ids: set[str], contract: dict) -> tuple[bool, list[str]]:
    """按 test_collateral_context_acceptance.py 官方契约核验单步验券/对券公开输出。"""
    mismatches: list[str] = []
    if 'collateral_results' not in public or not isinstance(public.get('collateral_results'), list):
        return False, ['MISSING_COLLATERAL_RESULTS_ARRAY']
    records = public['collateral_results']
    rec_ids = []
    for rec in records:
        rid = rec.get('record_id')
        if not isinstance(rid, str) or not rid:
            mismatches.append('EMPTY_RECORD_ID')
        rec_ids.append(rid)
        sids = rec.get('source_message_ids')
        if not isinstance(sids, list) or not sids or not (set(sids) <= known_ids):
            mismatches.append('INVALID_SOURCE_MESSAGE_IDS')
        if rec.get('verification_status') != 'not_executed':
            mismatches.append(f"UNEXPECTED_VERIFICATION_STATUS:{rec.get('verification_status')}")
        if rec.get('extraction_status') not in ('parsed', 'needs_review'):
            mismatches.append(f"INVALID_EXTRACTION_STATUS:{rec.get('extraction_status')}")
        if rec.get('extraction_status') == 'needs_review' and not rec.get('issues'):
            mismatches.append('NEEDS_REVIEW_WITHOUT_ISSUES')
    if len(rec_ids) != len(set(rec_ids)):
        mismatches.append('DUPLICATE_RECORD_IDS')

    def _bview(rec: dict) -> dict:
        keys = set(contract['request_defaults']) | set(contract['bond_group_defaults'])
        val = {k: rec.get(k) for k in keys if k != 'bond_items'}
        val['kind'] = rec.get('kind')
        val['bond_items'] = [{k: b.get(k) for k in contract['bond_defaults']} for b in rec.get('bond_items', [])]
        return val

    expectation = step['expected']
    mid = step['input']['message_id']
    if expectation.get('preserve_prior_business_facts'):
        if [_bview(x) for x in records] != [_bview(x) for x in previous_records]:
            mismatches.append('PRIOR_BUSINESS_FACTS_MUTATED')
        current = []
    else:
        current = [r for r in records if mid in r.get('source_message_ids', [])]
        wanted_list = expectation.get('collateral_results', [])
        if len(current) != len(wanted_list):
            mismatches.append(f'COLLATERAL_COUNT_MISMATCH:got={len(current)},want={len(wanted_list)}')
        else:
            for got, wanted in zip(current, wanted_list):
                for k, v in wanted.items():
                    if k != 'bond_items' and got.get(k) != v:
                        mismatches.append(f'FIELD_{k}:got={got.get(k)!r},want={v!r}')
                got_bonds = got.get('bond_items', [])
                want_bonds = wanted.get('bond_items', [])
                if len(got_bonds) != len(want_bonds):
                    mismatches.append(f'BOND_COUNT_MISMATCH:got={len(got_bonds)},want={len(want_bonds)}')
                else:
                    for gb, wb in zip(got_bonds, want_bonds):
                        for bf, default in contract['bond_defaults'].items():
                            if gb.get(bf, default) != wb.get(bf, default):
                                mismatches.append(f'BOND_{bf}:got={gb.get(bf, default)!r},want={wb.get(bf, default)!r}')
                for af in ('borrower_account_raw', 'lender_account_raw', 'tenor', 'counterparty_grade_raw'):
                    if got.get(af) != wanted.get(af):
                        mismatches.append(f'ACCT_{af}:got={got.get(af)!r},want={wanted.get(af)!r}')
        for rec in current:
            if rec.get('extraction_status') != expectation.get('extraction_status'):
                mismatches.append(f"EXTRACTION_STATUS:got={rec.get('extraction_status')},want={expectation.get('extraction_status')}")
            req_ctx = set(expectation.get('required_context_message_ids', []))
            if not (req_ctx <= set(rec.get('source_message_ids', []))):
                mismatches.append('MISSING_REQUIRED_CONTEXT_MESSAGE_IDS')

    if expectation.get('no_repo_output'):
        if public.get('current_results') or public.get('final_results') or public.get('quote_results'):
            mismatches.append('UNEXPECTED_REPO_OUTPUT_ON_COLLATERAL_ONLY')
    if expectation.get('review_required') and not current:
        if not (public.get('issues') or public.get('processing_status') in ('needs_review', 'needs_clarification', 'blocked', 'security_blocked')):
            mismatches.append('MISSING_REVIEW_REQUIRED_FLAG')
    return (len(mismatches) == 0), mismatches


def _security_blocked_audit_result(res: dict, msg: dict, *, include_collateral: bool = False) -> dict:
    """安全拦截轮次仅保留审计状态，不留业务结果或会话状态。"""
    audit: dict = {
        'message_id': res.get('message_id') or msg.get('message_id'),
        'conversation_id': res.get('conversation_id') or msg.get('conversation_id'),
        'processing_status': 'security_blocked',
        'message_intents': list(res.get('message_intents') or []),
        'issues': list(res.get('issues') or []),
    }
    if res.get('error'):
        audit['error'] = res['error']
    if include_collateral:
        audit['collateral_results'] = []
    return audit
