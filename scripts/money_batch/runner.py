"""资金跑批跨会话并发/同会话串行调度器与 run_batch 主执行引擎。"""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait as futures_wait
import contextlib
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import threading
import time
import uuid

from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, is_dify_quota_exhausted, workflow_used_model
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.conversation_storage import (
    money_write_day,
    rejected_reference,
    repo_parser_state,
    state_peer_conflict,
)
from huaxia.identity import build_identity_profile_from_env
from huaxia.msg_receiver_service import get_or_compile_dsl_executor
from huaxia.parser_images import available_images
from huaxia.repo_parser import build_repo_business_rows, build_repo_parser_driver
from huaxia.repo_parser.fuzzy_enrichment import enrich_authoritative_ocr_result
from huaxia.repo_parser.money_rows import validate_money_workflow_rows
from huaxia.repo_parser.ocr_projection import complete_ocr_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.repo_parser.targets import money_effect_blocked
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates
from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import (
    BatchWorkflowVersion,
    append_row,
    digest,
    exclusive_batch_output,
    parser_identity,
    prepare_append,
    read_row,
)
from scripts.export_money_kafka_excel import (
    attach_runtime_repo_mq,
    build_local_fuzzy_service,
    retain_batch_bond_lookup,
)
from scripts.money_batch import _facade_attr
from scripts.money_batch.checkpoint import (
    _MoneyTurns,
    _load_saved_money_turns,
    _money_checkpoint,
    _publish_money_turns,
)
from scripts.money_batch.client import (
    ROOT,
    MoneyMarketDifyClient,
    _BatchQuotaExhausted,
    _close_quietly,
    _setup_batch_logger,
)
from scripts.money_batch.excel_export import _export_money_reports
from scripts.money_batch.scoring import (
    _case_input,
    _compare_records,
    _core_message,
    _remember_message,
    _scope,
    _score_collateral_step,
    _security_blocked_audit_result,
)


@exclusive_batch_output
def run_batch(
    output_dir: Path,
    *,
    max_workers: int = 8,
    mode: str = 'dify',
    dify_base_url: str | None = None,
    dify_api_key: str | None = None,
    dify_workflow_name: str | None = None,
    dify_workflow_id: str | None = None,
    strict_workflow_name: bool = False,
    dify_timeout: int = 120,
    dsl_file: Path | None = None,
    context_dataset: Path | None = None,
    collateral_dataset: Path | None = None,
    limit: int | None = None,
    skip_collateral: bool = False,
    resume: bool = False,
    _report_rows=None,
) -> dict:
    root_dir = _facade_attr('ROOT', ROOT)
    setup_logger_fn = _facade_attr('_setup_batch_logger', _setup_batch_logger)
    dify_client_cls = _facade_attr('MoneyMarketDifyClient', MoneyMarketDifyClient)
    build_local_fuzzy_fn = _facade_attr('build_local_fuzzy_service', build_local_fuzzy_service)
    build_repo_driver_fn = _facade_attr('build_repo_parser_driver', build_repo_parser_driver)
    append_row_fn = _facade_attr('append_row', append_row)

    output_dir.mkdir(parents=True, exist_ok=True)
    logger = setup_logger_fn(output_dir)

    env_dsl = (os.environ.get('DIFY_MONEY_DSL_PATH') or '').strip()
    raw_dsl = dsl_file or (Path(env_dsl) if env_dsl else (root_dir / 'dify/huaxia-context.yml'))
    dsl_path = raw_dsl if raw_dsl.is_absolute() else (root_dir / raw_dsl)
    dsl_sha256 = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'

    resolved_url = (dify_base_url or os.environ.get('DIFY_MONEY_BASE_URL') or '').strip()
    resolved_key = (dify_api_key or os.environ.get('DIFY_MONEY_API_KEY') or '').strip()
    resolved_wf_name = (dify_workflow_name or os.environ.get('DIFY_MONEY_WORKFLOW_NAME') or '').strip() or None
    strict_wf = bool(strict_workflow_name or (os.environ.get('DIFY_STRICT_WORKFLOW_NAME') or '').strip().lower() in ('1', 'true', 'yes'))
    ca_file = (os.environ.get('HTTP_CA_FILE') or '').strip() or None

    raw_mode = str(mode or 'dify').strip().lower()
    if raw_mode in ('local', 'dsl'):
        raise ValueError('LOCAL_DSL_BATCH_FORBIDDEN: 资金跑批统一要求真实 Dify 工作流（--mode dify），禁止使用本地 DSL 模式')
    if raw_mode == 'auto':
        raw_mode = 'dify'
    if raw_mode not in ('dify', 'repo_parser'):
        raise ValueError(f'UNSUPPORTED_MONEY_BATCH_MODE:{raw_mode}')
    effective_mode = raw_mode

    dify_client: MoneyMarketDifyClient | None = None
    dify_app_info: dict = {}
    local_executor = None
    repo_driver = None

    # 从创建 repo_driver / partial_fp 起即由 ExitStack 托管：分发前任何异常（读数据集、Dify verify_app 等）
    # 也必须关闭驱动与文件句柄；分发结束后立即释放，不拖到出表阶段。
    resources = contextlib.ExitStack()
    try:
        if effective_mode == 'dify':
            if not resolved_url or not resolved_key:
                raise ValueError('DIFY_MONEY_CONFIG_MISSING: 请通过 money-batch.env 或 --dify-base-url / --dify-api-key 提供资金 Dify 1.18 接口配置')
            dify_client = dify_client_cls(
                resolved_url,
                resolved_key,
                workflow_name=resolved_wf_name,
                strict_workflow_name=strict_wf,
                timeout=dify_timeout,
                ca_file=ca_file,
            )
            resources.callback(_close_quietly, dify_client)
            dify_app_info = dify_client.verify_app()
            if dify_app_info.get('_workflow_name_notice'):
                logger.warning('workflow_name_differs_non_strict | %s (使用已配置 API Key 指向的工作流继续运行)', dify_app_info['_workflow_name_notice'])
            logger.info('dify_money_connected | url=%s app_name=%s dsl_sha256=%s', resolved_url, dify_app_info.get('name'), dsl_sha256[:12])
        elif effective_mode == 'repo_parser':
            from huaxia.es_sync_fuzzy import business_es_override
            reader = business_es_override(os.environ, tester=True)
            rp_fuzzy = reader if reader is not None else build_local_fuzzy_fn()
            if rp_fuzzy is not None:
                resources.callback(_close_quietly, rp_fuzzy)
            repo_driver = build_repo_driver_fn(fuzzy_service=rp_fuzzy)
            resources.callback(_close_quietly, repo_driver)

            def _close_repo_driver_fuzzy(drv=repo_driver, owned=rp_fuzzy) -> None:
                for pipe in (
                    getattr(drv, 'pipeline', None),
                    getattr(getattr(drv, 'fallback_embedded', None), 'pipeline', None),
                ):
                    fs = getattr(pipe, 'fuzzy_service', None)
                    if fs is not None and fs is not owned:
                        _close_quietly(fs)

            resources.callback(_close_repo_driver_fuzzy)
            logger.info('repo_parser_engine_ready | driver=%s dsl_sha256=%s', getattr(repo_driver, 'mode', 'embedded'), dsl_sha256[:12])
        else:
            local_executor = get_or_compile_dsl_executor(dsl_path, domain='money_market')
            logger.info('local_money_dsl_compiled | dsl=%s sha256=%s nodes=%s', dsl_path.name, dsl_sha256[:12], local_executor.compiled_nodes)

        ctx_file = context_dataset or (root_dir / 'datasets/context/cases.jsonl')
        col_file = collateral_dataset or (root_dir / 'datasets/collateral-context-20261116.jsonl')
        contract = json.loads((root_dir / 'schemas/contract.json').read_text(encoding='utf-8'))

        # 会话级并发与同会话严格串行审计器
        audit_lock = threading.Lock()
        active_sessions: set[str] = set()
        active_per_session: dict[str, int] = {}
        peak_parallel_sessions = 0
        max_intra_concurrency = 0
        intra_violations = 0
        messages_per_session: dict[str, int] = {}

        session_locks: dict[str, threading.Lock] = {}
        session_lock_refs: dict[str, int] = {}

        def _acquire_case_locks(sess_keys: list[str]) -> list:
            with audit_lock:
                locks = [session_locks.setdefault(sk, threading.Lock()) for sk in sess_keys]
                for sk in sess_keys:
                    session_lock_refs[sk] = session_lock_refs.get(sk, 0) + 1
            for lock in locks:
                lock.acquire()
            return locks

        def _enter_turn(sk: str) -> None:
            nonlocal peak_parallel_sessions, max_intra_concurrency, intra_violations
            with audit_lock:
                cur = active_per_session.get(sk, 0) + 1
                active_per_session[sk] = cur
                if cur > 1:
                    intra_violations += 1
                if cur > max_intra_concurrency:
                    max_intra_concurrency = cur
                active_sessions.add(sk)
                if len(active_sessions) > peak_parallel_sessions:
                    peak_parallel_sessions = len(active_sessions)
                messages_per_session[sk] = messages_per_session.get(sk, 0) + 1

        def _leave_turn(sk: str) -> None:
            with audit_lock:
                cur = active_per_session.get(sk, 1) - 1
                if cur <= 0:
                    active_per_session.pop(sk, None)
                    active_sessions.discard(sk)
                else:
                    active_per_session[sk] = cur

        def _state_for_engine(prev_state: dict) -> dict:
            # 资金 Kafka 编号账本只在跑批侧传递，不送进 Dify / 本地 DSL
            if isinstance(prev_state, dict) and '_repo_mq_ledger' in prev_state:
                return {k: v for k, v in prev_state.items() if k != '_repo_mq_ledger'}
            return prev_state

        from huaxia.es_sync_fuzzy import business_es_override
        mq_fuzzy_service = None
        if effective_mode in ('dify', 'local'):
            reader = business_es_override(os.environ, tester=True)
            mq_fuzzy_service = reader if reader is not None else build_local_fuzzy_fn()
        if mq_fuzzy_service is not None:
            resources.callback(_close_quietly, mq_fuzzy_service)
        quota_exhausted_event = threading.Event()
        quota_error_detail: list[str] = []
        quota_lock = threading.Lock()

        def _trigger_quota_abort(exc: Exception, *, case_id: str, turn_idx: int, total_turns: int, message_id: str) -> None:
            with quota_lock:
                if not quota_error_detail:
                    quota_error_detail.append(f'{type(exc).__name__}: {str(exc)[:240]}')
                quota_exhausted_event.set()
            logger.error(
                'money_batch_quota_exhausted_abort | case=%s (%d/%d) msg=%s code=%s',
                case_id,
                turn_idx,
                total_turns,
                message_id,
                DIFY_QUOTA_EXHAUSTED,
            )

        def _attach_mq(result: dict, message: dict, prev_state: dict, ev: dict) -> None:
            # 每会话已由 session_locks 保证串行且 EsFuzzyService 线程安全，移除全局 mq_lock 释放跨会话并行度
            try:
                authoritative = ev.get('workflow_authoritative', False)
                eff_deal_rule = str(message.get('deal_condition_rule') or deal_rule or '').strip() or None
                ev['repo_mq_count'] = attach_runtime_repo_mq(
                    result, message, prev_state, None if authoritative else mq_fuzzy_service,
                    workflow_authoritative=authoritative,
                    deal_condition_rule=eff_deal_rule,
                )
            except Exception as exc:  # noqa: BLE001
                ev['repo_mq_error'] = f'{type(exc).__name__}: {str(exc)[:240]}'
                logger.warning('repo_mq_build_failed | msg=%s err=%s', message.get('message_id'), ev['repo_mq_error'])

        def _invoke_single(message: dict, states: dict, histories: dict, source: dict):
            t0 = time.perf_counter()
            scope = _scope(message)
            input_day, before, history = _case_input(message, states, histories)
            before = before or {}

            def selected_scope(after):
                if input_day != scope[2]:
                    validate_workflow_identity(message, {}, after)
                    if state_peer_conflict(message, after):
                        raise ValueError('RESPONSE_SCOPE_MISMATCH')
                    if after.get('business_date', input_day) != input_day:
                        raise ValueError('RESPONSE_DATE_MISMATCH')
                    return (*scope[:2], input_day)
                day = money_write_day(message, before, after)
                return (*scope[:2], day)

            images = available_images(source)
            image_args = {'image_paths': images} if images else {}
            if effective_mode == 'dify' and dify_client is not None:
                hist_slice = history[-16:]
                master = workflow_candidates(mq_fuzzy_service, 'money_market', message, hist_slice)
                parse_kwargs = {'state': _state_for_engine(before), 'history': hist_slice}
                if master is not None:
                    parse_kwargs['master_data'] = master
                result, proof = dify_client.parse(message, **parse_kwargs, **image_args)
                validate_workflow_identity(message, result, result.get('state') or {})
                workflow_version.check(proof)
                is_blocked = result.get('processing_status') == 'security_blocked'
                effective = effective_ocr_message(message, result)
                if is_blocked:
                    result.pop('state', None)
                else:
                    scope = selected_scope(result.get('state'))
                    prev_state = states.get(scope, {})
                    # 老版接口可只返回询价快照，不据此补造业务行或成交。
                    # 声明宽表时必须同时提供关联列，不能将缺列解释为明确空结果。
                    if 'money_rows' in result or 'money_row_links' in result:
                        validate_money_workflow_rows(result)
                    elif (not isinstance(result.get('state'), dict)
                          or not isinstance(result.get('current_results'), list)
                          or not isinstance(result.get('business_rows', []), list)
                          or not all(isinstance(row, dict) for row in result.get('business_rows', []))):
                        raise ValueError('MONEY_WORKFLOW_RESULT_INVALID')
                    if (effective is not message and mq_fuzzy_service is not None
                            and not getattr(mq_fuzzy_service, 'business_disabled', False)
                            and not money_effect_blocked(result)):
                        flags = result.get('review_flags') or []
                        prev_deals_snap = deepcopy(prev_state.get('deals') or []) if isinstance(prev_state, dict) else []
                        prev_deal_seq_snap = int(prev_state.get('deal_seq') or 0) if isinstance(prev_state, dict) else 0
                        eff_deal_rule = str(
                            effective.get('deal_condition_rule') or message.get('deal_condition_rule') or deal_rule or ''
                        ).strip() or None
                        result, resolved = enrich_authoritative_ocr_result(
                            result, message=effective, fuzzy_service=mq_fuzzy_service,
                            previous_collaterals=prev_state.get('collateral_records'),
                            prev_deals=prev_deals_snap,
                            prev_deal_seq=prev_deal_seq_snap,
                            deal_condition_rule=eff_deal_rule,
                        )
                        complete_ocr_rows(result, resolved, previous_flags=flags)
                        retain_batch_bond_lookup(result, resolved)
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                used_llm_flag = (
                    proof.get('used_llm')
                    if isinstance(proof, dict) and proof.get('used_llm') is not None
                    else workflow_used_model(result, proof)
                )
                p_trace = {'fast_path': not bool(used_llm_flag)}
                ev = {
                    'workflow_run_id': proof.get('workflow_run_id'),
                    'workflow_id': proof.get('workflow_id'),
                    'used_llm': bool(used_llm_flag),
                    'total_tokens': proof.get('total_tokens'),
                    'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                    'elapsed_ms': elapsed_ms,
                    'attempts': proof.get('attempts', []),
                    'parser_trace': p_trace,
                    'workflow_authoritative': True,
                    'review_flags': list(result.get('review_flags') or []),
                    'business_rows': [] if is_blocked else list(result.get('business_rows') or []),
                }
                if images:
                    ev['images'] = [{k: item[k] for k in ('sha256', 'bytes', 'resized') if k in item}
                                    for item in proof.get('images') or []]
                if not is_blocked:
                    _attach_mq(result, effective, prev_state, ev)
                return result, ev, scope
            if effective_mode == 'repo_parser' and repo_driver is not None:
                local_states = {key[2]: value for key, value in states.items() if key[:2] == scope[:2]}
                rp_resp = repo_driver.parse(message, repo_parser_state(before, local_states), history[-16:], **image_args)
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                res = dict(rp_resp.result)
                validate_workflow_identity(message, res, res.get('state') or {})
                response_state = getattr(rp_resp, 'state', None)
                validate_workflow_identity(message, res, response_state or {})
                is_blocked = res.get('processing_status') == 'security_blocked'
                if is_blocked:
                    res.pop('state', None)
                elif response_state is not None:
                    res['state'] = response_state
                if not is_blocked:
                    scope = selected_scope(res.get('state'))
                    retain_batch_bond_lookup(res, getattr(rp_resp, 'es_resolved', None))
                trace = dict(rp_resp.parser_trace or {'fast_path': True})
                r_flags = [f if isinstance(f, dict) else f.to_dict() for f in (rp_resp.review_flags or [])]
                ev = {
                    'workflow_run_id': f'repo-parser-{hashlib.sha1(message["message_id"].encode()).hexdigest()[:16]}',
                    'workflow_id': f"repo-parser:{trace.get('driver') or 'embedded'}:{trace.get('rule_version') or 'repo-rules-2.0'}",
                    'dify_elapsed_seconds': round(elapsed_ms / 1000.0, 4),
                    'elapsed_ms': elapsed_ms,
                    'attempts': [{'attempt': 1, 'status': 'succeeded'}],
                    'parser_trace': trace,
                    'review_flags': r_flags,
                    'business_rows': [] if is_blocked else list(rp_resp.business_rows or []),
                }
                return res, ev, scope
            assert local_executor is not None
            res, engine_tag = local_executor.execute_money_market(message, _state_for_engine(before), history[-16:])
            is_blocked = res.get('processing_status') == 'security_blocked'
            if is_blocked:
                res.pop('state', None)
            else:
                scope = selected_scope(res.get('state'))
                prev_state = states.get(scope, {})
            if not is_blocked and not res.get('deals_synced'):
                eff_deal_rule = str(message.get('deal_condition_rule') or deal_rule or '').strip() or None
                sync_repo_deals(
                    res['state'], res, message,
                    prev_deals=prev_state.get('deals') or [],
                    prev_deal_seq=prev_state.get('deal_seq') or 0,
                    deal_condition_rule=eff_deal_rule,
                )
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            ev = {
                'workflow_run_id': f'local-{hashlib.sha1(message["message_id"].encode()).hexdigest()[:16]}',
                'workflow_id': engine_tag,
                'dify_elapsed_seconds': round(elapsed_ms / 1000.0, 4),
                'elapsed_ms': elapsed_ms,
                'attempts': [{'attempt': 1, 'status': 'succeeded'}],
                'parser_trace': {'fast_path': True},
                'review_flags': [],
                'business_rows': [] if is_blocked else build_repo_business_rows(res, message=message, parser_trace={'fast_path': True}),
            }
            if not is_blocked:
                _attach_mq(res, message, prev_state, ev)
            return res, ev, scope

        runs_path = output_dir / 'runs.jsonl'
        partial_runs_path = output_dir / 'runs.partial.jsonl'
        partial_lock = threading.Lock()
        configured_wf_id = (dify_workflow_id or os.environ.get('DIFY_MONEY_WORKFLOW_ID') or '').strip() or None
        app_wf_id = str(dify_app_info.get('workflow_id') or '').strip() or None
        workflow_version = BatchWorkflowVersion(configured_wf_id, app_wf_id)
        profile = (build_identity_profile_from_env(os.environ, production_default_masks=True)
                   if any(k.startswith('OWN_') and v.strip() for k, v in os.environ.items()) else None)
        deal_rule = validate_deal_condition_rule(os.environ.get('REPO_DEAL_CONDITION_RULE'))
        options_digest = digest({
            'schema_version': 3, 'mode': effective_mode, 'dsl': dsl_sha256, 'contract': contract,
            'profile': profile, 'deal_rule': deal_rule,
            'business_source': digest({k: os.environ.get(k, '') for k in (
                'BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX', 'BUSINESS_ES_API_KEY',
                'BUSINESS_ES_TIMEOUT_SECONDS', 'BUSINESS_ES_CA_FILE', 'MASTER_DATA_SOURCE_MODE',
                'ES_SYNC_DIR', 'SYNC_DATA_DIR', 'ES_BASE_URL', 'ES_INDEX', 'ES_API_KEY',
            )}),
            'app_binding': resolved_key if effective_mode == 'dify' else None,
            'url': resolved_url if effective_mode == 'dify' else None,
            'driver': parser_identity(repo_driver), 'workflow_name': resolved_wf_name,
            'strict_workflow_name': strict_wf, 'app_name': dify_app_info.get('name'),
            'app_id': dify_app_info.get('id'), 'workflow_id': app_wf_id,
            'configured_workflow_id': configured_wf_id,
        })
        generation = uuid.uuid4().hex
        case_digests, case_sizes, case_locations, inputs = {}, {}, {}, {}
        repo_finals = []
        input_digests = {}
        for suite, path, field in (('repo_context', ctx_file, 'messages'), ('collateral_context', col_file, 'steps')):
            if suite == 'collateral_context' and (skip_collateral or not path.is_file()):
                continue
            fp = inputs[suite] = resources.enter_context(path.open('rb'))
            idx = 0
            while not limit or limit < 0 or idx < limit:
                offset = fp.tell()
                raw = fp.readline()
                if not raw:
                    break
                if not raw.strip():
                    continue
                idx += 1
                case = json.loads(raw)
                if not case[field]:
                    raise ValueError('EMPTY_MONEY_CASE')
                key = (suite, idx)
                case_locations[key] = (offset, len(raw))
                case_digests[key] = digest([suite, idx, options_digest, case])
                case_sizes[key] = len(case[field])
                if resume:
                    for turn, item in enumerate(case[field], 1):
                        msg = item if suite == 'repo_context' else item['input']
                        input_digests[key, turn] = digest(_core_message(msg, profile=profile, deal_rule=deal_rule))
                if suite == 'repo_context':
                    repo_finals.append(case.get('expected_final') if case.get('expectation_available') else None)
        repo_final_total = len(repo_finals)
        col_cases_total = len(case_digests) - repo_final_total
        provisional = effective_mode == 'dify' and not workflow_version.workflow_id
        slots = _load_saved_money_turns(
            output_dir, case_digests, case_sizes, input_digests, effective_mode, (configured_wf_id, app_wf_id),
            provisional=provisional,
        ) if resume else {}
        input_digests.clear()
        candidates = workflow_version.defer(slots, len(case_digests)) if provisional else {}
        if not resume:
            partial_runs_path.unlink(missing_ok=True)
        partial_fp = resources.enter_context(partial_runs_path.open('a+b'))
        prepare_append(partial_fp)

        def _append_partial_turn(row: dict, idx: int, offsets: list) -> None:
            meta = _money_checkpoint(row, generation, idx, case_digests[row['suite'], idx])
            with partial_lock:
                location = append_row_fn(partial_fp, {**row, '_checkpoint': meta})
            offsets.append((location, meta['record_digest']))

        def _release_case_locks(sess_keys: list[str], locks: list[threading.Lock]) -> None:
            for lk in reversed(locks):
                lk.release()
            with audit_lock:
                for sk in sess_keys:
                    rem = session_lock_refs.get(sk, 1) - 1
                    if rem <= 0:
                        session_lock_refs.pop(sk, None)
                        session_locks.pop(sk, None)
                    else:
                        session_lock_refs[sk] = rem

        def _execute_repo_case(idx: int, case: dict) -> list:
            sess_keys = sorted({f"repo::{case['case_id']}::{m['source_account_id']}-{m['conversation_id']}" for m in case['messages']})
            locks = _acquire_case_locks(sess_keys)
            states: dict[tuple[str, str, str], dict] = {}
            views: dict[tuple[str, str, str], list[dict]] = {}
            histories: dict[tuple[str, str, str], list[dict]] = {}
            try:
                checkpoints = {cp['after_message_id']: cp['expected'] for cp in case['checkpoints']}
                offsets = []
                blocked = False

                for turn_idx, src_msg in enumerate(case['messages'], 1):
                    if quota_exhausted_event.is_set():
                        raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED)
                    msg = _core_message(src_msg, profile=profile, deal_rule=deal_rule)
                    sc = _scope(msg)
                    sk = f"repo::{case['case_id']}::{msg['source_account_id']}-{msg['conversation_id']}"
                    _enter_turn(sk)
                    turn_public: dict = {}
                    try:
                        if blocked:
                            execution = 'blocked_after_failed_message'
                            ev = {'workflow_run_id': None, 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': []}
                            err_detail = 'BLOCKED_AFTER_PREVIOUS_ERROR'
                        else:
                            res, ev, sc = _invoke_single(msg, states, histories, src_msg)
                            execution = 'succeeded'
                            err_detail = None
                            is_sec_blocked = res.get('processing_status') == 'security_blocked'
                            next_state = res.pop('state', None)
                            if is_sec_blocked:
                                # 被拦截消息仅保留审计状态，不覆盖会话状态/有效业务视图，也不进入后续历史
                                next_state = None
                                turn_public = _security_blocked_audit_result(res, msg, include_collateral=False)
                            else:
                                if not rejected_reference(res):
                                    if isinstance(next_state, dict):
                                        states[sc] = next_state
                                    views[sc] = deepcopy(res.get('current_results', []))
                                    _remember_message(msg, sc, histories)
                                turn_public = res
                            del res, next_state
                    except Exception as exc:
                        if is_dify_quota_exhausted(exc):
                            _trigger_quota_abort(
                                exc,
                                case_id=case['case_id'],
                                turn_idx=turn_idx,
                                total_turns=len(case['messages']),
                                message_id=msg['message_id'],
                            )
                            raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED) from exc
                        blocked = True
                        execution = 'failed'
                        turn_public = {}
                        ev = {'workflow_run_id': getattr(exc, 'run_id', None), 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': getattr(exc, 'attempts', [])}
                        err_detail = f'{type(exc).__name__}: {str(exc)[:240]}'
                    finally:
                        _leave_turn(sk)

                    actual_all = deepcopy([item for cur in views.values() for item in cur])
                    expected_cp = checkpoints.get(msg['message_id']) if case.get('expectation_available') else None
                    comp = _compare_records(expected_cp, actual_all)
                    if execution != 'succeeded':
                        comp['full_match'] = False
                        comp['reason'] = err_detail or 'EXECUTION_FAILED'

                    _append_partial_turn({
                        'suite': 'repo_context',
                        'case_id': case['case_id'],
                        'turn_index': turn_idx,
                        'total_turns': len(case['messages']),
                        'session_key': sk,
                        'scope': '|'.join(sc),
                        'message': msg,
                        'execution': execution,
                        'error': err_detail,
                        'evidence': ev,
                        'result': turn_public,
                        'expected': expected_cp,
                        'actual': actual_all,
                        'comparison': comp,
                        'gold_image_gap': bool(src_msg.get('contains_image_placeholder') and not src_msg.get('image_available')),
                    }, idx, offsets)
                    logger.info(
                        'repo_turn_done | case=%s (%d/%d) msg=%s status=%s match=%s elapsed_ms=%.1f run_id=%s',
                        case['case_id'],
                        turn_idx,
                        len(case['messages']),
                        msg['message_id'],
                        execution,
                        comp['full_match'],
                        ev.get('elapsed_ms') or 0.0,
                        ev.get('workflow_run_id'),
                    )

                return offsets
            finally:
                states.clear()
                views.clear()
                histories.clear()
                _release_case_locks(sess_keys, locks)

        def _execute_collateral_case(idx: int, case: dict) -> list:
            sess_keys = sorted({f"collateral::{case['case_id']}::{s['input']['source_account_id']}-{s['input']['conversation_id']}" for s in case['steps']})
            locks = _acquire_case_locks(sess_keys)
            states: dict[tuple[str, str, str], dict] = {}
            histories: dict[tuple[str, str, str], list[dict]] = {}
            previous_records_by_scope: dict[tuple[str, str, str], list[dict]] = {}
            try:
                known_ids: set[str] = set()
                offsets = []
                blocked = False

                for step_idx, step in enumerate(case['steps'], 1):
                    if quota_exhausted_event.is_set():
                        raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED)
                    msg = _core_message(step['input'], profile=profile, deal_rule=deal_rule)
                    sc = _scope(msg)
                    sk = f"collateral::{case['case_id']}::{msg['source_account_id']}-{msg['conversation_id']}"
                    known_ids.add(msg['message_id'])
                    _enter_turn(sk)
                    try:
                        if blocked:
                            execution = 'blocked_after_failed_message'
                            err_detail = 'BLOCKED_AFTER_PREVIOUS_ERROR'
                            public = {}
                            ev = {'workflow_run_id': None, 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': []}
                            passed = False
                            mismatches = ['BLOCKED_AFTER_PREVIOUS_ERROR']
                        else:
                            res, ev, sc = _invoke_single(msg, states, histories, step['input'])
                            execution = 'succeeded'
                            err_detail = None
                            is_sec_blocked = res.get('processing_status') == 'security_blocked'
                            next_state = res.pop('state', None)
                            if is_sec_blocked:
                                # 被拦截消息仅保留审计状态，不覆盖会话状态/最近有效验券视图，也不进入后续历史
                                next_state = None
                                public = _security_blocked_audit_result(res, msg, include_collateral=True)
                                passed, mismatches = _score_collateral_step(
                                    step,
                                    public,
                                    previous_records_by_scope.get(sc, []),
                                    known_ids,
                                    contract,
                                )
                            else:
                                if not rejected_reference(res):
                                    if isinstance(next_state, dict):
                                        states[sc] = next_state
                                    _remember_message(msg, sc, histories)
                                public = res
                                passed, mismatches = _score_collateral_step(
                                    step,
                                    public,
                                    previous_records_by_scope.get(sc, []),
                                    known_ids,
                                    contract,
                                )
                                if not rejected_reference(res):
                                    previous_records_by_scope[sc] = deepcopy(public.get('collateral_results', []))
                            del res, next_state
                    except Exception as exc:
                        if is_dify_quota_exhausted(exc):
                            _trigger_quota_abort(
                                exc,
                                case_id=case['case_id'],
                                turn_idx=step_idx,
                                total_turns=len(case['steps']),
                                message_id=msg['message_id'],
                            )
                            raise _BatchQuotaExhausted(DIFY_QUOTA_EXHAUSTED) from exc
                        blocked = True
                        execution = 'failed'
                        public = {}
                        ev = {'workflow_run_id': getattr(exc, 'run_id', None), 'workflow_id': None, 'elapsed_ms': 0.0, 'attempts': getattr(exc, 'attempts', [])}
                        err_detail = f'{type(exc).__name__}: {str(exc)[:240]}'
                        passed = False
                        mismatches = [err_detail]
                    finally:
                        _leave_turn(sk)

                    _append_partial_turn({
                        'suite': 'collateral_context',
                        'case_id': case['case_id'],
                        'title': case.get('title', ''),
                        'turn_index': step_idx,
                        'total_turns': len(case['steps']),
                        'session_key': sk,
                        'scope': '|'.join(sc),
                        'message': msg,
                        'execution': execution,
                        'error': err_detail,
                        'evidence': ev,
                        'result': public,
                        'passed': passed,
                        'mismatches': mismatches,
                    }, idx, offsets)
                    logger.info(
                        'collateral_turn_done | case=%s (%d/%d) msg=%s status=%s passed=%s elapsed_ms=%.1f run_id=%s',
                        case['case_id'],
                        step_idx,
                        len(case['steps']),
                        msg['message_id'],
                        execution,
                        passed,
                        ev.get('elapsed_ms') or 0.0,
                        ev.get('workflow_run_id'),
                    )
                return offsets
            finally:
                states.clear()
                histories.clear()
                previous_records_by_scope.clear()
                _release_case_locks(sess_keys, locks)

        def _read_case(key):
            case = read_row(inputs[key[0]], case_locations[key])
            if digest([*key, options_digest, case]) != case_digests[key]:
                raise ValueError('MONEY_BATCH_INPUT_CHANGED')
            return case

        wall_t0 = time.perf_counter()
        first_pending = None
        if candidates:
            first_pending = next(k for k in case_digests if k not in candidates)
            execute = _execute_repo_case if first_pending[0] == 'repo_context' else _execute_collateral_case
            try:
                offsets = execute(first_pending[1], _read_case(first_pending))
            except _BatchQuotaExhausted:
                offsets = None
                first_pending = None
            else:
                if workflow_version.confirms(candidates):
                    slots.update(candidates)
                candidates.clear()
        resumed_cases_count = len(slots)
        resumed_turns_count = sum(len(slot['offsets']) for slot in slots.values())
        if first_pending is not None:
            slots[first_pending] = dict(generation=generation, partial=True, offsets=offsets)
        max_in_flight = max(1, max_workers * 2)
        tasks = (k for k in case_digests if k != first_pending)
        if not quota_exhausted_event.is_set():
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                in_flight: dict = {}
                try:
                    while True:
                        while len(in_flight) < max_in_flight and not quota_exhausted_event.is_set():
                            key = next(tasks, None)
                            if key is None:
                                break
                            suite, idx = key
                            case = _read_case(key)
                            fn = _execute_repo_case if suite == 'repo_context' else _execute_collateral_case
                            if key in slots:
                                msgs = case['messages'] if suite == 'repo_context' else (st['input'] for st in case['steps'])
                                prefix = 'repo' if suite == 'repo_context' else 'collateral'
                                with audit_lock:
                                    for msg in msgs:
                                        sk = f"{prefix}::{case['case_id']}::{msg['source_account_id']}-{msg['conversation_id']}"
                                        messages_per_session[sk] = messages_per_session.get(sk, 0) + 1
                                continue
                            in_flight[pool.submit(fn, idx, case)] = key
                        if not in_flight:
                            break
                        done, _ = futures_wait(in_flight, return_when=FIRST_COMPLETED)
                        for fut in done:
                            key = in_flight.pop(fut)
                            if fut.cancelled():
                                continue
                            try:
                                case_offsets = fut.result()
                            except _BatchQuotaExhausted:
                                for pending_fut in in_flight:
                                    pending_fut.cancel()
                                continue
                            slots[key] = dict(generation=generation, partial=True, offsets=case_offsets)
                        if quota_exhausted_event.is_set():
                            for pending_fut in in_flight:
                                pending_fut.cancel()
                except BaseException:
                    for fut in in_flight:
                        fut.cancel()
                    raise
    finally:
        resources.close()
        repo_driver = None
    wall_elapsed_s = round(time.perf_counter() - wall_t0, 3)

    if quota_exhausted_event.is_set():
        total_cases_all = len(case_digests)
        completed_cases_cnt = len(slots)
        total_msgs_all = sum(case_sizes.values())
        completed_msgs_cnt = sum(len(slot['offsets']) for slot in slots.values())
        summary = {
            'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            'status': 'aborted_quota_exhausted',
            'aborted': True,
            'quota_exhausted': True,
            'abort_reason': DIFY_QUOTA_EXHAUSTED,
            'error': quota_error_detail[0] if quota_error_detail else DIFY_QUOTA_EXHAUSTED,
            'execution_mode': effective_mode,
            'dify_base_url': resolved_url if effective_mode == 'dify' else None,
            'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
            'workflow_id': workflow_version.workflow_id if effective_mode == 'dify' else None,
            'workflow_sha256': dsl_sha256,
            'total_cases': total_cases_all,
            'completed_cases': completed_cases_cnt,
            'remaining_cases': max(0, total_cases_all - completed_cases_cnt),
            'total_messages': total_msgs_all,
            'succeeded_messages': completed_msgs_cnt,
            'failed_messages': 1,
            'resumed_cases': resumed_cases_count,
            'resumed_messages': resumed_turns_count,
            'wall_elapsed_seconds': wall_elapsed_s,
            'resume_hint': '--resume',
        }
        (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
        logger.error(
            'money_batch_aborted_quota_exhausted | completed_cases=%d/%d completed_msgs=%d/%d reason=%s',
            completed_cases_cnt,
            total_cases_all,
            completed_msgs_cnt,
            total_msgs_all,
            DIFY_QUOTA_EXHAUSTED,
        )
        return summary

    publish_turns_fn = _facade_attr('_publish_money_turns', _publish_money_turns)
    col_start = publish_turns_fn(output_dir, slots, case_digests, case_sizes)
    repo_count = sum(size for (suite, _), size in case_sizes.items() if suite == 'repo_context')
    col_count = sum(case_sizes.values()) - repo_count
    slots.clear()
    case_locations.clear()
    case_sizes.clear()
    case_digests.clear()
    repo_turns = _MoneyTurns(runs_path, 0, repo_count)
    col_turns = _MoneyTurns(runs_path, col_start, col_count)
    all_turns = _MoneyTurns(runs_path, 0, repo_count + col_count)

    return _export_money_reports(
        output_dir=output_dir,
        runs_path=runs_path,
        dsl_path=dsl_path,
        dsl_sha256=dsl_sha256,
        effective_mode=effective_mode,
        resolved_url=resolved_url,
        dify_app_info=dify_app_info,
        workflow_version=workflow_version,
        max_workers=max_workers,
        wall_elapsed_s=wall_elapsed_s,
        peak_parallel_sessions=peak_parallel_sessions,
        max_intra_concurrency=max_intra_concurrency,
        intra_violations=intra_violations,
        messages_per_session=messages_per_session,
        resumed_cases_count=resumed_cases_count,
        resumed_turns_count=resumed_turns_count,
        repo_finals=repo_finals,
        repo_final_total=repo_final_total,
        col_cases_total=col_cases_total,
        repo_turns=repo_turns,
        col_turns=col_turns,
        all_turns=all_turns,
        _report_rows=_report_rows,
        logger=logger,
    )
