"""现券跑批会话并行调度器与 run_batch 主执行引擎。"""
from __future__ import annotations

from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, Future, wait as futures_wait
import contextlib
import hashlib
import json
import logging
import os
from pathlib import Path
import threading
import time
import uuid

from huaxia.bond_parser import build_bond_parser_driver
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder, reported_quotes
from huaxia.bond_parser.pipeline import _overlay_es_onto_workflow_rows, parse_spot_workflow
from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyRunError, is_dify_quota_exhausted
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.session_dispatcher import (
    SessionParallelDispatcher,
    bind_session_scope,
    derive_session_key,
    make_spot_bond_step_handler,
)
from huaxia.terminal_messages import history_message
from huaxia.workflow_candidates import effective_ocr_message
from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import (
    BatchWorkflowVersion,
    append_row,
    digest,
    exclusive_batch_output,
    prepare_append,
)
from scripts.build_and_test_multi_quote_single_reply import build_cases as build_mq_cases, evaluate_cases as evaluate_mq_cases
from scripts.export_spot_business_excel import (
    SpotBatchClient,
    batch_identity_profile,
    make_fuzzy_service,
    read_batch_corpus,
    run_batch_corpus,
)
from scripts.spot_batch import _facade_attr
from scripts.spot_batch.checkpoint import (
    _RESUME_PARTIAL_FILENAME,
    _RESUME_STATE_FILENAME,
    _SPOT_CHECKPOINT_SCHEMA_VERSION,
    _extract_projection_state,
    _load_saved_spot_checkpoints,
    _spot_message_input_digest,
    _spot_options_digest,
    _spot_wire_message,
)
from scripts.spot_batch.client import (
    ROOT,
    SpotBondDifyClient,
    _close_quietly,
    _compile_dify_pre_node,
    _setup_batch_logger,
)
from scripts.spot_batch.excel_export import _export_spot_workbooks
from scripts.spot_batch.reporting import (
    _build_final_summary,
    _build_quota_abort_summary,
    _build_summary_rows,
    _project_runs_and_collect_rows,
)


def run_spot_bond_sessions(
    messages: list[dict],
    *,
    max_workers: int = 8,
    dsl_pre_fn=None,
    dify_client=None,
    step_handler=None,
    master_data_json: str = '[]',
    session_key_fn=None,
    on_step_done=None,
    halt_session_on_error: bool = False,
    retain_state_json: bool = False,
    on_session_done=None,
    collect_outputs: bool = True,
    stop_event: threading.Event | None = None,
) -> tuple[list[dict], dict]:
    """有界提交与消费的现券会话并行调度器：跨会话并行、同会话串行、不留存逐轮大状态并在会话结束时立即淘汰。"""
    if not messages:
        return [], {
            'max_workers': max_workers,
            'total_sessions': 0,
            'total_messages': 0,
            'evicted_sessions': 0,
            'peak_parallel_sessions': 0,
            'max_intra_session_concurrency': 0,
            'intra_session_violations': 0,
            'failed_messages': 0,
            'blocked_messages': 0,
            'faulted_sessions': {},
            'messages_per_session': {},
            'execution_order_per_session': {},
        }

    handler = step_handler or make_spot_bond_step_handler(
        dsl_pre_fn=dsl_pre_fn,
        dify_client=dify_client,
        master_data_json=master_data_json,
    )
    key_fn = session_key_fn or derive_session_key

    session_queues: dict[str, deque[tuple[int, dict]]] = {}
    total_per_session: dict[str, int] = {}
    scopes = {}
    for idx, msg in enumerate(messages):
        skey = key_fn(msg)
        bind_session_scope(scopes, skey, msg)
        q = session_queues.get(skey)
        if q is None:
            q = deque()
            session_queues[skey] = q
            total_per_session[skey] = 0
        q.append((idx, msg))
        total_per_session[skey] += 1

    pending_sessions = deque(session_queues.keys())
    outputs: list[dict | None] = [None] * len(messages) if collect_outputs else []
    faulted_sessions: dict[str, str] = {}
    pending_evict: set[str] = set()
    max_active_sessions = max(1, int(max_workers) * 2)

    dispatcher_cls = _facade_attr('SessionParallelDispatcher', SessionParallelDispatcher)
    with dispatcher_cls(
        handler,
        max_workers=max_workers,
        on_step_done=on_step_done,
        halt_session_on_error=halt_session_on_error,
        retain_state_json=retain_state_json,
    ) as dispatcher:
        in_flight: dict[Future, tuple[int, str]] = {}

        def _submit_next(skey: str) -> None:
            orig_idx, msg = session_queues[skey].popleft()
            fut = dispatcher.submit(msg, session_key=skey)
            in_flight[fut] = (orig_idx, skey)

        def _try_evict(skey: str, *, wait_briefly: bool = False) -> bool:
            if dispatcher.evict_session(skey):
                return True
            if wait_briefly:
                for _ in range(100):
                    time.sleep(0.0005)
                    if dispatcher.evict_session(skey):
                        return True
            return False

        while pending_sessions and len(in_flight) < max_active_sessions and not (stop_event is not None and stop_event.is_set()):
            _submit_next(pending_sessions.popleft())

        quota_aborted = bool(stop_event is not None and stop_event.is_set())
        try:
            while in_flight:
                done, _ = futures_wait(in_flight, return_when=FIRST_COMPLETED)
                for fut in done:
                    orig_idx, skey = in_flight.pop(fut)
                    if fut.cancelled():
                        continue
                    step_payload = fut.result()
                    if collect_outputs:
                        outputs[orig_idx] = step_payload
                    if step_payload.get('execution') == 'failed':
                        err_msg = step_payload.get('error') or 'FAILED'
                        faulted_sessions[skey] = err_msg
                        if DIFY_QUOTA_EXHAUSTED in str(err_msg):
                            quota_aborted = True
                            if stop_event is not None:
                                stop_event.set()
                    if stop_event is not None and stop_event.is_set():
                        quota_aborted = True
                    if quota_aborted:
                        continue
                    if session_queues[skey]:
                        _submit_next(skey)
                    else:
                        session_queues.pop(skey, None)
                        if on_session_done is not None:
                            on_session_done(skey)
                        if not _try_evict(skey, wait_briefly=False):
                            pending_evict.add(skey)
                        if pending_sessions:
                            _submit_next(pending_sessions.popleft())
                if quota_aborted:
                    for pending_fut in in_flight:
                        pending_fut.cancel()
                    break
                if pending_evict:
                    for ev_key in list(pending_evict):
                        if _try_evict(ev_key, wait_briefly=False):
                            pending_evict.discard(ev_key)
        except BaseException:
            for fut in in_flight:
                fut.cancel()
            raise

        for ev_key in list(pending_evict):
            if _try_evict(ev_key, wait_briefly=True):
                pending_evict.discard(ev_key)

        report = dispatcher.stats()
        report['messages_per_session'] = dict(total_per_session)
        if faulted_sessions:
            merged_faults = dict(report.get('faulted_sessions') or {})
            merged_faults.update(faulted_sessions)
            report['faulted_sessions'] = merged_faults
        if quota_aborted:
            report['quota_exhausted'] = True
            report['abort_reason'] = DIFY_QUOTA_EXHAUSTED

    return [o for o in outputs if o is not None], report


def _apply_ocr_es_overlay(message: dict, eff_msg: dict, res: dict, es_fuzzy_svc) -> None:
    """OCR 轮次在 ES 启用时回填业务行实体并清除已核实的 BOND_IDENTITY_UNRESOLVED 标记。"""
    try:
        es_resolved = es_fuzzy_svc.resolve_corpus_entities('spot_bond', eff_msg, res)
        if isinstance(es_resolved, dict):
            res['es_entity_recognitions'] = {
                k: v for k, v in es_resolved.items() if k not in ('bond_lookup', '_bond_id_cache')
            }
            if isinstance(res.get('business_rows'), list) and res['business_rows']:
                from huaxia.bond_identity import bound_bond_entity

                prev_rows = res['business_rows']
                old_review_flags = list(res.get('review_flags') or [])
                overlaid = _overlay_es_onto_workflow_rows(
                    prev_rows,
                    es_resolved=es_resolved,
                    review_flags=old_review_flags,
                    trace={},
                    fuzzy_service=es_fuzzy_svc,
                    state=res.get('state') if isinstance(res.get('state'), dict) else None,
                )
                bond_lookup = es_resolved.get('bond_lookup') if isinstance(es_resolved.get('bond_lookup'), dict) else {}
                new_bond_risk_refs = {
                    str(rf.get('target_ref') or '').strip()
                    for rf in (es_resolved.get('risk_flags') or [])
                    if isinstance(rf, dict)
                    and rf.get('code') in ('BOND_IDENTITY_UNRESOLVED', 'BOND_IDENTITY_CONFLICT', 'BOND_MULTIPLE_MATCHES')
                }
                resolved_idx = set()
                resolved_refs = set()
                for idx, (prev_r, new_r) in enumerate(zip(prev_rows, overlaid)):
                    if not isinstance(prev_r, dict) or not isinstance(new_r, dict):
                        continue
                    prev_code = str(prev_r.get('bond_code') or '').strip()
                    new_code = str(new_r.get('bond_code') or '').strip()
                    row_refs = {
                        str(new_r.get(k) or '').strip()
                        for k in ('deal_id', 'inquiry_id', 'quote_id')
                        if new_r.get(k)
                    }
                    if not new_code or (row_refs and (row_refs & new_bond_risk_refs)):
                        continue
                    matched_now = (new_code != prev_code) or bool(bond_lookup and bound_bond_entity(new_r, bond_lookup))
                    if not matched_now:
                        continue
                    resolved_idx.add(idx)
                    resolved_refs.update(row_refs)
                    stale_labels = {'BOND_IDENTITY_UNRESOLVED'}
                    for flag in old_review_flags:
                        if not isinstance(flag, dict):
                            continue
                        fcode = str(flag.get('code') or flag.get('flag') or '').strip()
                        if fcode != 'BOND_IDENTITY_UNRESOLVED':
                            continue
                        tref = str(flag.get('target_ref') or '').strip()
                        qref = str(flag.get('related_quote_id') or '').strip()
                        if (not tref and not qref) or tref in row_refs or qref in row_refs:
                            fld = str(flag.get('field') or '').strip()
                            if fld:
                                stale_labels.add(f'{fcode}({fld})')
                            reason = str(flag.get('reason') or '').strip()
                            if reason:
                                stale_labels.add(reason)
                    if 'risk_flags' in new_r or 'risk_flags_text' in new_r:
                        cur_flags = [
                            str(x) for x in (new_r.get('risk_flags') or [])
                            if x
                            and str(x) not in stale_labels
                            and not str(x).startswith('BOND_IDENTITY_UNRESOLVED(')
                        ]
                        new_r['risk_flags'] = cur_flags
                        new_r['risk_flags_text'] = ' / '.join(cur_flags)
                res['business_rows'] = overlaid
                if isinstance(res.get('review_flags'), list) and resolved_idx:
                    all_resolved = len(resolved_idx) == len(overlaid)
                    kept_flags = []
                    for flag in res['review_flags']:
                        if isinstance(flag, dict):
                            fcode = str(flag.get('code') or flag.get('flag') or '').strip()
                            if fcode == 'BOND_IDENTITY_UNRESOLVED':
                                tref = str(flag.get('target_ref') or '').strip()
                                qref = str(flag.get('related_quote_id') or '').strip()
                                if (
                                    (tref and tref in resolved_refs)
                                    or (qref and qref in resolved_refs)
                                    or (not tref and not qref and all_resolved)
                                ):
                                    continue
                        elif isinstance(flag, str):
                            sflag = flag.strip()
                            if all_resolved and (
                                sflag == 'BOND_IDENTITY_UNRESOLVED'
                                or sflag.startswith('BOND_IDENTITY_UNRESOLVED(')
                            ):
                                continue
                        kept_flags.append(flag)
                    res['review_flags'] = kept_flags
    except Exception as exc:  # noqa: BLE001 - OCR 后置 ES 回填异常不得打断已成功解析轮次
        logging.getLogger('scripts.run_spot_bond_batch').warning(
            '[SPOT_BATCH] ocr_es_overlay_failed mid=%s exception=%s',
            str(message.get('message_id') or ''),
            type(exc).__name__,
        )


@exclusive_batch_output
def run_batch(
    output_dir: Path,
    max_workers: int = 8,
    *,
    mode: str = 'dify',
    dify_base_url: str | None = None,
    dify_api_key: str | None = None,
    dify_workflow_name: str | None = None,
    dify_workflow_id: str | None = None,
    strict_workflow_name: bool = False,
    dify_timeout: int = 120,
    dsl_file: Path | None = None,
    messages_file: Path | None = None,
    sheet_filter: str | None = None,
    limit: int | None = None,
    run_multi_quote_eval: bool = True,
    resume: bool = False,
    _report_rows=None,
    batch_corpus_file: Path | None = None,
) -> dict:
    root_dir = _facade_attr('ROOT', ROOT)
    setup_logger_fn = _facade_attr('_setup_batch_logger', _setup_batch_logger)
    make_fuzzy_fn = _facade_attr('make_fuzzy_service', make_fuzzy_service)
    es_fuzzy_cls = _facade_attr('EsFuzzyService', EsFuzzyService)
    dify_client_cls = _facade_attr('SpotBondDifyClient', SpotBondDifyClient)
    build_driver_fn = _facade_attr('build_bond_parser_driver', build_bond_parser_driver)
    compile_pre_fn = _facade_attr('_compile_dify_pre_node', _compile_dify_pre_node)
    sheet_builder_cls = _facade_attr('SpotBusinessSheetBuilder', SpotBusinessSheetBuilder)
    append_row_fn = _facade_attr('append_row', append_row)
    extract_proj_fn = _facade_attr('_extract_projection_state', _extract_projection_state)
    run_sessions_fn = _facade_attr('run_spot_bond_sessions', run_spot_bond_sessions)

    env_dsl = (os.environ.get('DIFY_SPOT_BOND_DSL_PATH') or '').strip()
    raw_dsl = dsl_file or (Path(env_dsl) if env_dsl else (root_dir / 'dify/huaxia-spot-bond-context.yml'))
    dsl_path = raw_dsl if raw_dsl.is_absolute() else (root_dir / raw_dsl)
    messages_path = (messages_file or (root_dir / 'datasets/spot_bond/messages.jsonl')).resolve()
    source_xlsx = root_dir / 'datasets/spot_bond/现券语料验证场景.xlsx'
    if not source_xlsx.is_file() and (root_dir / 'datasets/spot_bond/spot_bond_validation_cases.xlsx').is_file():
        source_xlsx = root_dir / 'datasets/spot_bond/spot_bond_validation_cases.xlsx'
    use_english_output = (
        (os.environ.get('HUAXIA_ENGLISH_OUTPUT') or '').strip().lower() in ('1', 'true', 'yes')
        or source_xlsx.name == 'spot_bond_validation_cases.xlsx'
    )
    logger = setup_logger_fn(output_dir)

    resolved_url = (dify_base_url or os.environ.get('DIFY_SPOT_BOND_BASE_URL') or '').strip()
    resolved_key = (dify_api_key or os.environ.get('DIFY_SPOT_BOND_API_KEY') or '').strip()
    resolved_wf_name = (dify_workflow_name or os.environ.get('DIFY_SPOT_BOND_WORKFLOW_NAME') or '').strip() or None
    resolved_wf_id_arg = (dify_workflow_id or os.environ.get('DIFY_SPOT_BOND_WORKFLOW_ID') or '').strip() or None
    strict_wf = bool(strict_workflow_name or (os.environ.get('DIFY_STRICT_WORKFLOW_NAME') or '').strip().lower() in ('1', 'true', 'yes'))
    ca_file = os.environ.get('HTTP_CA_FILE', '').strip() or None

    raw_mode = str(mode or 'dify').strip().lower()
    if raw_mode in ('local', 'dsl'):
        raise ValueError('LOCAL_DSL_BATCH_FORBIDDEN: 现券跑批统一要求真实 Dify 工作流（--mode dify），禁止使用本地 DSL 模式')
    if raw_mode == 'auto':
        raw_mode = 'dify'
    if raw_mode not in ('dify', 'bond_parser'):
        raise ValueError(f'UNSUPPORTED_SPOT_BATCH_MODE:{raw_mode}')
    effective_mode = raw_mode
    if effective_mode == 'dify' and not (resolved_url and resolved_key):
        raise ValueError('DIFY_MODE_REQUIRES_URL_AND_KEY: 请传入 --dify-base-url 与 --dify-api-key，或在 spot-bond.env 中配置 DIFY_SPOT_BOND_BASE_URL 与 DIFY_SPOT_BOND_API_KEY（已禁止静默降级至本地 DSL）')

    dify_client = None
    dify_pre_main = None
    dify_app_info = None
    bond_driver = None
    bond_step_handler = None
    bp_histories: dict[str, list[dict]] | None = None
    bp_hist_lock: threading.Lock | None = None
    dify_hist_map: dict[str, list[dict]] | None = None
    dify_hist_lock: threading.Lock | None = None
    # 从创建 bond_driver / partial_fp 起即由 ExitStack 托管：分发前任何异常（读消息、NO_MESSAGES_SELECTED、
    # ES 初始化等）也必须关闭驱动与文件句柄；分发结束后立即释放，不拖到出表阶段。
    resources = contextlib.ExitStack()
    try:
        dsl_sha256 = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'
        es_fuzzy_svc = make_fuzzy_fn(output_dir, local_factory=es_fuzzy_cls)
        resources.callback(_close_quietly, es_fuzzy_svc)
        if effective_mode == 'dify':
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
            logger.info(
                'dify_118_connected | base_url=%s app_name=%r workers=%d timeout=%ds',
                resolved_url,
                dify_app_info.get('name'),
                max_workers,
                dify_timeout,
            )
        elif effective_mode == 'bond_parser':
            bond_driver = build_driver_fn(fuzzy_service=es_fuzzy_svc)
            resources.callback(_close_quietly, bond_driver)
            bp_histories = {}
            bp_hist_lock = threading.Lock()

            def _bond_parser_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
                conv_key = derive_session_key(message)
                assert bp_hist_lock is not None and bp_histories is not None
                with bp_hist_lock:
                    hist_slice = list(bp_histories.get(conv_key, ()))
                prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
                wire_msg, images = _spot_wire_message(message)
                drv_res = bond_driver.parse(wire_msg, prev_state, hist_slice, **({'image_paths': images} if images else {}))
                eng_out = drv_res.engine_out
                validate_workflow_identity(message, eng_out, eng_out.get('state') or {})
                is_blocked = eng_out.get('processing_status') == 'security_blocked'
                if is_blocked:
                    next_st = prev_state_json or '{}'
                else:
                    next_st = json.dumps(eng_out.get('state', {}), ensure_ascii=False, allow_nan=False)
                    with bp_hist_lock:
                        arr = bp_histories.setdefault(conv_key, [])
                        arr.append(history_message(wire_msg, legacy=True))
                        if len(arr) > 16:
                            del arr[:-16]
                clean_res = {k: v for k, v in eng_out.items() if k != 'state'}
                clean_res['_parser_meta'] = {
                    'parser_trace': drv_res.parser_trace,
                    'review_flags': drv_res.review_flags,
                }
                return clean_res, next_st

            bond_step_handler = _bond_parser_step
            logger.info('bond_parser_engine_ready | driver=%s workers=%d', getattr(bond_driver, 'mode', 'embedded'), max_workers)
        else:
            dify_pre_main, dsl_sha256 = compile_pre_fn(dsl_path)
            logger.info('local_dify_node_engine_ready | dsl=%s sha256=%s workers=%d', dsl_path.name, dsl_sha256[:16], max_workers)

        options_digest, configured_workflow_id, app_workflow_id = _spot_options_digest(
            effective_mode=effective_mode,
            resolved_url=resolved_url,
            resolved_wf_name=resolved_wf_name,
            strict_wf=strict_wf,
            dify_app_info=dify_app_info,
            explicit_workflow_id=resolved_wf_id_arg,
            driver=bond_driver,
            dsl_sha256=dsl_sha256,
        )

        workflow_version = BatchWorkflowVersion(configured_workflow_id, app_workflow_id)
        if effective_mode == 'dify':
            # /info 可能只含同名应用，连接凭据仅参与摘要计算。
            # 旧检查点可能包含宿主补过引用的前态，不能沿用到工作流直接返回业务行的批次。
            options_digest = digest([options_digest, resolved_key, 'spot_workflow_rows_v1'])

        messages = []
        profile = batch_identity_profile()
        with messages_path.open(encoding='utf-8') as fp:
            for line in fp:
                if not line.strip():
                    continue
                msg = json.loads(line)
                if sheet_filter and msg.get('source_sheet') != sheet_filter:
                    continue
                if profile and msg.get('identity_profile') is None:
                    msg['identity_profile'] = profile
                messages.append(msg)
                if limit and 0 < limit <= len(messages):
                    break
        if not messages:
            raise ValueError('NO_MESSAGES_SELECTED')

        scopes = {}
        for m in messages:
            bind_session_scope(scopes, derive_session_key(m), m)
        unique_sessions = len(scopes)
        del scopes
        logger.info(
            'batch_dispatch_start | mode=%s messages=%d sessions=%d workers=%d file=%s',
            effective_mode,
            len(messages),
            unique_sessions,
            max_workers,
            messages_path.name,
        )

        output_dir.mkdir(parents=True, exist_ok=True)
        runs_path = output_dir / 'runs.jsonl'
        partial_runs_path = output_dir / 'runs.partial.jsonl'
        resume_state_path = output_dir / _RESUME_STATE_FILENAME
        resume_partial_path = output_dir / _RESUME_PARTIAL_FILENAME
        partial_lock = threading.Lock()

        if not resume:
            partial_runs_path.unlink(missing_ok=True)
            resume_partial_path.unlink(missing_ok=True)

        business_table_rows = _report_rows()
        msg_table_rows = _report_rows()
        # 导出只读工作流的逐轮事实和状态，不用当前主数据重新解析或覆盖未命中。
        sheet_builder = sheet_builder_cls(fuzzy_service=None, row_factory=_report_rows)
        core_walkthrough_rows = _report_rows()
        full30_session_rows = _report_rows()
        quote_detail_rows = _report_rows()
        amendment_shorthand_rows = _report_rows()
        deal_detail_rows = _report_rows()
        chunk_rows = _report_rows()
        frag_counter = [0]
        by_sheet_row: dict[tuple[str, int], list[int]] = defaultdict(list)

        t_batch_start = time.perf_counter()
        progress_lock = threading.Lock()
        done_counter = [0]
        total_msgs = len(messages)

        session_lengths: Counter = Counter()
        indexed_messages: deque[tuple[str, int, dict]] = deque()
        input_digests: dict[tuple[str, int], str] = {}
        for m in messages:
            skey = derive_session_key(m)
            seq_idx = session_lengths[skey]
            session_lengths[skey] += 1
            indexed_messages.append((skey, seq_idx, m))
            input_digests[(skey, seq_idx)] = _spot_message_input_digest(m, skey)

        session_digests = {
            skey: digest([skey, options_digest, [input_digests[skey, i] for i in range(size)]])
            for skey, size in session_lengths.items()
        }
        provisional = effective_mode == 'dify' and not workflow_version.workflow_id
        checkpoints = _load_saved_spot_checkpoints(
            output_dir, session_digests, session_lengths, input_digests,
            {(key, seq): message for key, seq, message in indexed_messages},
            effective_mode, (configured_workflow_id, app_workflow_id),
            provisional=provisional,
        ) if resume else {}
        candidates = workflow_version.defer(checkpoints, len(session_lengths)) if provisional else {}
        resumed_count = sum(len(slot['offsets']) for slot in checkpoints.values())
        if resumed_count:
            done_counter[0] = resumed_count
            logger.info('spot_resume_loaded | resumed_messages=%d/%d', resumed_count, total_msgs)
        pending_messages = [m for skey, _, m in indexed_messages if skey not in checkpoints and skey not in candidates]
        generation = uuid.uuid4().hex
        for skey in session_lengths:
            checkpoints.setdefault(skey, dict(generation=generation, offsets=[], header=None))

        # 单个持久文件句柄写 runs.partial.jsonl 与 resume_state.partial.jsonl，异常路径由 ExitStack 统一关闭
        partial_fp = resources.enter_context(partial_runs_path.open('a', encoding='utf-8'))
        resume_partial_fp = resources.enter_context(resume_partial_path.open('a+b'))
        prepare_append(resume_partial_fp)

        ephemeral_lock = threading.Lock()
        ephemeral_states: dict[tuple[str, str], deque[tuple[dict, dict | None, int]]] = defaultdict(deque)
        step_seq_tracker: dict[str, int] = {}
        on_done_seq_tracker: dict[str, int] = {}
        fresh_session_failed: set[str] = set()
        quota_exhausted_event = threading.Event()
        quota_error_detail: list[str] = []
        quota_lock = threading.Lock()

        def _record_quota_abort(exc: Exception, *, message_id: str, session_key: str) -> None:
            with quota_lock:
                if not quota_error_detail:
                    quota_error_detail.append(f'{type(exc).__name__}: {str(exc)[:240]}')
                quota_exhausted_event.set()
            logger.error(
                'spot_batch_quota_exhausted_abort | session=%s msg=%s code=%s',
                session_key,
                message_id,
                DIFY_QUOTA_EXHAUSTED,
            )

        def _on_step_done(step_payload: dict) -> None:
            res_obj = step_payload.get('result') or {}
            proof = res_obj.get('_dify_proof') or {}
            skey = str(step_payload.get('session_key') or '')
            mid_s = str(step_payload.get('message_id') or '')
            exec_val = step_payload.get('execution', 'succeeded')
            if quota_exhausted_event.is_set() and exec_val != 'succeeded':
                if skey:
                    fresh_session_failed.add(skey)
                return
            proj_state: dict | None = None
            end_state_obj: dict | None = None
            seq_idx: int | None = None
            with ephemeral_lock:
                dq = ephemeral_states.get((skey, mid_s))
                if dq:
                    proj_state, end_state_obj, seq_idx = dq.popleft()
                    if not dq:
                        ephemeral_states.pop((skey, mid_s), None)
                if seq_idx is None:
                    seq_idx = on_done_seq_tracker.get(skey, 0)
                on_done_seq_tracker[skey] = seq_idx + 1

            actual_wf_id = proof.get('workflow_id')
            step_input_digest = input_digests.get((skey, seq_idx))
            sess_len = session_lengths.get(skey)
            has_end_state = bool(exec_val == 'succeeded' and end_state_obj is not None and sess_len is not None and seq_idx == sess_len - 1)

            with partial_lock:
                partial_fp.write(
                    json.dumps(
                        {
                            'session_key': step_payload.get('session_key'),
                            'message_id': step_payload.get('message_id'),
                            'execution_status': exec_val,
                            'execution': exec_val,
                            'error': step_payload.get('error'),
                            'elapsed_ms': step_payload.get('elapsed_ms', 0.0),
                            'workflow_run_id': proof.get('workflow_run_id'),
                            'workflow_id': proof.get('workflow_id'),
                            **({'used_llm': proof.get('used_llm')} if proof.get('used_llm') is not None else {}),
                            'result': res_obj,
                            'state_json': '{}',
                        },
                        ensure_ascii=False,
                    )
                    + '\n'
                )
                partial_fp.flush()

                if not skey or step_input_digest is None:
                    return  # 仅保留异常审计行，缺少位置的轮次不能在出表时通过完整性检查。
                ckpt_rec = {
                    'schema_version': _SPOT_CHECKPOINT_SCHEMA_VERSION,
                    'session_id': skey,
                    'generation': generation,
                    'session_digest': session_digests[skey],
                    'session_len': sess_len,
                    'message_id': mid_s,
                    'seq_index': seq_idx,
                    'input_digest': step_input_digest,
                    'workflow_id': actual_wf_id,
                    'configured_workflow_id': configured_workflow_id,
                    'options_digest': options_digest,
                    'execution': exec_val,
                    'error': step_payload.get('error'),
                    'elapsed_ms': float(step_payload.get('elapsed_ms') or 0.0),
                    'workflow_run_id': proof.get('workflow_run_id'),
                    **({'used_llm': proof.get('used_llm')} if proof.get('used_llm') is not None else {}),
                    'has_state': proj_state is not None,
                    'projection_state': proj_state if proj_state is not None else {},
                    'has_end_state': has_end_state,
                    **({'session_end_state': end_state_obj, 'end_state_digest': digest(end_state_obj)} if has_end_state else {}),
                    'result': res_obj,
                }
                ckpt_rec['record_digest'] = digest(ckpt_rec)
                location = append_row_fn(resume_partial_fp, ckpt_rec)
                checkpoints[skey]['offsets'].append(location)
                if exec_val != 'succeeded':
                    fresh_session_failed.add(skey)

            with progress_lock:
                done_counter[0] += 1
                idx_done = done_counter[0]
            if effective_mode == 'dify' or idx_done in (1, total_msgs) or idx_done % 100 == 0:
                logger.info(
                    'step_completed | progress=%d/%d session=%s message_id=%s exec=%s status=%s quotes=%d inq=%d run_id=%s elapsed_ms=%.2f',
                    idx_done,
                    total_msgs,
                    step_payload.get('session_key'),
                    step_payload.get('message_id'),
                    exec_val,
                    res_obj.get('processing_status'),
                    len(reported_quotes(res_obj)),
                    len(res_obj.get('current_results') or ()),
                    proof.get('workflow_run_id') or 'local-node',
                    step_payload.get('elapsed_ms', 0.0),
                )

        # 真实工作流直接接收前一轮状态及客观候选，宿主不预先选择引用目标。
        eff_step_handler = bond_step_handler
        if effective_mode == 'dify' and dify_client is not None and eff_step_handler is None:
            dify_hist_map = {}
            dify_hist_lock = threading.Lock()

            def _dify_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
                conv_key = derive_session_key(message)
                assert dify_hist_lock is not None and dify_hist_map is not None
                with dify_hist_lock:
                    hist_slice = list(dify_hist_map.get(conv_key, ()))
                prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
                wire_msg, images = _spot_wire_message(message)
                res, proof = parse_spot_workflow(dify_client, es_fuzzy_svc, wire_msg, prev_state, hist_slice, images or [])
                validate_workflow_identity(message, res, res.get('state') or {})
                workflow_version.check(proof)
                is_blocked = res.get('processing_status') == 'security_blocked'
                eff_msg = effective_ocr_message(wire_msg, res)
                if is_blocked:
                    next_st = prev_state_json or '{}'
                else:
                    next_st = json.dumps(res.get('state', {}), ensure_ascii=False, allow_nan=False)
                    with dify_hist_lock:
                        arr = dify_hist_map.setdefault(conv_key, [])
                        arr.append(history_message(wire_msg, legacy=True))
                        if len(arr) > 16:
                            del arr[:-16]
                    has_ocr_rows = bool(
                        res.get('business_rows') or res.get('quote_results')
                        or res.get('current_results') or res.get('deal_results')
                    )
                    if (
                        eff_msg is not wire_msg
                        and has_ocr_rows
                        and es_fuzzy_svc is not None
                        and not getattr(es_fuzzy_svc, 'business_disabled', False)
                        and callable(getattr(es_fuzzy_svc, 'resolve_corpus_entities', None))
                        and not (res.get('message_analysis') or {}).get('ignored_reason')
                    ):
                        _apply_ocr_es_overlay(message, eff_msg, res, es_fuzzy_svc)
                clean_res = {k: v for k, v in res.items() if k != 'state'}
                clean_res['_dify_proof'] = {
                    'workflow_run_id': proof.get('workflow_run_id'),
                    'workflow_id': proof.get('workflow_id'),
                    'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                    'total_tokens': proof.get('total_tokens'),
                    'attempts': len(proof.get('attempts') or ()),
                }
                # used_llm 未知（None）时不写入，留给出表阶段 workflow_used_model() 依 token/llm_invoked 判定
                if proof.get('used_llm') is not None:
                    clean_res['_dify_proof']['used_llm'] = proof.get('used_llm')
                if images and proof.get('images'):
                    # 只留下已核对上传件的摘要与长度，不复制原始字节或上传凭据。
                    clean_res['_dify_proof']['images'] = [
                        {'sha256': image['sha256'], 'bytes': len(image['bytes']), 'resized': False}
                        for image, evidence in zip(images, proof['images'])
                        if isinstance(evidence, dict) and evidence.get('sha256') == image['sha256']
                        and evidence.get('bytes') == len(image['bytes']) and not evidence.get('resized')
                    ]
                return clean_res, next_st

            eff_step_handler = _dify_step

        base_step_handler = eff_step_handler or make_spot_bond_step_handler(
            dsl_pre_fn=dify_pre_main,
            dify_client=dify_client,
        )

        def _tracked_step_handler(message: dict, prev_state_json: str) -> tuple[dict, str]:
            skey = derive_session_key(message)
            mid_s = str(message.get('message_id') or '')
            if quota_exhausted_event.is_set():
                raise DifyRunError(DIFY_QUOTA_EXHAUSTED, status='failed')
            try:
                clean_res, next_st = base_step_handler(message, prev_state_json)
            except Exception as exc:
                if is_dify_quota_exhausted(exc):
                    _record_quota_abort(exc, message_id=mid_s, session_key=skey)
                    if DIFY_QUOTA_EXHAUSTED not in str(exc):
                        raise DifyRunError(DIFY_QUOTA_EXHAUSTED, run_id=getattr(exc, 'run_id', None), status='failed') from exc
                raise
            parsed_st = json.loads(next_st)
            if not isinstance(parsed_st, dict):
                raise ValueError('INVALID_SPOT_STATE')
            proj_state = extract_proj_fn(parsed_st, clean_res, message)
            with ephemeral_lock:
                seq_idx = step_seq_tracker.get(skey, 0)
                step_seq_tracker[skey] = seq_idx + 1
                is_last = session_lengths.get(skey) is not None and seq_idx == session_lengths[skey] - 1
                end_state_obj = parsed_st if is_last else None
                ephemeral_states[(skey, mid_s)].append((proj_state, end_state_obj, seq_idx))
            return clean_res, next_st

        def _cleanup_session_history(skey: str) -> None:
            with ephemeral_lock:
                step_seq_tracker.pop(skey, None)
                on_done_seq_tracker.pop(skey, None)
            if dify_hist_map is not None and dify_hist_lock is not None:
                with dify_hist_lock:
                    dify_hist_map.pop(skey, None)
            if bp_histories is not None and bp_hist_lock is not None:
                with bp_hist_lock:
                    bp_histories.pop(skey, None)

        # 按会话键 session_id（即 a1-b1 / a1-b2 / a1-b3）并行调度，同一会话内消息流严格串行！
        def dispatch(batch):
            _, audit = run_sessions_fn(
                batch,
                max_workers=max_workers,
                dsl_pre_fn=dify_pre_main,
                dify_client=dify_client,
                step_handler=_tracked_step_handler,
                session_key_fn=derive_session_key,
                on_step_done=_on_step_done,
                halt_session_on_error=True,
                retain_state_json=False,
                collect_outputs=False,
                on_session_done=_cleanup_session_history,
                stop_event=quota_exhausted_event,
            )
            return audit

        concurrency_audit = dispatch(pending_messages)
        if candidates and not quota_exhausted_event.is_set():
            if workflow_version.confirms(candidates):
                checkpoints.update(candidates)
                resumed_count = sum(len(slot['offsets']) for slot in candidates.values())
                done_counter[0] += resumed_count
            else:
                extra = dispatch([m for skey, _, m in indexed_messages if skey in candidates])
                for key in ('evicted_sessions', 'intra_session_violations', 'failed_messages', 'blocked_messages'):
                    concurrency_audit[key] += extra[key]
                for key in ('peak_parallel_sessions', 'max_intra_session_concurrency'):
                    concurrency_audit[key] = max(concurrency_audit[key], extra[key])
                concurrency_audit['faulted_sessions'].update(extra['faulted_sessions'])
            candidates.clear()
        concurrency_audit['total_sessions'] = len(session_lengths)
        concurrency_audit['total_messages'] = len(messages)
        concurrency_audit['messages_per_session'] = dict(session_lengths)
        # 附加表逐行独立解析，仍由本批正在使用的驱动和版本约束处理。
        batch_rows = batch_stats = None
        if not quota_exhausted_event.is_set() and batch_corpus_file is not None and Path(batch_corpus_file).is_file():
            def independent_step(message, state):
                if quota_exhausted_event.is_set():
                    raise DifyRunError(DIFY_QUOTA_EXHAUSTED, status='failed')
                try:
                    return base_step_handler(message, state)
                except Exception as exc:
                    if is_dify_quota_exhausted(exc):
                        _record_quota_abort(
                            exc,
                            message_id=str(message.get('message_id') or ''),
                            session_key=derive_session_key(message),
                        )
                    raise
                finally:
                    _cleanup_session_history(derive_session_key(message))

            batch_rows, batch_stats = run_batch_corpus(
                read_batch_corpus(Path(batch_corpus_file)), independent_step,
                engine_label=f'dify:{resolved_url}' if effective_mode == 'dify' else effective_mode,
                fuzzy_service=es_fuzzy_svc, runs_out=output_dir / 'batch_corpus_runs.jsonl',
                row_factory=_report_rows,
            )
        # 附加多报价专项与主批使用同一候选源，并在客户端关闭前完成。
        if run_multi_quote_eval and not quota_exhausted_event.is_set():
            client = SpotBatchClient(dify_client, es_fuzzy_svc) if dify_client is not None else None
            mq_eval = evaluate_mq_cases(build_mq_cases(), dify_client=client, max_workers=max_workers)
            mq_excel_rows = mq_eval.pop('excel_rows')
        else:
            mq_eval = {'total_cases': 0, 'passed_cases': 0, 'all_passed': True}
            mq_excel_rows = []
    finally:
        resources.close()
        bond_driver = None
        if dify_hist_map is not None:
            dify_hist_map.clear()
        if bp_histories is not None:
            bp_histories.clear()

    if quota_exhausted_event.is_set():
        total_elapsed_s = round(time.perf_counter() - t_batch_start, 3)
        summary, completed_sessions, completed_msgs = _build_quota_abort_summary(
            effective_mode=effective_mode,
            resolved_url=resolved_url,
            dify_app_info=dify_app_info,
            workflow_version=workflow_version,
            dsl_sha256=dsl_sha256,
            messages_path=messages_path,
            session_lengths=session_lengths,
            fresh_session_failed=fresh_session_failed,
            checkpoints=checkpoints,
            total_msgs=total_msgs,
            concurrency_audit=concurrency_audit,
            resumed_count=resumed_count,
            total_elapsed_s=total_elapsed_s,
            quota_error_detail=quota_error_detail,
        )
        (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
        logger.error(
            'spot_batch_aborted_quota_exhausted | completed_sessions=%d/%d completed_msgs=%d/%d reason=%s',
            completed_sessions,
            len(session_lengths),
            completed_msgs,
            total_msgs,
            DIFY_QUOTA_EXHAUSTED,
        )
        return summary

    del pending_messages, messages
    runs_tmp_path = runs_path.with_name(runs_path.name + '.tmp')
    projection_stats = _project_runs_and_collect_rows(
        effective_mode=effective_mode,
        runs_tmp_path=runs_tmp_path,
        resume_partial_path=resume_partial_path,
        resume_state_path=resume_state_path,
        checkpoints=checkpoints,
        session_lengths=session_lengths,
        session_digests=session_digests,
        input_digests=input_digests,
        indexed_messages=indexed_messages,
        fresh_session_failed=fresh_session_failed,
        sheet_builder=sheet_builder,
        business_table_rows=business_table_rows,
        msg_table_rows=msg_table_rows,
        core_walkthrough_rows=core_walkthrough_rows,
        full30_session_rows=full30_session_rows,
        quote_detail_rows=quote_detail_rows,
        amendment_shorthand_rows=amendment_shorthand_rows,
        deal_detail_rows=deal_detail_rows,
        chunk_rows=chunk_rows,
        frag_counter=frag_counter,
        by_sheet_row=by_sheet_row,
    )

    total_elapsed_s = round(time.perf_counter() - t_batch_start, 3)
    os.replace(runs_tmp_path, runs_path)
    partial_runs_path.unlink(missing_ok=True)
    resume_partial_path.unlink(missing_ok=True)

    summary_rows = _build_summary_rows(
        total_msgs=total_msgs,
        total_elapsed_s=total_elapsed_s,
        concurrency_audit=concurrency_audit,
        status_counts=projection_stats['status_counts'],
        mq_eval=mq_eval,
        business_table_rows=business_table_rows,
        fast_path_msg_count=projection_stats['fast_path_msg_count'],
        risk_flagged_msg_count=projection_stats['risk_flagged_msg_count'],
        dsl_sha256=dsl_sha256,
        sheet_stats=projection_stats['sheet_stats'],
        intent_counts=projection_stats['intent_counts'],
        attr_counts=projection_stats['attr_counts'],
        shorthand_kind_counts=projection_stats['shorthand_kind_counts'],
    )

    export_res = _export_spot_workbooks(
        output_dir=output_dir,
        use_english_output=use_english_output,
        source_xlsx=source_xlsx,
        summary_rows=summary_rows,
        business_table_rows=business_table_rows,
        msg_table_rows=msg_table_rows,
        full30_session_rows=full30_session_rows,
        core_walkthrough_rows=core_walkthrough_rows,
        mq_excel_rows=mq_excel_rows,
        quote_detail_rows=quote_detail_rows,
        amendment_shorthand_rows=amendment_shorthand_rows,
        deal_detail_rows=deal_detail_rows,
        chunk_rows=chunk_rows,
        by_sheet_row=by_sheet_row,
        sheet_builder=sheet_builder,
        batch_rows=batch_rows,
        batch_stats=batch_stats,
    )

    summary = _build_final_summary(
        effective_mode=effective_mode,
        resolved_url=resolved_url,
        dify_app_info=dify_app_info,
        workflow_version=workflow_version,
        dsl_path=dsl_path,
        dsl_sha256=dsl_sha256,
        messages_path=messages_path,
        output_dir=output_dir,
        runs_path=runs_path,
        total_msgs=total_msgs,
        resumed_count=resumed_count,
        total_elapsed_s=total_elapsed_s,
        concurrency_audit=concurrency_audit,
        mq_eval=mq_eval,
        batch_stats=batch_stats,
        projection_stats=projection_stats,
        business_table_rows=business_table_rows,
        quote_detail_rows=quote_detail_rows,
        deal_detail_rows=deal_detail_rows,
        export_res=export_res,
    )
    (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    logger.info(
        'batch_dispatch_finished | mode=%s messages=%d sessions=%d peak_parallel_sessions=%d intra_violations=%d elapsed_s=%.3f report=%s',
        effective_mode,
        total_msgs,
        concurrency_audit['total_sessions'],
        concurrency_audit['peak_parallel_sessions'],
        concurrency_audit['intra_session_violations'],
        total_elapsed_s,
        export_res['report_xlsx'].name,
    )
    return summary
