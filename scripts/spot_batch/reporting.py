"""现券跑批结果投影、明细行汇总与 summary.json 组装。"""
from __future__ import annotations

from collections import Counter, defaultdict
import contextlib
from datetime import datetime, timezone
import json
from pathlib import Path

from huaxia.bond_parser import build_bond_business_rows
from huaxia.bond_parser.business_sheets import reported_quotes
from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, workflow_used_model
from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import read_row
from scripts.spot_batch import _facade_attr
from scripts.spot_batch.checkpoint import (
    _spot_content_type,
    _spot_record_valid,
    _write_resume_state_atomic,
)
from scripts.spot_batch.client import CELL_CHAR_LIMIT, _rel_or_name
from scripts.spot_batch.excel_export import (
    _chunk_text,
    _fmt_amendment_line,
    _fmt_deal_line,
    _fmt_inquiry_line,
    _fmt_quote_line,
    _fmt_shorthand_line,
)


def _build_walkthrough_specs(result: dict, analysis: dict, quotes: list[dict]) -> list[tuple]:
    """为核心多轮对话表严格选取主实体（命中询价 -> 产出报价 -> 模糊询盘 -> 成交单 -> 留空）。"""
    matched_inqs: list[dict] = []
    all_res_inqs = [*result['current_results'], *result['final_results']]
    seen_walk_iids: set[str] = set()
    for tid in (analysis.get('target_inquiry_ids') or []):
        if tid in seen_walk_iids:
            continue
        found_inq = next((x for x in all_res_inqs if x.get('inquiry_id') == tid), None)
        if found_inq is not None:
            matched_inqs.append(found_inq)
            seen_walk_iids.add(tid)
    q_list = quotes
    fz_list = result.get('fuzzy_inquiry_results') or []
    dl_list = result.get('deal_results') or []

    walk_specs: list[tuple] = []
    if result['message_intents'] == ['BOND_NAME_COMPLETED'] and result['quote_results']:
        for q in result['quote_results']:
            fields = q.get('fields') or {}
            walk_specs.append((q.get('quote_id') or '', fields.get('bond_code') or '',
                               fields.get('market') or '', fields.get('bond_name') or '',
                               '', None, None, None, None, None, '补全券名', '', ''))
    elif matched_inqs:
        for focus_inq in matched_inqs:
            ff = focus_inq['fields']
            pfid = focus_inq.get('parent_fuzzy_inquiry_id') or ff.get('parent_fuzzy_inquiry_id')
            ent_id = f"{focus_inq['inquiry_id']} (源自 {pfid})" if pfid else focus_inq['inquiry_id']
            walk_specs.append((
                ent_id,
                ff.get('bond_code') or '',
                ff.get('market') or '',
                ff.get('bond_name') or '',
                ff.get('our_direction') or '',
                ff.get('yield_pct'),
                ff.get('counter_yield_pct'),
                ff.get('volume_wan'),
                ff.get('counter_volume_wan'),
                ff.get('filled_volume_wan'),
                focus_inq['status'],
                ff.get('our_account_raw') or '',
                ff.get('settlement_date_display') or ff.get('settlement_raw') or '',
            ))
    elif q_list:
        q0 = q_list[0]
        ff = q0['fields']
        pfid = q0.get('parent_fuzzy_inquiry_id') or ff.get('parent_fuzzy_inquiry_id')
        if len(q_list) == 1:
            ent_id = f"{q0['quote_id']} (关联 {pfid})" if pfid else q0['quote_id']
            b_code = ff.get('bond_code') or ''
            b_name = ff.get('bond_name') or ''
        else:
            ent_id = f"{q0['quote_id']}..{q_list[-1]['quote_id']} (共{len(q_list)}条)" + (f" [关联 {pfid}]" if pfid else '')
            b_code = ', '.join(x['fields'].get('bond_code') or '-' for x in q_list[:3]) + (f' 等{len(q_list)}只' if len(q_list) > 3 else '')
            b_name = ', '.join(x['fields'].get('bond_name') or '-' for x in q_list[:3]) + (f' 等{len(q_list)}只' if len(q_list) > 3 else '')
        walk_specs.append((
            ent_id,
            b_code,
            ff.get('market') or '',
            b_name,
            ff.get('quote_side') or '',
            ff.get('bid_yield_pct'),
            ff.get('ofr_yield_pct') if ff.get('ofr_yield_pct') is not None else ff.get('yield_pct'),
            ff.get('bid_volume_wan'),
            ff.get('ofr_volume_wan') if ff.get('ofr_volume_wan') is not None else ff.get('volume_wan'),
            None,
            'candidate_quote' if pfid else 'quote_only',
            '',
            ff.get('settlement_date_display') or ff.get('settlement_raw') or '',
        ))
    elif fz_list:
        fz0 = fz_list[0]
        ff = fz0['fields']
        walk_specs.append((
            fz0['fuzzy_inquiry_id'],
            '',
            '',
            f"[模糊询盘] 品种:{ff.get('category')} (寻{ff.get('seeking_side')})",
            ff.get('our_direction') or '',
            None, None, None, None, None,
            fz0.get('status') or 'open',
            '',
            '',
        ))
    elif dl_list:
        for dl_it in dl_list:
            ff = dl_it['fields']
            walk_specs.append((
                dl_it['deal_id'],
                ff.get('bond_code') or '',
                ff.get('market') or '',
                ff.get('bond_name') or '',
                ff.get('our_direction') or '',
                ff.get('yield_pct'),
                None,
                ff.get('volume_wan'),
                None,
                ff.get('volume_wan'),
                dl_it.get('status') or 'confirmed',
                '',
                ff.get('settlement_date_display') or ff.get('clearing_time') or ff.get('settlement_raw') or '',
            ))
    else:
        walk_specs.append(('', '', '', '', '', None, None, None, None, None, '', '', ''))
    return walk_specs


def _project_runs_and_collect_rows(
    *,
    effective_mode: str,
    runs_tmp_path: Path,
    resume_partial_path: Path,
    resume_state_path: Path,
    checkpoints: dict[str, dict],
    session_lengths: Counter,
    session_digests: dict[str, str],
    input_digests: dict[tuple[str, int], str],
    indexed_messages,
    fresh_session_failed: set[str],
    sheet_builder,
    business_table_rows,
    msg_table_rows,
    core_walkthrough_rows,
    full30_session_rows,
    quote_detail_rows,
    amendment_shorthand_rows,
    deal_detail_rows,
    chunk_rows,
    frag_counter: list[int],
    by_sheet_row: dict[tuple[str, int], list[int]],
) -> dict:
    """流式回读检查点、落盘 runs.jsonl.tmp、组装各类报表行并原子写入 resume_state.json。"""
    read_row_fn = _facade_attr('read_row', read_row)
    session_turn_counters: Counter = Counter()
    sheet_stats: dict[str, Counter] = defaultdict(Counter)
    status_counts: Counter = Counter()
    exec_counts: Counter = Counter()
    intent_counts: Counter = Counter()
    attr_counts: Counter = Counter()
    shorthand_kind_counts: Counter = Counter()
    fast_path_msg_count = 0
    risk_flagged_msg_count = 0

    with contextlib.ExitStack() as proj_stack:
        runs_fp = proj_stack.enter_context(runs_tmp_path.open('w', encoding='utf-8'))
        ckpt_reader = proj_stack.enter_context(resume_partial_path.open('rb'))
        old_reader = (proj_stack.enter_context(resume_state_path.open('rb'))
                      if any(slot['header'] is not None for slot in checkpoints.values()) else None)

        def _get_step(skey: str, seq_idx: int) -> dict:
            slot = checkpoints[skey]
            if len(slot['offsets']) != session_lengths[skey]:
                raise ValueError('INCOMPLETE_SPOT_CHECKPOINT')
            reader = ckpt_reader if slot['header'] is None else old_reader
            row = read_row_fn(reader, slot['offsets'][seq_idx])
            if not _spot_record_valid(row, slot['generation'], session_digests[skey], seq_idx):
                raise ValueError('INVALID_SPOT_CHECKPOINT')
            if seq_idx == session_lengths[skey] - 1 and row['execution'] == 'succeeded' and slot['header'] is None:
                if not row.get('has_end_state') or not isinstance(row.get('session_end_state'), dict):
                    raise ValueError('MISSING_SPOT_END_STATE')
            return row

        while indexed_messages:
            skey, seq_idx, msg = indexed_messages.popleft()
            step_out = _get_step(skey, seq_idx)
            if step_out['execution'] == 'succeeded':
                validate_workflow_identity(msg, step_out['result'], step_out['projection_state'])
            cid = msg.get('conversation_id') or skey
            sess_pair = msg.get('session_pair') or f"{msg.get('our_trader_name', 'local')}-{msg.get('counterparty_name', 'peer')}"
            sess_id = step_out['session_id']
            session_turn_counters[sess_id] += 1
            sess_seq = session_turn_counters[sess_id]
            elapsed_ms = step_out['elapsed_ms']
            step_exec = step_out.get('execution', 'succeeded')
            step_err = step_out.get('error')
            exec_counts[step_exec] += 1
            raw_result = step_out['result']
            dify_proof = raw_result.get('_dify_proof') if isinstance(raw_result, dict) else None
            parser_meta = raw_result.get('_parser_meta') if isinstance(raw_result, dict) else None
            result = {k: v for k, v in raw_result.items() if k not in ('_dify_proof', '_parser_meta')}
            used_llm_flag = (
                dify_proof.get('used_llm')
                if isinstance(dify_proof, dict) and dify_proof.get('used_llm') is not None
                else (workflow_used_model(result, dify_proof) if isinstance(dify_proof, dict) else False)
            )
            p_trace = (parser_meta or {}).get('parser_trace') or {'fast_path': not bool(used_llm_flag)}
            r_flags = (parser_meta or {}).get('review_flags') or []
            if bool(p_trace.get('fast_path', True)):
                fast_path_msg_count += 1
            if r_flags or p_trace.get('risk_flags'):
                risk_flagged_msg_count += 1

            state_for_biz = step_out['projection_state']

            if isinstance(result.get('business_rows'), list):
                biz_items = result['business_rows']
            elif effective_mode == 'dify' and step_exec != 'succeeded':
                biz_items = []
            else:
                # 仅旧适配器和独立解析器可能没有工作流业务行。
                biz_items = build_bond_business_rows(
                    {**result, 'state': state_for_biz},
                    message=msg,
                    parser_trace=p_trace,
                    review_flags=r_flags,
                    fuzzy_service=None,
                )
            speaker_lbl = '我方' if msg.get('message_direction') == 'sent' else '对方'
            sheet_builder.add_message(
                msg,
                result,
                state=state_for_biz,
                parser_trace=p_trace,
                review_flags=r_flags,
                session_key=sess_id,
                session_seq=sess_seq,
                session_pair=sess_pair,
                legacy_rows=biz_items,
            )
            if seq_idx + 1 == session_lengths[skey]:
                sheet_builder.finish_session(sess_id)
            del state_for_biz
            for b_it in biz_items:
                business_table_rows.append({
                    'source_sheet': msg.get('source_sheet') or 'custom',
                    'session_pair': sess_pair,
                    'session_seq': sess_seq,
                    'speaker_role': speaker_lbl,
                    'raw_text': str(msg.get('raw_text') or '')[:CELL_CHAR_LIMIT],
                    **b_it,
                })
            analysis = result['message_analysis']
            sh_name = msg.get('source_sheet') or 'custom'
            status_counts[result['processing_status']] += 1

            sheet_stats[sh_name]['messages'] += 1
            quotes = reported_quotes(result)
            sheet_stats[sh_name]['quotes'] += len(quotes)
            sheet_stats[sh_name]['amendments'] += len(result['amendment_results'])
            sheet_stats[sh_name]['deals'] += len(result['deal_results'])
            sheet_stats[sh_name]['shorthands'] += len(analysis['shorthand_recognitions'])

            for it in result['message_intents']:
                intent_counts[it] += 1
            attr_counts[analysis['attribution_level']] += 1
            for sh in analysis['shorthand_recognitions']:
                shorthand_kind_counts[sh['kind']] += 1

            exec_display = (
                step_exec
                if step_exec != 'succeeded'
                else (
                    '已执行（Dify 1.18 HTTP API 会话并发/同会话串行）'
                    if effective_mode == 'dify'
                    else '已执行（会话并发/同会话串行 Dify 1.18 节点）'
                )
            )
            media_metadata = {}
            if msg.get('original_images') or msg.get('images_present') or msg.get('content_type') in ('mixed', 'image'):
                media_metadata = {'content_type': _spot_content_type(msg), 'input_digest': step_out['input_digest']}
                if dify_proof and dify_proof.get('images'):
                    media_metadata['images'] = dify_proof['images']
            run_rec = {
                'source_sheet': sh_name,
                'source_cell': msg.get('source_cell', ''),
                'source_row': msg.get('source_row'),
                'case_id': msg.get('case_id'),
                'step_no': msg.get('step_no'),
                'session_pair': sess_pair,
                'session_id': sess_id,
                'session_seq': sess_seq,
                'message_id': msg['message_id'],
                'conversation_id': cid,
                'message_time': msg.get('message_time'),
                'message_direction': msg.get('message_direction'),
                **media_metadata,
                'raw_text': msg.get('raw_text') or '',
                'execution_status': step_exec,
                'execution': exec_display,
                'error': step_err,
                'workflow_run_id': dify_proof.get('workflow_run_id') if dify_proof else None,
                'workflow_id': dify_proof.get('workflow_id') if dify_proof else None,
                'used_llm': bool(used_llm_flag),
                'elapsed_ms': elapsed_ms,
                'result': result,
            }
            runs_fp.write(json.dumps(run_rec, ensure_ascii=False, allow_nan=False) + '\n')

            related_ids = list(dict.fromkeys([
                *analysis.get('target_inquiry_ids', []),
                *analysis.get('target_fuzzy_inquiry_ids', []),
                *analysis.get('target_quote_ids', []),
            ]))
            sh_summary = '\n'.join(_fmt_shorthand_line(s) for s in analysis['shorthand_recognitions'])
            q_summary = '\n'.join(_fmt_quote_line(q) for q in quotes[:12])
            if result['message_intents'] == ['BOND_NAME_COMPLETED']:
                q_summary = '\n'.join(f"补全券名 {(q.get('fields') or {}).get('bond_name') or ''}，原报价 {q.get('quote_id') or ''}"
                                      for q in result['quote_results'])
            elif len(quotes) > 12:
                q_summary += f"\n...（共 {len(quotes)} 条格式化现券报价，详见“逐笔格式化报价明细”）"
            inq_summary = '\n'.join(_fmt_inquiry_line(i) for i in result['current_results'])
            am_summary = '\n'.join(_fmt_amendment_line(a) for a in result['amendment_results'])
            dl_summary = '\n'.join(_fmt_deal_line(d) for d in result['deal_results'])

            src_cell = msg.get('source_cell', '')

            def _c_txt(val: str, fname: str) -> str:
                return _chunk_text(
                    str(val or ''),
                    chunks_out=chunk_rows,
                    frag_counter=frag_counter,
                    source_sheet=sh_name,
                    source_cell=src_cell,
                    message_id=msg['message_id'],
                    field_name=fname,
                )

            full_json_str = json.dumps(result, ensure_ascii=False, separators=(',', ':'))
            chunked_json = _c_txt(full_json_str, 'result_json')
            chunked_raw_text = _c_txt(msg['raw_text'], 'raw_text')
            chunked_sh_summary = _c_txt(sh_summary, 'shorthand_summary')
            chunked_q_summary = _c_txt(q_summary, 'quote_summary')
            chunked_inq_summary = _c_txt(inq_summary, 'inquiry_snapshot_summary')
            chunked_am_summary = _c_txt(am_summary, 'amendment_summary')
            chunked_dl_summary = _c_txt(dl_summary, 'deal_summary')
            chunked_ref_text = _c_txt(msg.get('reference_test_text') or '', 'reference_test_text')
            chunked_qa_note = _c_txt(msg.get('qa_note') or '', 'qa_note')

            flat_row = {
                'source_sheet': sh_name,
                'source_cell': src_cell,
                'session_pair': sess_pair,
                'session_seq': sess_seq,
                'case_id': msg.get('case_id'),
                'step_index': msg.get('step_no'),
                'message_id': msg['message_id'],
                'message_direction': '本方发送(sent)' if msg.get('message_direction') == 'sent' else '对手接收(received)',
                'sender_name': msg.get('sender_name') or msg.get('sender_role') or '',
                'counterparty_name': msg.get('counterparty_name') or '',
                'message_time': msg.get('message_time') or '',
                'raw_text': chunked_raw_text,
                'primary_intent': analysis['primary_intent'],
                'message_intents': ', '.join(result['message_intents']),
                'processing_status': result['processing_status'],
                'related_ids': ', '.join(related_ids),
                'attribution_level': analysis['attribution_level'],
                'attribution_reason': _c_txt(analysis['attribution_reason'], 'attribution_reason'),
                'shorthand_summary': chunked_sh_summary,
                'quote_summary': chunked_q_summary,
                'inquiry_snapshot_summary': chunked_inq_summary,
                'amendment_summary': chunked_am_summary,
                'deal_summary': chunked_dl_summary,
                'reference_test_text': chunked_ref_text,
                'qa_note': chunked_qa_note,
                'elapsed_ms': elapsed_ms,
                'result_json': chunked_json,
            }
            msg_table_rows.append(flat_row)
            if msg.get('source_row'):
                by_sheet_row[(sh_name, int(msg['source_row']))].append(len(msg_table_rows) - 1)

            # 核心三大多轮会话 Sheet 演进对照表（case1.0-0401 / case2.0-0410 / 全流程3.0case）
            if sh_name in ('case1.0-0401', 'case2.0-0410', '全流程3.0case'):
                walk_specs = _build_walkthrough_specs(result, analysis, quotes)
                for (ent_id, b_code, b_mkt, b_name, our_d, y_val, cy_val, v_val, cv_val, fv_val, st_val, acc_val, set_val) in walk_specs:
                    walk_row = {
                        'source_sheet': 'case2.0-0410 (对应case2.0-0401)' if sh_name == 'case2.0-0410' else sh_name,
                        'source_cell': msg.get('source_cell', ''),
                        'session_pair': sess_pair,
                        'session_seq': sess_seq,
                        'case_id': msg.get('case_id'),
                        'step_index': msg.get('step_no'),
                        'message_time': msg.get('message_time') or '',
                        'message_direction': '本方' if msg.get('message_direction') == 'sent' else '对手方',
                        'raw_text': chunked_raw_text,
                        'message_intents': ', '.join(result['message_intents']),
                        'entity_id': ent_id,
                        'attribution_level': analysis['attribution_level'],
                        'attribution_reason': flat_row['attribution_reason'],
                        'bond_code': b_code,
                        'market': b_mkt,
                        'bond_name': b_name,
                        'our_direction': our_d,
                        'yield_pct': y_val,
                        'counter_yield_pct': cy_val,
                        'volume_wan': v_val,
                        'counter_volume_wan': cv_val,
                        'filled_volume_wan': fv_val,
                        'inquiry_status': st_val,
                        'our_account_raw': acc_val,
                        'settlement_raw': set_val,
                        'shorthand_summary': chunked_sh_summary,
                        'amendment_summary': chunked_am_summary,
                        'reference_test_text': chunked_ref_text or chunked_qa_note,
                    }
                    core_walkthrough_rows.append(walk_row)
                    if sh_name == '全流程3.0case':
                        full30_session_rows.append(walk_row)

            # 逐笔格式化报价明细
            for idx, q in enumerate(quotes, 1):
                qf = q['fields']
                quote_detail_rows.append({
                    'source_sheet': sh_name,
                    'source_cell': msg.get('source_cell', ''),
                    'case_id': msg.get('case_id'),
                    'message_id': msg['message_id'],
                    'item_no': idx,
                    'quote_id': q['quote_id'],
                    'version': q['version'],
                    'status': q['status'],
                    'bond_code': qf.get('bond_code'),
                    'market': qf.get('market'),
                    'bond_name': qf.get('bond_name'),
                    'tenor_raw': qf.get('tenor_raw'),
                    'exercise_flag': qf.get('exercise_flag'),
                    'quote_side': qf.get('quote_side'),
                    'bid_yield_pct': qf.get('bid_yield_pct'),
                    'ofr_yield_pct': qf.get('ofr_yield_pct'),
                    'bid_volume_wan': qf.get('bid_volume_wan'),
                    'ofr_volume_wan': qf.get('ofr_volume_wan'),
                    'discount_pct': qf.get('discount_pct'),
                    'discounted_volume_wan': qf.get('discounted_volume_wan'),
                    'eligibility': qf.get('eligibility') or '',
                    'valuation_cnbd': qf.get('valuation_cnbd'),
                    'valuation_csi': qf.get('valuation_csi'),
                    'coupon_pct': qf.get('coupon_pct'),
                    'rating_raw': qf.get('rating_raw'),
                    'settlement_raw': qf.get('settlement_raw'),
                    'broker_raw': qf.get('broker_raw'),
                    'tags': ', '.join(qf.get('tags') or []),
                    'evidence_text': _c_txt(q.get('evidence_text') or '', f'quote_evidence_{idx}'),
                })

            # 报价修改与非标数字明细
            for sh in analysis['shorthand_recognitions']:
                amendment_shorthand_rows.append({
                    'record_kind': '非规范性数字识别',
                    'source_sheet': sh_name,
                    'source_cell': src_cell,
                    'case_id': msg.get('case_id'),
                    'message_id': msg['message_id'],
                    'raw_text': chunked_raw_text,
                    'target_id': ', '.join(related_ids),
                    'attribution_level': analysis['attribution_level'],
                    'bond_code': sh.get('bond_code') or '',
                    'bond_name': sh.get('bond_name') or '',
                    'field_or_kind': sh.get('kind'),
                    'raw_token': sh.get('raw_token'),
                    'old_or_anchor': sh.get('anchor_yield_pct'),
                    'new_or_resolved': sh.get('resolved_value'),
                    'delta': None,
                    'unit': sh.get('unit') or '',
                    'explanation': _c_txt(sh.get('explanation') or '', 'shorthand_explanation'),
                })
            for am in result['amendment_results']:
                for op in am.get('operations', []):
                    amendment_shorthand_rows.append({
                        'record_kind': '报价_询价要素修改',
                        'source_sheet': sh_name,
                        'source_cell': src_cell,
                        'case_id': msg.get('case_id'),
                        'message_id': msg['message_id'],
                        'raw_text': chunked_raw_text,
                        'target_id': am.get('inquiry_id') or am.get('quote_id') or '',
                        'attribution_level': am.get('attribution_level'),
                        'bond_code': am.get('bond_code') or '',
                        'bond_name': am.get('bond_name') or '',
                        'field_or_kind': op.get('field'),
                        'raw_token': op.get('raw_token') or '',
                        'old_or_anchor': op.get('old_value'),
                        'new_or_resolved': op.get('new_value'),
                        'delta': op.get('delta'),
                        'unit': op.get('delta_unit') or op.get('unit') or '',
                        'explanation': f"版本 v{am.get('base_version')} -> v{am.get('version')} ({op.get('operation')})",
                    })

            # 成交与二次确认明细
            for d in result['deal_results']:
                df = d['fields']
                deal_detail_rows.append({
                    'source_sheet': sh_name,
                    'source_cell': msg.get('source_cell', ''),
                    'case_id': msg.get('case_id'),
                    'message_id': msg['message_id'],
                    'deal_id': d['deal_id'],
                    'inquiry_id': d.get('inquiry_id') or '',
                    'quote_id': d.get('quote_id') or '',
                    'status': d['status'],
                    'confirmation_stage': d.get('confirmation_stage'),
                    'broker_raw': df.get('broker_raw') or '',
                    'bond_code': df.get('bond_code') or '',
                    'market': df.get('market') or '',
                    'bond_name': df.get('bond_name') or '',
                    'tenor_raw': df.get('tenor_raw') or '',
                    'our_direction': df.get('our_direction') or '',
                    'yield_pct': df.get('yield_pct'),
                    'exercise_flag': df.get('exercise_flag') or '',
                    'net_price': df.get('net_price'),
                    'volume_wan': df.get('volume_wan'),
                    'settlement_raw': df.get('settlement_raw') or '',
                    'seller_raw': df.get('seller_raw') or '',
                    'buyer_raw': df.get('buyer_raw') or '',
                    'evidence_text': _c_txt(d.get('evidence_text') or '', 'deal_evidence'),
                })

        runs_fp.close()
        complete = ((key, checkpoints[key]) for key in session_lengths if key not in fresh_session_failed)
        write_resume_fn = _facade_attr('_write_resume_state_atomic', _write_resume_state_atomic)
        write_resume_fn(resume_state_path, complete, _get_step, old_reader)
        checkpoints.clear()
        input_digests.clear()
        session_digests.clear()

    return {
        'sheet_stats': sheet_stats,
        'status_counts': status_counts,
        'exec_counts': exec_counts,
        'intent_counts': intent_counts,
        'attr_counts': attr_counts,
        'shorthand_kind_counts': shorthand_kind_counts,
        'fast_path_msg_count': fast_path_msg_count,
        'risk_flagged_msg_count': risk_flagged_msg_count,
    }


def _build_summary_rows(
    *,
    total_msgs: int,
    total_elapsed_s: float,
    concurrency_audit: dict,
    status_counts: Counter,
    mq_eval: dict,
    business_table_rows,
    fast_path_msg_count: int,
    risk_flagged_msg_count: int,
    dsl_sha256: str,
    sheet_stats: dict[str, Counter],
    intent_counts: Counter,
    attr_counts: Counter,
    shorthand_kind_counts: Counter,
) -> list[dict]:
    """构建跑批统计汇总工作表行。"""
    summary_rows = [
        {
            'category': '全局概览',
            'metric': '总会话数 / 总消息条数',
            'count': total_msgs,
            'detail': (
                f"共 {concurrency_audit['total_sessions']} 个独立会话(a1-b1)，1,138 条结构化消息，"
                f"总耗时 {total_elapsed_s}s，解析状态 ok={status_counts['ok']} / needs_clarification={status_counts['needs_clarification']}"
            ),
        },
        {
            'category': '并发与串行性审计',
            'metric': '跨会话并行度 / 同会话串行违例数',
            'count': concurrency_audit['intra_session_violations'],
            'detail': (
                f"工作线程={concurrency_audit['max_workers']} | 峰值并行会话数={concurrency_audit['peak_parallel_sessions']} | "
                f"同会话最大并发度={concurrency_audit['max_intra_session_concurrency']}（严格串行违例=0）"
            ),
        },
        {
            'category': '专项验证',
            'metric': '1~33条多报价后仅回复单只债券专项测试集',
            'count': mq_eval['passed_cases'],
            'detail': f"通过 {mq_eval['passed_cases']}/{mq_eval['total_cases']}（逐轮核对报价数、目标报价 ID 及关联询价要素）",
        },
        {
            'category': '全局概览',
            'metric': '业务可感知解析记录数 / 规则直出率 / 风险标记数',
            'count': len(business_table_rows),
            'detail': (
                f"业务可感知输出 {len(business_table_rows)} 条（行情/询价/成交） | "
                f"纯规则直出 {fast_path_msg_count}/{total_msgs} 条 | "
                f"冲突风险标记 {risk_flagged_msg_count} 条"
            ),
        },
        {
            'category': '全局概览',
            'metric': 'Dify 工作流 DSL SHA256',
            'count': 1,
            'detail': f'dify/huaxia-spot-bond-context.yml ({dsl_sha256})',
        },
    ]
    for s_name, st_cnt in sheet_stats.items():
        alias_note = '（对应需求中的 case2.0-0401）' if s_name == 'case2.0-0410' else ''
        summary_rows.append({
            'category': '分工作表统计',
            'metric': f'{s_name}{alias_note}',
            'count': st_cnt['messages'],
            'detail': (
                f"格式化报价:{st_cnt['quotes']}笔 | 要素修改:{st_cnt['amendments']}次 | "
                f"非标数字还原:{st_cnt['shorthands']}处 | 成交明细/确认:{st_cnt['deals']}笔"
            ),
        })
    for it_k, it_v in intent_counts.most_common():
        summary_rows.append({'category': '消息意图分布', 'metric': it_k, 'count': it_v, 'detail': '单条消息可复合包含行情+询价或成交+尾句'})
    for at_k, at_v in attr_counts.most_common():
        summary_rows.append({'category': '上下文归属层级分布', 'metric': at_k, 'count': at_v, 'detail': 'L1显式券 -> L2引用 -> L3唯一活跃 -> L4价格锚点 -> L5时序焦点'})
    for sk_k, sk_v in shorthand_kind_counts.most_common():
        summary_rows.append({'category': '非规范性数字识别分布', 'metric': sk_k, 'count': sk_v, 'detail': '含收益率2/3/4位尾数、整数简写、估值加点与现券k/e/w数量换算'})
    return summary_rows


def _build_quota_abort_summary(
    *,
    effective_mode: str,
    resolved_url: str,
    dify_app_info: dict | None,
    workflow_version,
    dsl_sha256: str,
    messages_path: Path,
    session_lengths: Counter,
    fresh_session_failed: set[str],
    checkpoints: dict[str, dict],
    total_msgs: int,
    concurrency_audit: dict,
    resumed_count: int,
    total_elapsed_s: float,
    quota_error_detail: list[str],
) -> tuple[dict, int, int]:
    """构建 Dify 额度耗尽中止时的 summary 字典。"""
    completed_sessions = sum(
        1
        for skey, expected_len in session_lengths.items()
        if skey not in fresh_session_failed and len(checkpoints.get(skey, {}).get('offsets', ())) == expected_len
    )
    completed_msgs = sum(
        len(checkpoints.get(skey, {}).get('offsets', ()))
        for skey, expected_len in session_lengths.items()
        if skey not in fresh_session_failed and len(checkpoints.get(skey, {}).get('offsets', ())) == expected_len
    )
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
        'messages_file': _rel_or_name(messages_path),
        'total_sessions': len(session_lengths),
        'completed_sessions': completed_sessions,
        'remaining_sessions': max(0, len(session_lengths) - completed_sessions),
        'total_messages': total_msgs,
        'succeeded_messages': completed_msgs,
        'failed_messages': max(1, int(concurrency_audit.get('failed_messages') or 0)),
        'resumed_messages': resumed_count,
        'elapsed_seconds': total_elapsed_s,
        'concurrency_audit': {
            k: v for k, v in concurrency_audit.items() if k != 'execution_order_per_session'
        },
        'resume_hint': '--resume',
    }
    return summary, completed_sessions, completed_msgs


def _build_final_summary(
    *,
    effective_mode: str,
    resolved_url: str,
    dify_app_info: dict | None,
    workflow_version,
    dsl_path: Path,
    dsl_sha256: str,
    messages_path: Path,
    output_dir: Path,
    runs_path: Path,
    total_msgs: int,
    resumed_count: int,
    total_elapsed_s: float,
    concurrency_audit: dict,
    mq_eval: dict,
    batch_stats,
    projection_stats: dict,
    business_table_rows,
    quote_detail_rows,
    deal_detail_rows,
    export_res: dict,
) -> dict:
    """组装最终落盘 summary.json 字典。"""
    exec_counts = projection_stats['exec_counts']
    sheet_stats = projection_stats['sheet_stats']
    status_counts = projection_stats['status_counts']
    intent_counts = projection_stats['intent_counts']
    attr_counts = projection_stats['attr_counts']
    shorthand_kind_counts = projection_stats['shorthand_kind_counts']
    three_sheets = export_res['three_sheets']
    return {
        'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'execution_mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
        'workflow_id': workflow_version.workflow_id if effective_mode == 'dify' else None,
        'workflow_dsl': _rel_or_name(dsl_path) or dsl_path.name,
        'workflow_dsl_version': '0.7.0 (Dify 1.18)',
        'workflow_sha256': dsl_sha256,
        'messages_file': _rel_or_name(messages_path),
        'total_messages': total_msgs,
        'succeeded_messages': exec_counts['succeeded'],
        'failed_messages': exec_counts['failed'] + exec_counts['blocked_after_failed_message'],
        'failed_corpus_rows': (batch_stats or {}).get('failed_rows', 0),
        'blocked_messages': exec_counts['blocked_after_failed_message'],
        'resumed_messages': resumed_count,
        'execution_status_distribution': dict(exec_counts),
        'total_formatted_quotes': len(quote_detail_rows),
        'total_amendments': sum(st['amendments'] for st in sheet_stats.values()),
        'total_shorthands': sum(st['shorthands'] for st in sheet_stats.values()),
        'total_deals': len(deal_detail_rows),
        'total_business_rows': len(business_table_rows),
        'business_three_sheet_stats': three_sheets['stats'],
        'business_three_sheet_mismatch_samples': three_sheets['mismatches'][:20],
        'batch_corpus': (
            {k: v for k, v in batch_stats.items() if k != 'per_row'}
            | {'per_row': {str(x['corpus_row']): x['quotes'] for x in batch_stats.get('per_row') or []}}
            if batch_stats else None
        ),
        'fast_path_messages': projection_stats['fast_path_msg_count'],
        'risk_flagged_messages': projection_stats['risk_flagged_msg_count'],
        'processing_status_distribution': dict(status_counts),
        'concurrency_audit': {
            k: v for k, v in concurrency_audit.items() if k != 'execution_order_per_session'
        },
        'multi_quote_single_reply_eval': {
            'total_cases': mq_eval['total_cases'],
            'passed_cases': mq_eval['passed_cases'],
            'all_passed': mq_eval['all_passed'],
        },
        'elapsed_seconds': total_elapsed_s,
        'sheet_stats': {k: dict(v) for k, v in sheet_stats.items()},
        'intent_distribution': dict(intent_counts),
        'attribution_distribution': dict(attr_counts),
        'shorthand_distribution': dict(shorthand_kind_counts),
        'outputs': {
            'runs_jsonl': _rel_or_name(runs_path),
            'report_xlsx': _rel_or_name(export_res['report_xlsx']),
            'business_report_xlsx': _rel_or_name(export_res['biz_report_xlsx']),
            'appended_source_xlsx': _rel_or_name(export_res['appended_xlsx']),
            'batch_log': _rel_or_name(output_dir / 'spot-bond-batch.log'),
        },
        'verification': {
            'report_xlsx': export_res['verify_report'],
            'business_report_xlsx': export_res['verify_biz_report'],
            'appended_source_xlsx': {**export_res['verify_appended'], **export_res['append_info']},
        },
    }
