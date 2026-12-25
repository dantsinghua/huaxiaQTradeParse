"""资金跑批超长分片、单元格回读校验与多工作簿/Kafka Excel 报表导出。"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

from huaxia.repo_parser import REPO_BUSINESS_COLUMNS, build_repo_business_rows
from scripts.batch_checkpoint import ReportRows, publish_workbook
from scripts.export_excel_results import NS, Workbook, sanitize_xml_text, scalar
from scripts.export_money_kafka_excel import (
    DEFAULT_FILE_NAME as KAFKA_XLSX_NAME,
    DEFAULT_FILE_NAME_EN as KAFKA_XLSX_NAME_EN,
    export_money_kafka_workbook,
)
from scripts.money_batch import _facade_attr
from scripts.money_batch.client import CELL_CHAR_LIMIT, FIELDS, ROOT
from scripts.money_batch.scoring import _compare_records, _fmt_inquiry_summary, _latency_stats


def _chunk_text(
    text: str,
    *,
    chunks_out: list[dict] | ReportRows,
    frag_counter: list[int],
    suite_name: str,
    case_id: str,
    message_id: str,
    field_name: str,
) -> str:
    if len(text) <= CELL_CHAR_LIMIT:
        return text
    frag_counter[0] += 1
    frag_id = f'MJ{frag_counter[0]:04d}'
    digest = hashlib.sha256(text.encode('utf-8')).hexdigest()
    part_count = (len(text) + CELL_CHAR_LIMIT - 1) // CELL_CHAR_LIMIT
    for idx, start in enumerate(range(0, len(text), CELL_CHAR_LIMIT), 1):
        chunks_out.append({
            'fragment_id': frag_id,
            'suite': suite_name,
            'case_id': case_id,
            'message_id': message_id,
            'field': field_name,
            'part': idx,
            'total': part_count,
            'sha256': digest,
            'text': text[start:start + CELL_CHAR_LIMIT],
        })
    return f'【分片:{frag_id}】共{part_count}片（SHA256:{digest[:16]}），完整内容见“完整JSON分片”工作表'


def _verify_workbook_cells(xlsx_path: Path, book: Workbook) -> dict:
    checked = 0
    with zipfile.ZipFile(xlsx_path) as archive:
        for number, sheet in enumerate(book.sheets, 1):
            # 沿用 export_excel_results 的流式 XML 读取，保留资金报表逐格精确比较。
            count = 0
            with archive.open(f'xl/worksheets/sheet{number}.xml') as fp:
                for _, row in ET.iterparse(fp, events=('end',)):
                    if row.tag != f'{{{NS}}}row':
                        continue
                    count += 1
                    if count <= 4:
                        row.clear()
                        continue
                    if count - 4 > len(sheet['rows']):
                        raise ValueError(f"XLSX_ROW_COUNT_MISMATCH:{sheet['name']}")
                    source = sheet['rows'][count - 5]
                    if len(row) != len(sheet['columns']):
                        raise ValueError(f"XLSX_COLUMN_COUNT_MISMATCH:{sheet['name']}")
                    for (key, _), cell in zip(sheet['columns'], row):
                        expected = scalar(source.get(key))
                        if cell.get('t') == 'inlineStr':
                            actual = ''.join(cell.itertext())
                            expected_cmp = None if expected is None else sanitize_xml_text(expected)
                        else:
                            v_el = cell.find(f'{{{NS}}}v')
                            actual = None if v_el is None else float(v_el.text)
                            expected_cmp = expected
                        if actual != expected_cmp:
                            raise ValueError(f"XLSX_CELL_MISMATCH:{sheet['name']}:{key}")
                        checked += 1
                    row.clear()
            if count != len(sheet['rows']) + 4:
                raise ValueError(f"XLSX_ROW_COUNT_MISMATCH:{sheet['name']}")
    with xlsx_path.open('rb') as fp:
        file_sha = hashlib.file_digest(fp, 'sha256').hexdigest()
    return {
        'valid': True,
        'sheets': [s['name'] for s in book.sheets],
        'total_cells': checked,
        'sha256': file_sha,
    }


def _default_format_run_id_coverage(unique_run_ids: set, all_turns) -> str:
    return f'覆盖率 {len(unique_run_ids)}/{len(all_turns)} ({len(unique_run_ids) * 100.0 / len(all_turns):.2f}%)' if all_turns else '-'


def _export_money_reports(
    *,
    output_dir: Path,
    runs_path: Path,
    dsl_path: Path,
    dsl_sha256: str,
    effective_mode: str,
    resolved_url: str,
    dify_app_info: dict,
    workflow_version,
    max_workers: int,
    wall_elapsed_s: float,
    peak_parallel_sessions: int,
    max_intra_concurrency: int,
    intra_violations: int,
    messages_per_session: dict[str, int],
    resumed_cases_count: int,
    resumed_turns_count: int,
    repo_finals: list,
    repo_final_total: int,
    col_cases_total: int,
    repo_turns,
    col_turns,
    all_turns,
    _report_rows,
    logger,
) -> dict:
    """汇总资金跑批逐轮与终态准确率，导出主报、业务报及 Kafka 主题 Excel 并写 summary.json。"""
    root_dir = _facade_attr('ROOT', ROOT)
    workbook_cls = _facade_attr('Workbook', Workbook)
    verify_cells_fn = _facade_attr('_verify_workbook_cells', _verify_workbook_cells)
    fmt_cov_fn = _facade_attr('_format_run_id_coverage', _default_format_run_id_coverage)

    all_lat_ms, repo_lat_ms, col_lat_ms, llm_branch_ms, fast_branch_ms = [], [], [], [], []
    unique_run_ids = set()
    succeeded_messages = blocked_messages = 0
    repo_cp_total = repo_cp_matched = repo_final_matched = 0
    col_cases_passed = col_steps_passed = 0
    col_steps_total = len(col_turns)

    chunk_rows = _report_rows()
    frag_counter = [0]

    # 统计终态逐字段准确率（未完整执行完的会话严禁使用中断前残留状态计入匹配通过）
    annotated_field_checks = 0
    matched_field_checks = 0
    final_field_rows = _report_rows()
    case_incomplete = False
    repo_idx = 0
    for last_turn in repo_turns:
        if last_turn['expected'] is not None:
            repo_cp_total += 1
        if last_turn['comparison']['full_match'] is True:
            repo_cp_matched += 1
        case_incomplete |= last_turn['execution'] != 'succeeded'
        if last_turn['turn_index'] != last_turn['total_turns']:
            continue
        last_mid = last_turn['message']['message_id']
        final_comp = _compare_records(repo_finals[repo_idx], last_turn['actual'])
        repo_idx += 1
        if not case_incomplete and final_comp['full_match'] is True:
            repo_final_matched += 1
        for rec in final_comp['records']:
            exp = rec['expected'] or {}
            act = rec['actual'] or {}
            for fld in FIELDS:
                is_ann = fld in exp
                if not is_ann:
                    is_match = None
                elif case_incomplete:
                    is_match = False
                else:
                    is_match = rec['actual'] is not None and fld in act and exp[fld] == act[fld]
                if is_ann:
                    annotated_field_checks += 1
                    if is_match:
                        matched_field_checks += 1
                exp_val_s = json.dumps(exp.get(fld), ensure_ascii=False) if is_ann else ''
                act_val_s = json.dumps(act.get(fld), ensure_ascii=False) if fld in act else ''
                final_field_rows.append({
                    'case_id': last_turn['case_id'],
                    'record_kind': rec['kind'],
                    'expected_index': rec['expected_index'],
                    'actual_index': rec['actual_index'],
                    'field': fld,
                    'annotated': '是' if is_ann else '否',
                    'expected_value': _chunk_text(
                        exp_val_s,
                        chunks_out=chunk_rows,
                        frag_counter=frag_counter,
                        suite_name='repo_final_fields',
                        case_id=last_turn['case_id'],
                        message_id=last_mid,
                        field_name=f'expected_{fld}',
                    ),
                    'actual_value': _chunk_text(
                        act_val_s,
                        chunks_out=chunk_rows,
                        frag_counter=frag_counter,
                        suite_name='repo_final_fields',
                        case_id=last_turn['case_id'],
                        message_id=last_mid,
                        field_name=f'actual_{fld}',
                    ),
                    'match': '通过' if is_match is True else ('不匹配' if is_match is False else '未标注免评'),
                    'last_workflow_run_id': last_turn['evidence'].get('workflow_run_id') or '',
                })

        case_incomplete = False

    repo_finals.clear()
    col_case_passed = True
    repo_business_rows = _report_rows()
    repo_deal_total = 0
    repo_fast_path_turns = 0
    repo_risk_flagged_turns = 0
    for t in all_turns:
        msg = t['message']
        res = t.get('result') or {}
        ev = t.get('evidence') or {}
        if ev.get('workflow_run_id'):
            unique_run_ids.add(ev['workflow_run_id'])
        if t['execution'] == 'succeeded':
            succeeded_messages += 1
            elapsed = ev.get('elapsed_ms')
            if elapsed:
                all_lat_ms.append(elapsed)
                (repo_lat_ms if t['suite'] == 'repo_context' else col_lat_ms).append(elapsed)
            if elapsed is not None:
                (llm_branch_ms if ev.get('used_llm') is True else fast_branch_ms).append(elapsed)
        elif t['execution'] == 'blocked_after_failed_message':
            blocked_messages += 1
        if t['suite'] == 'collateral_context':
            col_steps_passed += int(bool(t['passed']))
            col_case_passed &= bool(t['passed'])
            if t['turn_index'] == t['total_turns']:
                col_cases_passed += int(col_case_passed)
                col_case_passed = True
        p_trace = ev.get('parser_trace') or {'fast_path': effective_mode != 'dify'}
        r_flags = ev.get('review_flags') or []
        if bool(p_trace.get('fast_path', True)):
            repo_fast_path_turns += 1
        if r_flags or p_trace.get('risk_flags'):
            repo_risk_flagged_turns += 1
        repo_deal_total += len(res.get('deal_results') or ())
        b_rows = ev.get('business_rows')
        if b_rows is None:
            b_rows = build_repo_business_rows(res, message=msg, parser_trace=p_trace, review_flags=r_flags)
        suite_cn = '回购多轮上下文' if t.get('suite') == 'repo_context' else '验券对券专项'
        speaker_lbl = '我方' if msg.get('message_direction') == 'sent' else '对方'
        for b_it in b_rows:
            repo_business_rows.append({
                'suite_cn': suite_cn,
                'case_id': t['case_id'],
                'turn_index': t['turn_index'],
                'speaker_role': speaker_lbl,
                'raw_text': str(msg.get('raw_text') or '')[:CELL_CHAR_LIMIT],
                **b_it,
            })

    lat_overall = _latency_stats(all_lat_ms)
    lat_repo = _latency_stats(repo_lat_ms)
    lat_col = _latency_stats(col_lat_ms)
    lat_llm = _latency_stats(llm_branch_ms)
    lat_fast = _latency_stats(fast_branch_ms)

    # 构建 Excel 多工作表报表
    wb = workbook_cls('华夏理财资金语料跑批解析结果')
    src_note = (
        f"执行模式: {effective_mode} | Dify应用: {dify_app_info.get('name') or '本地DSL/repo_parser'} | "
        f"DSL: dify/huaxia-context.yml (SHA256:{dsl_sha256[:16]})"
    )

    summary_sheet_rows = [
        {'category': '全局规模', 'metric': '执行引擎模式', 'value': effective_mode, 'note': resolved_url or 'dify/huaxia-context.yml 本地节点'},
        {'category': '全局规模', 'metric': '总评测会话数', 'value': repo_final_total + col_cases_total, 'note': f'多轮回购询价 {repo_final_total} 组 + 验券对券专项 {col_cases_total} 组'},
        {'category': '全局规模', 'metric': '总消息轮次数', 'value': len(all_turns), 'note': f'回购上下文 {len(repo_turns)} 条 + 验券专项 {len(col_turns)} 条'},
        {'category': '全局规模', 'metric': '唯一 workflow_run_id 数量', 'value': len(unique_run_ids), 'note': fmt_cov_fn(unique_run_ids, all_turns)},
        {'category': '并发与串行审计', 'metric': '配置跨会话工作线程数', 'value': max_workers, 'note': '跨不同会话并行调用 Dify，同一会话互斥串行'},
        {'category': '并发与串行审计', 'metric': '实测峰值并行会话数', 'value': peak_parallel_sessions, 'note': f'独立会话总数 {len(messages_per_session)} 个'},
        {'category': '并发与串行审计', 'metric': '同会话最大并发度 / 乱序违例', 'value': f'{max_intra_concurrency} / {intra_violations}', 'note': '0 违例代表同会话严格按 m1->m2->m3 串行传递状态'},
        {'category': '耗时与吞吐', 'metric': '端到端总挂钟耗时 (s)', 'value': wall_elapsed_s, 'note': f'单消息累计串行耗时 {round(sum(all_lat_ms)/1000.0, 3)} s'},
        {'category': '耗时与吞吐', 'metric': '全量单消息平均 / P50 / P95 (ms)', 'value': f"{lat_overall['mean_ms']} / {lat_overall['p50_ms']} / {lat_overall['p95_ms']}", 'note': f"Min={lat_overall['min_ms']} ms, Max={lat_overall['max_ms']} ms"},
        {'category': '耗时与吞吐', 'metric': '大模型推理分支条数 / P50 (ms)', 'value': f"{lat_llm['count']} 条 / {lat_llm['p50_ms']} ms", 'note': f"Mean={lat_llm['mean_ms']} ms, P95={lat_llm['p95_ms']} ms"},
        {'category': '耗时与吞吐', 'metric': '快速规则沙箱分支条数 / P50 (ms)', 'value': f"{lat_fast['count']} 条 / {lat_fast['p50_ms']} ms", 'note': f"Mean={lat_fast['mean_ms']} ms, P95={lat_fast['p95_ms']} ms"},
        {'category': '全局规模', 'metric': '业务可感知解析记录数 / 独立成交记录数', 'value': f"{len(repo_business_rows)} 条 / 成交 {repo_deal_total} 笔", 'note': f'纯规则直出 {repo_fast_path_turns}/{len(all_turns)} 轮 | 冲突风险标记 {repo_risk_flagged_turns} 轮'},
        {'category': '客观准确率', 'metric': '多轮回购逐消息检查点准确率', 'value': f"{repo_cp_matched}/{repo_cp_total} ({round(repo_cp_matched*100.0/max(1, repo_cp_total), 2)}%)", 'note': '严格比对每轮 API 返回的公开 current_results 全部金标字段与状态'},
        {'category': '客观准确率', 'metric': '多轮回购会话终态完整匹配率', 'value': f"{repo_final_matched}/{repo_final_total} ({round(repo_final_matched*100.0/max(1, repo_final_total), 2)}%)", 'note': '覆盖正回购、逆回购、多户拆单、跨日昨日更正、重复投递幂等、改价改量、撤单'},
        {'category': '客观准确率', 'metric': '终态已标注业务字段级准确率', 'value': f"{matched_field_checks}/{annotated_field_checks} ({round(matched_field_checks*100.0/max(1, annotated_field_checks), 2)}%)", 'note': '逐笔逐字段（本方户/方向/期限/金额/利率/对手户/状态）严格核对'},
        {'category': '客观准确率', 'metric': '验券对券与质押折扣专项通过率', 'value': f"会话 {col_cases_passed}/{col_cases_total} ({round(col_cases_passed*100.0/max(1, col_cases_total), 2)}%) | 轮次 {col_steps_passed}/{col_steps_total}", 'note': '覆盖验券/对券/兑券、95折/打折-10/93.37/92%精度、缺图待复核与短回复关联'},
    ]
    wb.sheet(
        '跑批统计汇总',
        [
            ('category', '统计维度'),
            ('metric', '指标名称'),
            ('value', '实测数值'),
            ('note', '审计与口径说明'),
        ],
        summary_sheet_rows,
        note='华夏理财资金语料（多轮回购询价 + 验券对券质押折扣）真实 Dify 1.18 工作流跑批汇总。',
        source=src_note,
        freeze=2,
    )
    repo_biz_cols = [
        ('suite_cn', '测试集'),
        ('case_id', '会话/用例ID'),
        ('turn_index', '轮次'),
        ('speaker_role', '发言方'),
        ('raw_text', '消息原文'),
        *REPO_BUSINESS_COLUMNS,
    ]
    repo_biz_note = (
        '精简资金业务可感知解析表：仅保留意图分类(行情/询价/成交)、子意图、我方方向/回购方向、期限、'
        '我方与对手方报价(%)/报量(万)、独立成交ID(rd-... 与询价ID i-... 完全隔离)、成交量/成交利率、本方户/对手方/清算速度/押券要求、执行路径与冲突风险标记。'
    )
    empty_biz_placeholder = [{'suite_cn': '-', 'case_id': '-', 'turn_index': 0, 'speaker_role': '-', 'raw_text': '无业务事件', 'intent_category': '-', 'sub_intent': '-', 'our_direction': '', 'repo_direction': '', 'tenor': '', 'our_rate_pct': None, 'our_amount_wan': None, 'counter_rate_pct': None, 'counter_amount_wan': None, 'deal_id': '', 'inquiry_id': '', 'deal_amount_wan': None, 'deal_rate_pct': None, 'our_account': '', 'counterparty_name': '', 'settlement_speed': '', 'collateral_summary': '', 'fast_path_label': '', 'risk_flags_text': ''}]
    wb.sheet(
        '业务可感知解析结果',
        repo_biz_cols,
        repo_business_rows or empty_biz_placeholder,
        note=repo_biz_note,
        source=src_note,
        freeze=4,
    )

    repo_detail_rows = _report_rows()
    for t in repo_turns:
        msg = t['message']
        res = t['result']
        diffs = [r for r in t['comparison']['records'] if not r['match']]
        raw_res_json = json.dumps(res, ensure_ascii=False)
        inq_sum = _fmt_inquiry_summary(t['actual'])
        exp_sum = _fmt_inquiry_summary(t['expected'] or [])
        diffs_s = json.dumps(diffs, ensure_ascii=False) if diffs else ''
        repo_detail_rows.append({
            'case_id': t['case_id'],
            'turn_index': t['turn_index'],
            'message_id': msg['message_id'],
            'direction': msg['message_direction'],
            'sender_id': msg['sender_id'],
            'message_time': msg['message_time'],
            'raw_text': _chunk_text(
                str(msg['raw_text'] or ''),
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='raw_text',
            ),
            'execution': t['execution'],
            'processing_status': res.get('processing_status', ''),
            'intents': ','.join(res.get('message_intents', [])),
            'inquiry_summary': _chunk_text(
                inq_sum,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='inquiry_summary',
            ),
            'expected_summary': _chunk_text(
                exp_sum,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='expected_summary',
            ),
            'checkpoint_match': '通过' if t['comparison']['full_match'] is True else ('不匹配' if t['comparison']['full_match'] is False else '无金标'),
            'differences': _chunk_text(
                diffs_s,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='differences',
            ),
            'elapsed_ms': t['evidence'].get('elapsed_ms'),
            'workflow_run_id': t['evidence'].get('workflow_run_id') or '',
            'result_json': _chunk_text(
                raw_res_json,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='repo_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='result_json',
            ),
        })
    wb.sheet(
        '多轮回购逐消息解析明细',
        [
            ('case_id', '用例ID'),
            ('turn_index', '轮次'),
            ('message_id', '消息ID'),
            ('direction', '收发方向'),
            ('sender_id', '发送方'),
            ('message_time', '消息时间'),
            ('raw_text', '原始聊天语料'),
            ('execution', '执行状态'),
            ('processing_status', '业务处理状态'),
            ('intents', '识别意图'),
            ('inquiry_summary', '实际解析活跃询价单快照'),
            ('expected_summary', '独立人工金标预期快照'),
            ('checkpoint_match', '逐轮核对结论'),
            ('differences', '字段差异明细'),
            ('elapsed_ms', '端到端耗时(ms)'),
            ('workflow_run_id', 'Dify Workflow Run ID'),
            ('result_json', '完整返回JSON'),
        ],
        repo_detail_rows,
        note='仅根据每条消息 Dify 公开返回的 current_results 与独立金标逐轮比对，内部 state 不参与评分。',
        source=src_note,
        freeze=3,
    )

    wb.sheet(
        '终态逐笔逐字段核对',
        [
            ('case_id', '用例ID'),
            ('record_kind', '记录匹配类型'),
            ('expected_index', '金标笔序'),
            ('actual_index', '实际笔序'),
            ('field', '核对字段'),
            ('annotated', '金标是否标注'),
            ('expected_value', '金标预期值'),
            ('actual_value', 'Dify实际解析值'),
            ('match', '核对结论'),
            ('last_workflow_run_id', '终态Run ID'),
        ],
        final_field_rows,
        note='对 27 组多轮会话终态的每一笔回购询价逐字段核验（含本方户、借出方向、正逆回购、期限、金额、利率、对手户与状态）。',
        source=src_note,
        freeze=2,
    )

    col_detail_rows = _report_rows()
    for t in col_turns:
        msg = t['message']
        res = t['result']
        col_recs = res.get('collateral_results', [])
        col_json_s = json.dumps(col_recs, ensure_ascii=False)
        mismatches_s = '; '.join(t['mismatches'])
        col_detail_rows.append({
            'case_id': t['case_id'],
            'title': t['title'],
            'turn_index': t['turn_index'],
            'message_id': msg['message_id'],
            'direction': msg['message_direction'],
            'raw_text': _chunk_text(
                str(msg['raw_text'] or ''),
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='collateral_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='raw_text',
            ),
            'execution': t['execution'],
            'processing_status': res.get('processing_status', ''),
            'collateral_count': len(col_recs),
            'collateral_json': _chunk_text(
                col_json_s,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='collateral_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='collateral_json',
            ),
            'passed': '通过' if t['passed'] else '不通过',
            'mismatches': _chunk_text(
                mismatches_s,
                chunks_out=chunk_rows,
                frag_counter=frag_counter,
                suite_name='collateral_context',
                case_id=t['case_id'],
                message_id=msg['message_id'],
                field_name='mismatches',
            ),
            'elapsed_ms': t['evidence'].get('elapsed_ms'),
            'workflow_run_id': t['evidence'].get('workflow_run_id') or '',
        })
    wb.sheet(
        '验券对券专项验证明细',
        [
            ('case_id', '专项用例ID'),
            ('title', '测试场景标题'),
            ('turn_index', '轮次'),
            ('message_id', '消息ID'),
            ('direction', '方向'),
            ('raw_text', '原始语料'),
            ('execution', '执行状态'),
            ('processing_status', '处理状态'),
            ('collateral_count', '公开验券记录数'),
            ('collateral_json', '验券对券与折扣解析结果JSON'),
            ('passed', '契约断言结论'),
            ('mismatches', '差异项'),
            ('elapsed_ms', '端到端耗时(ms)'),
            ('workflow_run_id', 'Dify Workflow Run ID'),
        ],
        col_detail_rows or [{'case_id': '-', 'title': '未执行验券专项', 'turn_index': 0, 'message_id': '-', 'direction': '-', 'raw_text': '-', 'execution': '-', 'processing_status': '-', 'collateral_count': 0, 'collateral_json': '[]', 'passed': '-', 'mismatches': '', 'elapsed_ms': 0.0, 'workflow_run_id': ''}],
        note='验证资金场景下验券/对券/兑券请求、逐券通过/不通过、折扣率精度（95折/打折-10/93.37/92%）、缺图待复核及跨轮「券都过了」上下文绑定。',
        source=src_note,
        freeze=2,
    )

    wb.sheet(
        '完整JSON分片',
        [
            ('fragment_id', '分片ID'),
            ('suite', '所属测试集'),
            ('case_id', '用例ID'),
            ('message_id', '消息ID'),
            ('field', '来源字段'),
            ('part', '片序'),
            ('total', '总片数'),
            ('sha256', '完整文本SHA256'),
            ('text', '无损JSON分片内容'),
        ],
        chunk_rows or [{'fragment_id': 'NONE', 'suite': '-', 'case_id': '-', 'message_id': '-', 'field': '-', 'part': 1, 'total': 1, 'sha256': '-', 'text': '本轮无超过30000字符的超长单元格'}],
        note='用于无损保存超过 Excel 单格字符上限的 JSON 内容。',
        source=src_note,
        freeze=2,
    )

    use_english_output = (os.environ.get('HUAXIA_ENGLISH_OUTPUT') or '').strip().lower() in ('1', 'true', 'yes')
    report_xlsx, xlsx_verify = publish_workbook(
        output_dir / ('money_market_message_results.xlsx' if use_english_output else '资金语料_逐消息解析结果.xlsx'),
        wb.save, lambda path: verify_cells_fn(path, wb),
    )

    wb_biz = workbook_cls('华夏理财资金业务可感知解析结果')
    wb_biz.sheet(
        '跑批统计汇总',
        [
            ('category', '统计维度'),
            ('metric', '指标名称'),
            ('value', '实测数值'),
            ('note', '审计与口径说明'),
        ],
        summary_sheet_rows,
        note=repo_biz_note,
        source=src_note,
        freeze=2,
    )
    wb_biz.sheet(
        '业务可感知解析结果',
        repo_biz_cols,
        repo_business_rows or empty_biz_placeholder,
        note=repo_biz_note,
        source=src_note,
        freeze=4,
    )
    biz_report_xlsx, biz_xlsx_verify = publish_workbook(
        output_dir / ('money_market_business_results.xlsx' if use_english_output else '资金语料_业务可感知解析结果.xlsx'),
        wb_biz.save, lambda path: verify_cells_fn(path, wb_biz),
    )

    def _rel_or_name(p: Path) -> str:
        try:
            return p.resolve().relative_to(root_dir.resolve()).as_posix()
        except ValueError:
            return p.name

    summary = {
        'generated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'execution_mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_app_name': dify_app_info.get('name') if dify_app_info else None,
        'workflow_id': workflow_version.workflow_id if effective_mode == 'dify' else None,
        'workflow_dsl': _rel_or_name(dsl_path),
        'workflow_dsl_version': '0.7.0 (Dify 1.18)',
        'workflow_sha256': dsl_sha256,
        'total_cases': repo_final_total + col_cases_total,
        'total_messages': len(all_turns),
        'succeeded_messages': succeeded_messages,
        'failed_messages': len(all_turns) - succeeded_messages,
        'blocked_messages': blocked_messages,
        'resumed_cases': resumed_cases_count,
        'resumed_messages': resumed_turns_count,
        'unique_workflow_run_ids': len(unique_run_ids),
        'wall_elapsed_seconds': wall_elapsed_s,
        'cumulative_request_seconds': round(sum(all_lat_ms) / 1000.0, 3),
        'concurrency_audit': {
            'max_workers': max_workers,
            'total_sessions': len(messages_per_session),
            'total_messages': len(all_turns),
            'peak_parallel_sessions': peak_parallel_sessions,
            'max_intra_session_concurrency': max_intra_concurrency,
            'intra_session_violations': intra_violations,
        },
        'latency_distribution': {
            'overall': lat_overall,
            'repo_context_suite': lat_repo,
            'collateral_context_suite': lat_col,
            'llm_branch': lat_llm,
            'fast_branch': lat_fast,
        },
        'accuracy_summary': {
            'repo_context_cases': repo_final_total,
            'repo_context_final_matched': repo_final_matched,
            'repo_context_final_pass_rate_pct': round(repo_final_matched * 100.0 / max(1, repo_final_total), 2),
            'repo_checkpoints_total': repo_cp_total,
            'repo_checkpoints_matched': repo_cp_matched,
            'repo_checkpoints_pass_rate_pct': round(repo_cp_matched * 100.0 / max(1, repo_cp_total), 2),
            'annotated_final_fields_total': annotated_field_checks,
            'annotated_final_fields_matched': matched_field_checks,
            'annotated_final_fields_pass_rate_pct': round(matched_field_checks * 100.0 / max(1, annotated_field_checks), 2),
            'collateral_cases_total': col_cases_total,
            'collateral_cases_passed': col_cases_passed,
            'collateral_cases_pass_rate_pct': round(col_cases_passed * 100.0 / max(1, col_cases_total), 2) if col_cases_total else 100.0,
            'collateral_turns_total': col_steps_total,
            'collateral_turns_passed': col_steps_passed,
            'collateral_turns_pass_rate_pct': round(col_steps_passed * 100.0 / max(1, col_steps_total), 2) if col_steps_total else 100.0,
        },
        'outputs': {
            'runs_jsonl': _rel_or_name(runs_path),
            'report_xlsx': _rel_or_name(report_xlsx),
            'business_report_xlsx': _rel_or_name(biz_report_xlsx),
            'batch_log': _rel_or_name(output_dir / 'money-batch.log'),
        },
        'business_summary': {
            'total_business_rows': len(repo_business_rows),
            'total_repo_deals': repo_deal_total,
            'fast_path_turns': repo_fast_path_turns,
            'risk_flagged_turns': repo_risk_flagged_turns,
        },
        'verification': {
            'report_xlsx': xlsx_verify,
            'business_report_xlsx': biz_xlsx_verify,
        },
    }
    # 按 Kafka Topic 表结构导出（每个 Topic 一张 sheet，每行一条报文）；失败不影响跑批主产物
    try:
        kafka_report = export_money_kafka_workbook(
            all_turns,
            output_dir / (KAFKA_XLSX_NAME_EN if use_english_output else KAFKA_XLSX_NAME),
            mq_source='auto',
            batch_summary=summary,
            source_label=_rel_or_name(runs_path),
        )
        summary['outputs']['kafka_topic_report_xlsx'] = _rel_or_name(Path(kafka_report['file_abs']))
        summary['verification']['kafka_topic_report_xlsx'] = kafka_report['xlsx_verification']
        summary['kafka_topic_summary'] = {
            k: kafka_report[k]
            for k in ('mq_source', 'mq_source_note', 'topic_counts', 'bond_rows', 'row_reconciliation',
                      'missing_doc_fields', 'extra_fields', 'validation_issues', 'validation_issue_rules', 'rebuild_errors')
        }
    except Exception as exc:  # noqa: BLE001
        logger.exception('kafka_topic_export_failed')
        summary['kafka_topic_summary'] = {'error': f'{type(exc).__name__}: {str(exc)[:300]}'}
    (output_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    logger.info(
        'money_batch_finished | mode=%s cases=%d msgs=%d repo_cp=%d/%d repo_final=%d/%d col=%d/%d wall_s=%.3f',
        effective_mode,
        summary['total_cases'],
        summary['total_messages'],
        repo_cp_matched,
        repo_cp_total,
        repo_final_matched,
        repo_final_total,
        col_cases_passed,
        col_cases_total,
        wall_elapsed_s,
    )
    return summary
