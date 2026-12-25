#!/usr/bin/env python3
"""现券（Spot Bond）结构化 JSONL 跑批与逐消息 Excel 结果表导出工具。

终端八列 Excel 请用 scripts/run_terminal_batch.py，直接复用测试台的身份、会话和工作流。

执行逻辑：
1. 默认调用已发布的现券 Dify 工作流，按会话顺序执行上下文解析并采用工作流业务行。
2. 输出落盘产物（默认目录 `outputs/现券语料跑批结果/`）：
   - `runs.jsonl`：1,138 条逐消息完整结构化输入输出与耗时证据；
   - `summary.json`：按 sheet、意图、L1-L5 上下文归属、非标数字识别、报价修改、成交明细的统计汇总；
   - `现券语料_逐消息解析结果.xlsx`：与资金测试结果表同风格的格式化多 Sheet 报告（含跑批统计汇总、逐消息解析明细、
     case1.0/2.0/3.0多轮上下文演进对照、逐笔格式化报价明细、报价修改与非标数字明细、成交与二次确认明细、完整JSON分片）；
   - `现券语料验证场景_原表附逐消息解析结果.xlsx`：在原始 Excel 7 个工作表每条语料行右侧无损追加本轮逐消息解析列。
   - `现券语料_业务可感知解析结果.xlsx`：按意图大类拆表（跑批统计汇总 / 批量报价 / 询价 / 成交 / 批量语料解析原文 / 消息覆盖核对），
     字段说明见 docs/现券业务可感知结果Excel说明.md；不重跑时可用 scripts/export_spot_business_excel.py 从 runs.jsonl 离线重导。
   - `batch_corpus_runs.jsonl`：datasets/spot_bond/批量语料解析原文.xlsx 逐条批量报价解析的原始结果（--skip-batch-corpus 跳过）。
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.bond_parser import (  # noqa: E402, F401
    BOND_BUSINESS_COLUMNS,
    build_bond_business_rows,
    build_bond_parser_driver,
)
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder, reported_quotes  # noqa: E402, F401
from huaxia.bond_parser.pipeline import _overlay_es_onto_workflow_rows, parse_spot_workflow  # noqa: E402, F401
from huaxia.context_client import (  # noqa: E402, F401
    DIFY_QUOTA_EXHAUSTED,
    DifyContextClient,
    DifyRunError,
    is_dify_quota_exhausted,
    workflow_used_model,
)
from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402, F401
from huaxia.parser_images import available_images  # noqa: E402, F401
from huaxia.session_dispatcher import (  # noqa: E402, F401
    SessionParallelDispatcher,
    bind_session_scope,
    derive_session_key,
    make_spot_bond_step_handler,
)
from huaxia.terminal_messages import history_message  # noqa: E402, F401
from huaxia.workflow_candidates import effective_ocr_message  # noqa: E402, F401
from huaxia.workflow_wire import validate_workflow_identity  # noqa: E402, F401
from scripts.batch_checkpoint import (  # noqa: E402, F401
    BatchWorkflowVersion,
    ReportRows,
    append_row,
    bind_checkpoint_version,
    digest,
    exclusive_batch_output,
    iter_rows,
    parser_identity,
    prepare_append,
    publish_workbook,
    read_row,
)
from scripts.build_and_test_multi_quote_single_reply import (  # noqa: E402, F401
    build_cases as build_mq_cases,
    evaluate_cases as evaluate_mq_cases,
)
from scripts.export_excel_results import NS, RNS, Workbook, colname  # noqa: E402, F401
from scripts.export_spot_business_excel import (  # noqa: E402, F401
    DEFAULT_BATCH_CORPUS,
    SpotBatchClient,
    batch_identity_profile,
    make_fuzzy_service,
    read_batch_corpus,
    run_batch_corpus,
    write_spot_business_workbook,
)
from scripts.spot_batch.checkpoint import (  # noqa: E402, F401
    _HEAVY_PROJECTION_SKIP_KEYS,
    _RESUME_PARTIAL_FILENAME,
    _RESUME_STATE_FILENAME,
    _SPOT_CHECKPOINT_SCHEMA_VERSION,
    _STATE_HEADER,
    _extract_projection_state,
    _load_saved_spot_checkpoints,
    _load_saved_spot_steps,
    _normalize_digest_value,
    _restore_step_result_proof,
    _spot_content_type,
    _spot_header,
    _spot_message_input_digest,
    _spot_options_digest,
    _spot_record_valid,
    _spot_wire_message,
    _write_resume_state_atomic,
)
from scripts.spot_batch.client import (  # noqa: E402, F401
    CELL_CHAR_LIMIT,
    SpotBondDifyClient,
    _close_quietly,
    _compile_dify_pre_node,
    _load_simple_env,
    _parse_simple_env_value,
    _rel_or_name,
    _setup_batch_logger,
    yaml,
)
from scripts.spot_batch.excel_export import (  # noqa: E402, F401
    _annotate_sheet,
    _annotation_values,
    _append_results_to_original_workbook,
    _chunk_text,
    _export_spot_workbooks,
    _fmt_amendment_line,
    _fmt_deal_line,
    _fmt_inquiry_line,
    _fmt_quote_line,
    _fmt_shorthand_line,
    _original_sheet_bounds,
    verify_xlsx,
)
from scripts.spot_batch.reporting import (  # noqa: E402, F401
    _build_final_summary,
    _build_quota_abort_summary,
    _build_summary_rows,
    _build_walkthrough_specs,
    _project_runs_and_collect_rows,
)
from scripts.spot_batch.runner import (  # noqa: E402, F401
    _apply_ocr_es_overlay,
    run_batch,
    run_spot_bond_sessions,
)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description='华夏理财现券 JSONL 跑批工具。终端八列 Excel 请用 scripts/run_terminal_batch.py --domain spot_bond。'
    )
    parser.add_argument('--env-file', type=Path, help='可选环境变量配置文件（如 spot-bond.env 或 msg_receiver.env）')
    parser.add_argument(
        '--mode',
        choices=('dify', 'bond_parser'),
        default='dify',
        help='执行模式：dify=调用已发布的 Dify 1.18 工作流接口（默认，已禁止本地 DSL 降级）；bond_parser=独立现券解析引擎',
    )
    parser.add_argument('--dify-base-url', help='已发布现券 Dify 1.18 应用 API 地址（含 /v1，如 http://127.0.0.1:8080/v1）')
    parser.add_argument('--dify-api-key', help='已发布现券 Dify 1.18 应用 API Key（app-...，可灵活指向任意现券工作流）')
    parser.add_argument('--dify-workflow-name', help='可选：期望核验的已发布 Dify 应用名称')
    parser.add_argument('--dify-workflow-id', help='指定已发布工作流编号。应用信息缺少编号时，续跑需指定编号才能复用历史结果')
    parser.add_argument('--strict-workflow-name', action='store_true', help='严格要求远端 Dify 应用名称与期望名称完全一致（默认仅提示不阻断）')
    parser.add_argument('--dsl-path', type=Path, help='可选：自定义本地 Dify 1.18 工作流 YAML 路径（默认 dify/huaxia-spot-bond-context.yml）')
    parser.add_argument('--timeout', type=int, default=None, help='单次 Dify HTTP 调用超时秒数（默认读取 DIFY_SPOT_BOND_TIMEOUT_SECONDS 或 300）')
    parser.add_argument('--workers', type=int, default=None, help='跨会话并发工作线程数（默认读取 PARSE_WORKERS 或 8；同一会话内部始终严格串行）')
    parser.add_argument('--messages', type=Path, help='待跑批的结构化消息 JSONL 路径（默认 datasets/spot_bond/messages.jsonl）')
    parser.add_argument('--sheet', help='可选：仅跑批指定工作表名称（如 "全流程3.0case" 或 "case1.0-0401"）')
    parser.add_argument('--limit', type=int, help='可选：仅取前 N 条消息进行快速联调冒烟')
    parser.add_argument('--skip-multi-quote-eval', action='store_true', help='跳过附加的 20 组多报价单券回复专项验证')
    parser.add_argument('--resume', action='store_true', help='从 resume_state.json 或中断检查点复用输入、顺序、工作流一致且完整成功的会话')
    parser.add_argument(
        '--batch-corpus',
        type=Path,
        default=DEFAULT_BATCH_CORPUS,
        help='批量语料 xlsx，支持行方“批量语料”页的“原始语料”列或单独的 Sheet1 A 列。每条消息独立解析并写入“批量语料解析原文”页',
    )
    parser.add_argument('--skip-batch-corpus', action='store_true', help='不跑批量语料解析原文')
    parser.add_argument(
        '--output-dir',
        default=str(ROOT / 'outputs/现券语料跑批结果'),
        help='输出目录路径（默认 outputs/现券语料跑批结果）',
    )
    args = parser.parse_args(argv)
    if args.env_file:
        _load_simple_env(args.env_file)
    elif (ROOT / 'spot-bond.env').is_file():
        _load_simple_env(ROOT / 'spot-bond.env')
    eff_workers = args.workers if args.workers is not None else int(os.environ.get('PARSE_WORKERS') or '8')
    eff_timeout = args.timeout if args.timeout is not None else int(os.environ.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS') or '300')
    summary = run_batch(
        Path(args.output_dir),
        max_workers=max(1, min(64, eff_workers)),
        mode=args.mode,
        dify_base_url=args.dify_base_url,
        dify_api_key=args.dify_api_key,
        dify_workflow_name=args.dify_workflow_name,
        dify_workflow_id=args.dify_workflow_id,
        strict_workflow_name=args.strict_workflow_name,
        dify_timeout=eff_timeout,
        dsl_file=args.dsl_path,
        messages_file=args.messages,
        sheet_filter=args.sheet,
        limit=args.limit,
        run_multi_quote_eval=not args.skip_multi_quote_eval,
        resume=args.resume,
        batch_corpus_file=None if args.skip_batch_corpus else args.batch_corpus,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if summary.get('quota_exhausted'):
        print(
            f'{DIFY_QUOTA_EXHAUSTED}: 检测到 Dify 额度耗尽，已中止剩余批次，已完成进度已保留，补充额度后请加 --resume 续跑。',
            file=sys.stderr,
        )
        return 2
    return int(bool(summary.get('failed_messages') or summary.get('failed_corpus_rows')))


if __name__ == '__main__':
    raise SystemExit(main())
