#!/usr/bin/env python3
"""资金（Money Market）多轮上下文与验券专项测试集批量解析跑批与逐消息 Excel 结果表导出工具（100% 纯标准库）。

支持两种执行模式：
1. `--mode dify`（或配置了 `DIFY_MONEY_BASE_URL` + `DIFY_MONEY_API_KEY` 时的 `--mode auto`）：
   按“不同会话多线程并发、同一会话内部严格串行”调用已发布的 Dify 1.18 资金工作流接口（`/v1/workflows/run`），
   完整记录每条消息的真实 `workflow_run_id`、端到端耗时、逐消息检查点核对与终态核对结果。
2. `--mode repo_parser` 使用显式指定的资金解析器。离线 DSL 不作为真实工作流跑批结果。

评测范围：
- 主集：`datasets/context/cases.jsonl`（27 组多轮回购询价上下文金标会话，共 222 条逐消息检查点）；
- 专项集：`datasets/collateral-context-20261116.jsonl`（14 组验券/对券/兑券与质押折扣上下文案例，共 18 轮消息）。

输出产物（默认目录 `outputs/资金语料跑批结果/`）：
- `资金语料_逐消息解析结果.xlsx`：5 张格式化工作表（跑批统计汇总、多轮回购逐消息解析明细、终态逐笔逐字段核对、验券对券专项验证明细、完整JSON分片），并执行全单元格 ZIP/XML 回读校验；
- `资金语料_Kafka主题解析结果.xlsx`：按 Kafka Topic 表结构导出（huaxia.repo.quote / deal（询价、成交两张）/ collateral.match / collateral.verify / message），
  每行一条真实报文，另有跑批统计汇总、券明细、字段对账、报文校验；可用 scripts/export_money_kafka_excel.py 从 runs.jsonl 离线重导；
- `runs.jsonl`：全部消息的完整输入、输出、`workflow_run_id` 与耗时证据流水；
- `runs.resume.jsonl` 保存续跑校验摘要，须与同目录的 `runs.jsonl` 配套使用。
- `summary.json`：规模、并发与同会话串行 0 违例审计、分层耗时分布与客观准确率汇总；
- `money-batch.log`：按线程与会话打印的详尽跑批日志。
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

from huaxia.context_client import (  # noqa: E402, F401
    DIFY_QUOTA_EXHAUSTED,
    DifyContextClient,
    is_dify_quota_exhausted,
    workflow_used_model,
)
from huaxia.context_engine import _scope_date, validate_deal_condition_rule  # noqa: E402, F401
from huaxia.conversation_storage import (  # noqa: E402, F401
    money_turn_input,
    money_write_day,
    physical_reference,
    rejected_reference,
    repo_parser_state,
    same_private_source,
    state_peer_conflict,
)
from huaxia.identity import build_identity_profile_from_env  # noqa: E402, F401
from huaxia.msg_receiver_service import get_or_compile_dsl_executor  # noqa: E402, F401
from huaxia.parser_images import available_images  # noqa: E402, F401
from huaxia.repo_parser import (  # noqa: E402, F401
    REPO_BUSINESS_COLUMNS,
    build_repo_business_rows,
    build_repo_parser_driver,
)
from huaxia.repo_parser.fuzzy_enrichment import enrich_authoritative_ocr_result  # noqa: E402, F401
from huaxia.repo_parser.money_rows import validate_money_workflow_rows  # noqa: E402, F401
from huaxia.repo_parser.ocr_projection import complete_ocr_rows  # noqa: E402, F401
from huaxia.repo_parser.rules import sync_repo_deals  # noqa: E402, F401
from huaxia.repo_parser.targets import money_effect_blocked  # noqa: E402, F401
from huaxia.terminal_messages import history_message  # noqa: E402, F401
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates  # noqa: E402, F401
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
from scripts.export_excel_results import NS, Workbook, sanitize_xml_text, scalar  # noqa: E402, F401
from scripts.export_money_kafka_excel import (  # noqa: E402, F401
    DEFAULT_FILE_NAME as KAFKA_XLSX_NAME,
    DEFAULT_FILE_NAME_EN as KAFKA_XLSX_NAME_EN,
    attach_runtime_repo_mq,
    build_local_fuzzy_service,
    export_money_kafka_workbook,
    retain_batch_bond_lookup,
)
from scripts.money_batch.checkpoint import (  # noqa: E402, F401
    _MONEY_INDEX,
    _MoneyTurns,
    _load_saved_money_turns,
    _money_checkpoint,
    _publish_money_turns,
)
from scripts.money_batch.client import (  # noqa: E402, F401
    BUSINESS_FIELDS,
    CELL_CHAR_LIMIT,
    FIELDS,
    MESSAGE_FIELDS,
    MoneyMarketDifyClient,
    _BatchQuotaExhausted,
    _close_quietly,
    _load_simple_env,
    _parse_simple_env_value,
    _setup_batch_logger,
)
from scripts.money_batch.excel_export import (  # noqa: E402, F401
    _chunk_text,
    _export_money_reports,
    _verify_workbook_cells,
)
from scripts.money_batch.runner import run_batch  # noqa: E402, F401
from scripts.money_batch.scoring import (  # noqa: E402, F401
    _case_input,
    _compare_records,
    _core_message,
    _equivalent,
    _extract_fields,
    _fmt_inquiry_summary,
    _latency_stats,
    _percentile,
    _remember_message,
    _scope,
    _score_collateral_step,
    _security_blocked_audit_result,
)


def _format_run_id_coverage(unique_run_ids: set, all_turns) -> str:
    """动态计算汇总页 workflow_run_id 覆盖率文案。"""
    return f'覆盖率 {len(unique_run_ids)}/{len(all_turns)} ({len(unique_run_ids) * 100.0 / len(all_turns):.2f}%)' if all_turns else '-'


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='华夏理财资金语料 Dify 1.18 跨会话并发 / 同会话串行批量解析跑批工具（纯标准库）')
    parser.add_argument('--env-file', type=Path, help='可选环境变量配置文件（如 money-batch.env 或 msg_receiver.env）')
    parser.add_argument(
        '--mode',
        choices=('dify', 'repo_parser'),
        default='dify',
        help='执行模式：dify=调用已发布的资金 Dify 1.18 工作流接口（默认，已禁止本地 DSL 降级）；repo_parser=独立资金解析引擎',
    )
    parser.add_argument('--dify-base-url', help='已发布资金 Dify 1.18 应用 API 地址（含 /v1，如 http://127.0.0.1:18094/v1）')
    parser.add_argument('--dify-api-key', help='已发布资金 Dify 1.18 应用 API Key（app-...，可灵活指向任意资金工作流）')
    parser.add_argument('--dify-workflow-name', help='可选：期望核验的已发布 Dify 应用名称')
    parser.add_argument('--dify-workflow-id', help='指定已发布工作流编号。应用信息缺少编号时，续跑需指定编号才能复用历史结果')
    parser.add_argument('--strict-workflow-name', action='store_true', help='严格要求远端 Dify 应用名称与期望名称完全一致（默认仅提示不阻断）')
    parser.add_argument('--dsl-path', type=Path, help='可选：自定义本地 Dify 1.18 工作流 YAML 路径（默认 dify/huaxia-context.yml）')
    parser.add_argument('--timeout', type=int, default=None, help='单次 Dify HTTP 调用超时秒数（默认读取 DIFY_MONEY_TIMEOUT_SECONDS 或 300）')
    parser.add_argument('--workers', type=int, default=None, help='跨会话并发工作线程数（默认读取 PARSE_WORKERS 或 8；同一会话内部始终严格串行）')
    parser.add_argument('--context-dataset', type=Path, help='资金多轮上下文数据集路径（默认 datasets/context/cases.jsonl）')
    parser.add_argument('--collateral-dataset', type=Path, help='资金验券对券专项数据集路径（默认 datasets/collateral-context-20261116.jsonl）')
    parser.add_argument('--skip-collateral', action='store_true', help='跳过附加的 14 组验券对券专项测试集')
    parser.add_argument('--limit', type=int, help='可选：每个测试集仅取前 N 组会话快速冒烟验证')
    parser.add_argument('--resume', action='store_true', help='使用 runs.resume.jsonl 校验 runs.jsonl，或恢复中断检查点。仅复用输入、标注及工作流一致的完整用例')
    parser.add_argument(
        '--output-dir',
        default=str(ROOT / 'outputs/资金语料跑批结果'),
        help='输出目录路径（默认 outputs/资金语料跑批结果）',
    )
    args = parser.parse_args(argv)
    if args.env_file:
        _load_simple_env(args.env_file)
    elif (ROOT / 'money-batch.env').is_file():
        _load_simple_env(ROOT / 'money-batch.env')

    eff_workers = args.workers if args.workers is not None else int(os.environ.get('PARSE_WORKERS') or '8')
    eff_timeout = args.timeout if args.timeout is not None else int(os.environ.get('DIFY_MONEY_TIMEOUT_SECONDS') or '300')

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
        context_dataset=args.context_dataset,
        collateral_dataset=args.collateral_dataset,
        limit=args.limit,
        skip_collateral=args.skip_collateral,
        resume=args.resume,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if summary.get('quota_exhausted'):
        print(
            f'{DIFY_QUOTA_EXHAUSTED}: 检测到 Dify 额度耗尽，已中止剩余批次，已完成进度已保留，补充额度后请加 --resume 续跑。',
            file=sys.stderr,
        )
        return 2
    return int(bool(summary.get('failed_messages')))


if __name__ == '__main__':
    raise SystemExit(main())
