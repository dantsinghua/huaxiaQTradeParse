#!/usr/bin/env python3
"""现券 Bad Case 基准评测框架（msg_parser 开发计划 P0，纯标准库）。

功能
====
1. 按基准集 ``datasets/spot_bond/badcase_benchmark_v2.json`` 的会话段（Excel 行号断层切分）逐轮重放 231 轮，
   每轮把解析结果投影成工作簿 2 的 9 个字段（与基准集 ``now_offline`` 快照同一投影口径）。
2. 对 136 条 Bad Case 逐字段打分，按 25 个错误子类 / 5 大问题域汇总。两种口径：
   - ``doc``   文档口径：只校验人工“改过”的字段（人工值 != 原系统值），可逐条复现 01/04/05 文档的 59/136、50/136；
   - ``strict`` 全字段显式断言口径：人工表格里写出的所有值（数值、空、券名、方向）都校验，未写的留白不校验。
   全部 231 轮另按 strict 口径给出逐轮通过标记，用于“零恶化门禁”的逐轮比对。
3. 两次运行逐轮比对（``compare``）：输出恶化清单、改善清单、逐轮字段变化；有恶化时门禁不通过。
4. 格式化行情检查：S01–S20 分别以本方(sent)/对手(received)身份输入——我方误建询价、S15 估值冒充报价、
   S14 同行对峙提取、行情切分条数；以及 29 条批量语料（B01–B29）的切分完整性。
5. 驱动插槽 ``--driver``：engine（process_spot_message）、dsl（DifyDslNodeExecutor 离线执行 DSL 代码节点）、
   snapshot_offline / snapshot_live（直接读取基准集快照，用于复现文档口径）、msg_parser_embedded、msg_parser_http、
   dify_legacy（旧单体 Dify 工作流），以及 ``包.模块:可调用对象`` 形式的自定义驱动。

用法见 ``docs/msg_parser/基准评测框架说明.md``。
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.workflow_wire import restore_workflow_object  # noqa: E402, F401
from scripts.spot_badcase.constants import (  # noqa: E402, F401
    BASE_TIME,
    BENCHMARK_PATH,
    COMPARE_SCHEMA,
    DEFAULT_DSL_PATH,
    DEFAULT_OUT_DIR,
    DIRECTION_WORDS,
    DOMAINS,
    FIELD_CN,
    FIELDS,
    LEDGER_PATH,
    MARKETS,
    MESSAGES_PATH,
    NUM_FIELDS,
    NUM_TOL,
    REPORT_SCHEMA,
    SCORING_VERSION,
    SUBTYPE_TO_DOMAIN,
    _BOND_NAME_LINE_RE,
    _CANCEL_ANNOTATION_RE,
    _NUM_RE,
    _SPLIT_ANNOTATION_RE,
    _is_empty,
    _norm,
    _now_iso,
    _num_eq,
    _sha256_file,
    build_message,
    code_fingerprint,
    load_benchmark,
    split_segments,
)
from scripts.spot_badcase.drivers import (  # noqa: E402, F401
    DRIVER_NAMES,
    CallableDriver,
    DifyLegacyDriver,
    Driver,
    DslDriver,
    EngineDriver,
    MsgParserEmbeddedDriver,
    MsgParserHttpDriver,
    SnapshotDriver,
    _unpack_parser_response,
    get_driver,
    project_result,
)
from scripts.spot_badcase.evaluator import (  # noqa: E402, F401
    _YIELD_KEYS,
    _empty_projection,
    _run_single,
    _ws,
    compare,
    evaluate,
    evaluate_batch,
    evaluate_formatted,
    load_batch_corpus,
    load_formatted_samples,
    replay_turns,
)
from scripts.spot_badcase.overrides import (  # noqa: E402, F401
    CONFIRMED_OVERRIDES,
    _ALL_NONE,
    _EMPTY,
    _K5_NOTE,
    _KEEP,
    _NO_IDENTITY,
    _deal,
    _ident,
    _inq,
    _k1_counter_empty,
    _k1_forward,
    _k5,
    _names,
    _num,
    _str,
)
from scripts.spot_badcase.render import (  # noqa: E402, F401
    _fmt_check,
    _fmt_val,
    _print_summary,
    load_report,
    render_compare_markdown,
    render_markdown,
    write_compare,
    write_report,
)
from scripts.spot_badcase.scoring import (  # noqa: E402, F401
    DEAL_VALUE_FIELDS,
    MISSING,
    _CJK_BOND_NAME_RE,
    _DEAL_ANNOTATION_RE,
    _DIR_PHRASES,
    _K6_EMPTY_RE,
    _K6_KEEP_RE,
    _LEAD_DIR_RE,
    _LEAD_NUM_RE,
    _NAME_ANNOTATION_PAREN_RE,
    _TAX_FREE_SUFFIX_RE,
    _bond_match,
    _eval_extra,
    _eval_spec,
    _names_in_cell,
    _norm_bond_name,
    _proj_names,
    _static_spec,
    _value_ok,
    apply_override,
    make_keep_resolver,
    score_case,
    score_expectation,
)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='现券 Bad Case 基准评测框架')
    sub = ap.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('run', help='运行一次评测')
    r.add_argument('--driver', default='engine', help='engine|dsl|snapshot_offline|snapshot_live|msg_parser_embedded|msg_parser_http|dify_legacy|包.模块:可调用对象')
    r.add_argument('--out', default=str(DEFAULT_OUT_DIR))
    r.add_argument('--tag', default=None, help='输出文件名 eval_<tag>.json/.md（默认取驱动名）')
    r.add_argument('--benchmark', default=None)
    r.add_argument('--no-formatted', action='store_true')
    r.add_argument('--no-batch', action='store_true')
    r.add_argument('--dsl-path', default=None)
    r.add_argument('--base-url', default=None)
    r.add_argument('--llm-policy', default=None, help='msg_parser 驱动：JSON，例如 {"residual_slots":"assist"}')
    r.add_argument('--use-shadow-result', action='store_true', help='msg_parser 驱动：用 parser_trace.shadow_result（假如 assist）打分')
    r.add_argument('--compare-to', default=None, help='与指定基线报告逐轮比对，并按恶化数设置退出码')
    r.add_argument('--progress', action='store_true')
    c = sub.add_parser('compare', help='两份报告逐轮比对（零恶化门禁）')
    c.add_argument('base')
    c.add_argument('new')
    c.add_argument('--out', default=str(DEFAULT_OUT_DIR))
    c.add_argument('--stem', default='compare')
    b = sub.add_parser('baseline', help='生成基线：snapshot_offline、snapshot_live、engine、dsl 四份报告 + 比对')
    b.add_argument('--out', default=str(DEFAULT_OUT_DIR))
    b.add_argument('--skip-dsl', action='store_true')
    args = ap.parse_args(argv)

    if args.cmd == 'run':
        kw: dict = {}
        if args.dsl_path:
            kw['dsl_path'] = args.dsl_path
        if args.base_url:
            kw['base_url'] = args.base_url
        if args.llm_policy:
            kw['options'] = {'llm_policy': json.loads(args.llm_policy)}
        if args.use_shadow_result:
            kw['use_shadow_result'] = True
        try:
            rep = evaluate(args.driver, benchmark_path=args.benchmark, formatted=not args.no_formatted,
                           batch=not args.no_batch, progress=args.progress, driver_kwargs=kw)
        except RuntimeError as exc:
            print(f'驱动不可用：{exc}', file=sys.stderr)
            return 3
        paths = write_report(rep, args.out, f'eval_{args.tag}' if args.tag else None)
        _print_summary(rep)
        print('  ->', paths['json'], paths['md'])
        if args.compare_to:
            cmp = compare(load_report(args.compare_to), rep)
            cp = write_compare(cmp, args.out, f"compare_{args.tag or rep['driver']['name']}")
            print(f"  compare: gate_passed={cmp['gate_passed']} regressions={cmp['regression_count']} -> {cp['md']}")
            return 0 if cmp['gate_passed'] else 2
        return 0
    if args.cmd == 'compare':
        cmp = compare(load_report(args.base), load_report(args.new))
        cp = write_compare(cmp, args.out, args.stem)
        print(f"gate_passed={cmp['gate_passed']} regressions={cmp['regression_count']} "
              f"improvements={sum(len(v) for v in cmp['improvements'].values())} -> {cp['md']}")
        return 0 if cmp['gate_passed'] else 2
    if args.cmd == 'baseline':
        reports = {}
        for name in ('snapshot_offline', 'snapshot_live', 'engine', 'dsl'):
            if name == 'dsl' and args.skip_dsl:
                continue
            rep = evaluate(name)
            write_report(rep, args.out)
            _print_summary(rep)
            reports[name] = rep
        pairs = [('snapshot_offline', 'snapshot_live', 'compare_offline_vs_live_snapshot'),
                 ('snapshot_offline', 'engine', 'compare_snapshot_vs_engine'),
                 ('engine', 'dsl', 'compare_engine_vs_dsl')]
        for a, b2, stem in pairs:
            if a in reports and b2 in reports:
                cmp = compare(reports[a], reports[b2])
                write_compare(cmp, args.out, stem)
                print(f"  {stem}: gate_passed={cmp['gate_passed']} regressions={ {k: len(v) for k, v in cmp['regressions'].items()} } "
                      f"improvements={ {k: len(v) for k, v in cmp['improvements'].items()} }")
        return 0
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
