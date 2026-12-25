"""现券 Bad Case 评测报告 Markdown/JSON 渲染与控制台摘要打印。"""
from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
from typing import Any

from scripts.spot_badcase.constants import DEFAULT_OUT_DIR, FIELD_CN, _norm


def _fmt_val(v: Any) -> str:
    if v is None:
        return '∅'
    if isinstance(v, list):
        return ','.join(_fmt_val(x) for x in v)
    s = _norm(v)
    return s.replace('|', '\\|').replace('\n', '⏎') if s else '∅'


def _fmt_check(ch: dict) -> str:
    return f"{ch['field']}: 期望 {_fmt_val(ch['expected'])} / 实际 {_fmt_val(ch['actual'])}"


def render_markdown(report: dict) -> str:
    s = report['summary']
    lines = [f"# 现券 Bad Case 基准评测报告 — `{report['driver']['name']}`", '']
    lines.append(f"- 生成时间：{report['generated_at']}；打分器 `{report['scoring_version']}`；耗时 {report.get('elapsed_s')}s")
    lines.append(f"- 基准集：`{report['benchmark']['path']}`（sha256 `{(report['benchmark']['sha256'] or '')[:16]}`）")
    lines.append(f"- 代码指纹：" + '，'.join(f'`{k}`={v}' for k, v in report['code_fingerprint'].items()))
    lines.append(f"- 会话段：" + '，'.join(f"{g['id']}={g['first']}~{g['last']}（{g['turns']} 轮）" for g in report['segments']))
    if s.get('replay_errors'):
        lines.append(f"- ⚠ 重放异常 {s['replay_errors']} 轮")
    if s.get('weak_check_cases'):
        lines.append(f"- 原口径弱断言用例 {len(s['weak_check_cases'])} 条（判定依赖“批注字段输出 != 原系统错误值”）；确认口径下剩余 "
                     f"{len(s.get('weak_check_cases_confirmed') or [])} 条：" + (', '.join(s.get('weak_check_cases_confirmed') or []) or '无'))
    lines += ['', '## 1. 总分', '', '> 门禁以**确认口径**为准（docs/msg_parser/业务口径确认记录.md K1–K9）：doc_confirmed ≥ 92%，且 strict_confirmed、231 轮 strict_confirmed 不恶化。', '',
              '| 口径 | 通过 | 总数 | 通过率 | 无法校验项 | 悲观（无法校验计失败） |', '| --- | ---: | ---: | ---: | ---: | ---: |']
    titles = (('doc_confirmed', '**确认口径 doc_confirmed（门禁）**'), ('strict_confirmed', '**确认口径 strict_confirmed**'),
              ('doc', '原口径 doc（只校验人工改过的字段）'), ('strict', '原口径 strict（全字段显式断言）'))
    for key, title in titles:
        if key in s:
            lines.append(f"| {title} | {s[key]['passed']} | {s[key]['total']} | {s[key]['rate']:.2%} | {s[key].get('unverifiable_checks', 0)} | "
                         f"{s[key].get('passed_pessimistic', s[key]['passed'])} |")
    for key, title in (('turns_strict_confirmed', '231 轮逐轮 strict_confirmed（零恶化门禁）'), ('turns_strict', '231 轮逐轮 strict（原口径）')):
        ts = s.get(key)
        if ts:
            lines.append(f"| {title} | {ts['passed']} | {ts['total']} | {ts['passed'] / ts['total']:.2%} | — | — |")
            lines.append(f"|  其中非 Bad Case 的 {ts['non_bad_total']} 轮 | {ts['non_bad_passed']} | {ts['non_bad_total']} | {ts['non_bad_passed'] / max(1, ts['non_bad_total']):.2%} | — | — |")
    if (s.get('doc_confirmed') or {}).get('unverifiable_cases'):
        lines.append('')
        lines.append(f"> 快照类驱动缺少成交明细和非焦点询价，以下用例有无法校验的确认口径断言：{', '.join(s['doc_confirmed']['unverifiable_cases'])}。"
                     "离线以 engine 重放报告为准（与快照 231/231 一致且无缺项）。")

    rp = report.get('reproduction') or {}
    lines += ['', '## 2. 与基准集记录对照', '']
    lines.append(f"- 基准集记录 `{rp.get('recorded_key')}` 通过 **{rp.get('recorded_passed')}** 条；本次文档口径通过 **{rp.get('doc_passed')}** 条。")
    lines.append(f"- 231 轮投影与基准集快照 `{rp.get('snapshot_key')}` 一致 **{rp.get('turns_identical_to_snapshot')}** 轮。")
    if rp.get('case_discrepancies'):
        lines += ['', '| 用例 | 记录 | 本次 | 判定变化 | 原因 | 与快照不同的字段 |', '| --- | :---: | :---: | :---: | --- | --- |']
        for d in rp['case_discrepancies']:
            fd = '；'.join(f"{f}: {_fmt_val(v['snapshot'])}→{_fmt_val(v['now'])}" for f, v in d['projection_diff_vs_snapshot'].items())
            lines.append(f"| `{d['id']}` | {'PASS' if d['recorded'] else 'FAIL'} | {'PASS' if d['now_doc_pass'] else 'FAIL'} | {'是' if d['verdict_changed'] else '否'} | {d['reason']} | {fd or '—'} |")
    else:
        lines.append('- 136 条逐条判定与基准集记录完全一致，投影与快照完全一致。')
    if rp.get('turn_snapshot_diffs'):
        lines += ['', '非 Bad Case 轮次中与快照不同的投影：', '']
        for d in rp['turn_snapshot_diffs']:
            if any(c['id'] == d['id'] for c in rp.get('case_discrepancies') or []):
                continue
            fd = '；'.join(f"{f}: {_fmt_val(v['snapshot'])}→{_fmt_val(v['now'])}" for f, v in d['fields'].items())
            lines.append(f"- `{d['id']}`：{fd}")

    for idx, (key, title) in enumerate((('doc_confirmed', '确认口径 doc_confirmed'), ('strict_confirmed', '确认口径 strict_confirmed'),
                                         ('doc', '原口径 doc'), ('strict', '原口径 strict'))):
        if key not in s:
            continue
        lines += ['', f'## 3{"abcd"[idx]}. 按问题域 / 错误子类汇总（{title}）', '',
                  '| 问题域 | 通过/总数 | 未通过 |', '| --- | ---: | --- |']
        for dom, v in s[key]['by_domain'].items():
            lines.append(f"| {dom} | {v['passed']}/{v['total']} | {', '.join(v['failed_ids']) or '—'} |")
        lines += ['', '| 错误子类 | 问题域 | 通过/总数 | 未通过 |', '| --- | --- | ---: | --- |']
        for st, v in s[key]['by_subtype'].items():
            lines.append(f"| {st} | {v['domain'].split(' ')[0]} | {v['passed']}/{v['total']} | {', '.join(v['failed_ids']) or '—'} |")
        lines += ['', '字段级准确率：' + '；'.join(
            f"{FIELD_CN.get(f, f)} {v['ok']}/{v['total']}" for f, v in sorted(s[key]['field_accuracy'].items(), key=lambda kv: kv[0]))]

    if any(c.get('override') for c in report['cases']):
        lines += ['', '## 4a. 确认口径覆盖表命中的用例', '', '| 用例 | 口径 | 说明 | 原口径 doc | 确认口径 doc | 确认口径未通过检查 |', '| --- | --- | --- | :---: | :---: | --- |']
        for c in report['cases']:
            ov = c.get('override')
            if not ov:
                continue
            bad = [ch for ch in c.get('doc_confirmed_checks', []) if ch['ok'] is False]
            lines.append(f"| `{c['id']}` | {','.join(ov.get('k') or [])} | {_fmt_val(ov.get('note') or '')} | {'✓' if c['doc_pass'] else '✗'} | "
                         f"{'✓' if c.get('doc_confirmed_pass') else '✗'} | {'；'.join(_fmt_check(ch) for ch in bad) or '—'} |")

    lines += ['', '## 4b. 未通过用例明细（确认口径 doc_confirmed）', '', '| 用例 | 子类 | 原文 | 未通过检查 |', '| --- | --- | --- | --- |']
    for c in report['cases']:
        if c.get('doc_confirmed_pass', c['doc_pass']):
            continue
        bad = [ch for ch in c.get('doc_confirmed_checks', c['doc_checks']) if ch['ok'] is False]
        raw = _fmt_val((c.get('raw_text') or '')[:60])
        lines.append(f"| `{c['id']}` | {c['primary_type']} | {raw} | {'；'.join(_fmt_check(ch) for ch in bad) or (c.get('error') or '—')} |")

    fm = report.get('formatted')
    if fm:
        g = fm['gates']
        lines += ['', '## 5. 格式化行情 S01–S20（两种角色）', '']
        lines.append(f"- 我方(sent)误建询价：**{g['sent_false_inquiry_samples']}/{g['samples']}** 段（共误建 {g['sent_false_inquiry_total_inquiries']} 张询价单；目标 0）")
        lines.append(f"- S15 估值冒充报价：**{g['s15_valuation_as_quote_roles']}** 个角色违规（目标 0）")
        lines.append(f"- S14 同行对峙提取（received，bid 1.82 / 对手 1.75）：**{'通过' if g['s14_counter_extracted'] else '未通过'}**")
        lines.append(f"- 对方行情条数正确 {g['received_quote_count_ok']}/{g['samples']}，"
                     f"本方零行情 {g['sent_quote_count_ok']}/{g['samples']}，"
                     f"本方逐券身份正确 {g['sent_bond_identity_ok']}/{g['samples']}，"
                     f"仅券信息 {g['sent_bond_only_ok']}/{g['samples']}")
        lines += ["", "| 编号 | 模板 | 预期券数 | 本方券数 | 本方行情 | 本方询价 | 对方行情 | 对方询价 | 异常 |",
                  "|---|---|---:|---:|---:|---:|---:|---:|---|"]
        rows = defaultdict(dict)
        for r in fm['rows']:
            rows[r['id']][r['role']] = r
        for sid in sorted(rows):
            a, b = rows[sid].get('sent', {}), rows[sid].get('received', {})
            viol = sorted(set(a.get('violations', [])) | set(b.get('violations', [])))
            lines.append(f"| {sid} | {a.get('template') or b.get('template')} | {b.get('expected_quotes')} "
                         f"| {a.get('bond_count')} | {a.get('quotes')} | {a.get('inquiries')} | {b.get('quotes')} "
                         f"| {b.get('inquiries')} | {viol or a.get('error') or b.get('error') or ''} |")
    bt = report.get('batch')
    if bt:
        g = bt['gates']
        lines += ['', '## 6. 批量语料 B01–B29 切分完整性', '',
                  f"- 解析器条数正确 {g['parser_count_ok']}/{g['corpus']}；引擎(received)条数正确 {g['engine_count_ok']}/{g['corpus']}",
                  '', '| 语料 | 期望 | 解析器 | 引擎 | 违规 |', '| --- | ---: | ---: | ---: | --- |']
        for r in bt['rows']:
            lines.append(f"| {r['id']} | {r['expected_quotes']} | {r.get('parser_quotes', '—')} | {r.get('engine_quotes', '—')} | {', '.join(r.get('violations') or []) or '—'} |")
    lines.append('')
    return '\n'.join(lines)


def render_compare_markdown(cmp: dict) -> str:
    lines = ['# 两次评测逐轮比对（零恶化门禁）', '']
    b, n = cmp['base'], cmp['new']
    for tag, x in (('基线', b), ('新版', n)):
        lines.append(f"- {tag}：`{x['driver']['name']}`（{x['generated_at']}）确认口径 doc {x.get('doc_confirmed')} / strict {x.get('strict_confirmed')} / 逐轮 {x.get('turns_strict_confirmed')}；"
                     f"原口径 doc {x['doc']} / strict {x['strict']} / 逐轮 {x['turns_strict']}")
    lines.append(f"- 门禁（{cmp.get('gate_basis', '')}）：**{'通过（恶化 0）' if cmp['gate_passed'] else '不通过（恶化 %d 项）' % cmp['regression_count']}**")
    if cmp.get('excluded_unverifiable_cases'):
        lines.append(f"- 确认口径翻转判定已排除无法校验的用例（快照缺成交明细/非焦点询价）：{', '.join(cmp['excluded_unverifiable_cases'])}")
    lines += ['', '| 维度 | 计入门禁 | 恶化 | 改善 |', '| --- | :---: | --- | --- |']
    names = {'cases_doc_confirmed': '136 条（确认口径 doc）', 'cases_strict_confirmed': '136 条（确认口径 strict）',
             'turns_strict_confirmed': '231 轮（确认口径 strict）', 'formatted': '格式化行情 S01–S20', 'batch': '批量语料 B01–B29',
             'cases_doc': '136 条（原口径 doc）', 'cases_strict': '136 条（原口径 strict）', 'turns_strict': '231 轮（原口径 strict）'}
    for k, nm in names.items():
        if k not in cmp['regressions']:
            continue

        def fmt(items):
            if not items:
                return '—'
            return ', '.join(x if isinstance(x, str) else f"{x['id']}" + (f"/{x['role']}" if 'role' in x else '') for x in items)
        lines.append(f"| {nm} | {'是' if k in (cmp.get('gate_keys') or []) else ''} | {fmt(cmp['regressions'][k])} | {fmt(cmp['improvements'][k])} |")
    lines += ['', f"## 逐轮投影变化（{len(cmp['turn_diffs'])} 轮）", '', '| 轮次 | Bad Case | 确认口径 strict 基线→新版 | 变化字段 |', '| --- | :---: | :---: | --- |']
    for d in cmp['turn_diffs']:
        ch = '；'.join(f"{f}: {_fmt_val(v['base'])}→{_fmt_val(v['new'])}" for f, v in d['changed'].items())
        if d.get('new_error') or d.get('base_error'):
            ch = f"**异常** base={d.get('base_error') or '—'} new={d.get('new_error') or '—'}"
        bk = d.get('base_strict_confirmed_pass', d.get('base_strict_pass'))
        nk = d.get('new_strict_confirmed_pass', d.get('new_strict_pass'))
        lines.append(f"| `{d['id']}` | {'是' if d['is_bad_case'] else ''} | {'✓' if bk else '✗'}→{'✓' if nk else '✗'} | {ch} |")
    lines.append('')
    return '\n'.join(lines)


def write_report(report: dict, out_dir: Path | str = DEFAULT_OUT_DIR, stem: str | None = None) -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    stem = stem or f"eval_{report['driver']['name']}"
    jp, mp = out / f'{stem}.json', out / f'{stem}.md'
    jp.write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding='utf-8')
    mp.write_text(render_markdown(report), encoding='utf-8')
    return {'json': str(jp), 'md': str(mp)}


def write_compare(cmp: dict, out_dir: Path | str = DEFAULT_OUT_DIR, stem: str = 'compare') -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    jp, mp = out / f'{stem}.json', out / f'{stem}.md'
    jp.write_text(json.dumps(cmp, ensure_ascii=False, indent=1), encoding='utf-8')
    mp.write_text(render_compare_markdown(cmp), encoding='utf-8')
    return {'json': str(jp), 'md': str(mp)}


def load_report(path: Path | str) -> dict:
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _print_summary(report: dict) -> None:
    s = report['summary']
    k_part = ''
    if 'doc_confirmed' in s:
        k_part = (f"确认口径 doc {s['doc_confirmed']['passed']}/{s['doc_confirmed']['total']} ({s['doc_confirmed']['rate']:.2%}) "
                  f"[悲观 {s['doc_confirmed']['passed_pessimistic']}] | strict {s['strict_confirmed']['passed']} "
                  f"[悲观 {s['strict_confirmed']['passed_pessimistic']}] | turns {s['turns_strict_confirmed']['passed']} || ")
    print(f"[{report['driver']['name']}] {k_part}原口径 doc {s['doc']['passed']}/{s['doc']['total']} ({s['doc']['rate']:.2%}) | "
          f"strict {s['strict']['passed']}/{s['strict']['total']} | turns_strict {s['turns_strict']['passed']}/{s['turns_strict']['total']} | "
          f"replay_errors {s['replay_errors']}")
    if s.get('weak_check_cases_confirmed'):
        print(f"  确认口径仍有弱断言：{s['weak_check_cases_confirmed']}")
    fm = report.get('formatted')
    if fm:
        g = fm['gates']
        print(f"  formatted: sent_false_inquiry {g['sent_false_inquiry_samples']}/{g['samples']}, S15 violations {g['s15_valuation_as_quote_roles']}, "
              f"S14 extracted {g['s14_counter_extracted']}, recv quote count ok {g['received_quote_count_ok']}/{g['samples']}"
              f" sent_zero_quotes={g['sent_quote_count_ok']}/{g['samples']}"
              f" sent_bond_identity={g['sent_bond_identity_ok']}/{g['samples']}"
              f" sent_bond_only={g['sent_bond_only_ok']}/{g['samples']}")
    bt = report.get('batch')
    if bt:
        print(f"  batch: parser ok {bt['gates']['parser_count_ok']}/{bt['gates']['corpus']}, engine ok {bt['gates']['engine_count_ok']}/{bt['gates']['corpus']}")
    rp = report.get('reproduction') or {}
    print(f"  vs recorded {rp.get('recorded_key')}={rp.get('recorded_passed')}: discrepancies {len(rp.get('case_discrepancies') or [])}, "
          f"turns identical to snapshot {rp.get('turns_identical_to_snapshot')}/{len(report['turns'])}")
