"""现券 Bad Case 逐字段打分、K1–K9 覆盖表应用与 K6 沿用回溯解析器。"""
from __future__ import annotations

import re
from typing import Any, Callable

from scripts.spot_badcase import _facade_attr
from scripts.spot_badcase.constants import (
    DIRECTION_WORDS,
    FIELDS,
    MARKETS,
    NUM_FIELDS,
    _BOND_NAME_LINE_RE,
    _CANCEL_ANNOTATION_RE,
    _NUM_RE,
    _SPLIT_ANNOTATION_RE,
    _is_empty,
    _norm,
    _num_eq,
)
from scripts.spot_badcase.overrides import CONFIRMED_OVERRIDES

_NAME_ANNOTATION_PAREN_RE = re.compile(r'[(（]([^()（）]*(?:错误|关联|上下文|识别|应该|需要|不要|没有)[^()（）]*)[)）]')
_CJK_BOND_NAME_RE = re.compile(r'^[\u4e00-\u9fff]{2,6}\d{2}[\u4e00-\u9fffA-Za-z0-9()（）]*$')
_LEAD_NUM_RE = re.compile(r'^(-?\d+(?:\.\d+)?)(?:\s|$)')
_LEAD_DIR_RE = re.compile(r'^(bid|ofr)(?![A-Za-z])', re.I)
# K6：批注型期望的可判定化
_K6_KEEP_RE = re.compile(r'不更新|不要更新|不要修改|不修改|不改|保持|沿用|不用关联')
_K6_EMPTY_RE = re.compile(r'为空|没报|不要写|保留空')
_DEAL_ANNOTATION_RE = re.compile(r'识别成交|done一般为成交|成交拆成')
# 01 号文档 §3.2 B1/B2 词典：我方“给你”=出券(ofr)，“给我”=收券(bid)
_DIR_PHRASES = {'给你': 'ofr', '给我': 'bid'}
DEAL_VALUE_FIELDS = ('our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'filled_volume_wan')
MISSING = object()
_TAX_FREE_SUFFIX_RE = re.compile(r'[(（]免[)）]$')


def _names_in_cell(cell: str, confirmed: bool = False) -> list[str]:
    """从人工单元格抽取债券简称（剥掉“(上下文关联错误)”这类批注括号，保留 (免)/(科创债) 等简称自带括号）。

    confirmed=True 时另外接受无年份前缀的简称（如 ``共建02优``）。
    """
    out = []
    for ln in re.split(r'[\n,，、]+', cell):
        ln = _NAME_ANNOTATION_PAREN_RE.sub('', ln).strip()
        if _BOND_NAME_LINE_RE.match(ln) or (confirmed and _CJK_BOND_NAME_RE.match(ln)):
            out.append(ln)
    return out


def _proj_names(v: Any) -> list[str]:
    return [x.strip() for x in _norm(v).split(',') if x.strip()]


def _norm_bond_name(name: Any) -> str:
    """确认口径（裁决单 S5/4.5）：去掉简称末尾的“(免)/（免）”免税标记后比较。"""
    return _TAX_FREE_SUFFIX_RE.sub('', _norm(name)).strip()


def _value_ok(rule: str, expected: Any, actual: Any) -> bool:
    if rule == 'num':
        return _num_eq(actual, expected)
    if rule == 'empty':
        return _is_empty(actual)
    if rule == 'str':
        return _norm(actual) == _norm(expected)
    if rule == 'names':
        return set(expected) == set(_proj_names(actual))
    raise ValueError(rule)


def _static_spec(field: str, cell: Any) -> tuple[str, Any] | None:
    """把一个人工单元格解释为确定期望（供 K6“不更新=与上一轮相同”回溯使用）。返回 ('num'|'empty'|'str'|'keep', v) 或 None。"""
    e = str(cell if cell is not None else '').strip()
    lines = [x.strip() for x in e.split('\n') if x.strip()]
    fl = lines[0] if lines else ''
    if e == '':
        return ('empty', None) if field in NUM_FIELDS else None
    if fl.startswith('空') or '请为空' in e or fl == '为空':
        return ('empty', None)
    if field in NUM_FIELDS:
        m = _LEAD_NUM_RE.match(fl)
        if m:
            return ('num', float(m.group(1)))
    if field == 'our_direction':
        m = _LEAD_DIR_RE.match(fl)
        if m:
            return ('str', m.group(1).lower())
        if fl in _DIR_PHRASES:
            return ('str', _DIR_PHRASES[fl])
    if field == 'market' and fl in MARKETS:
        return ('str', fl)
    if _K6_KEEP_RE.search(e):
        return ('keep', None)
    if _K6_EMPTY_RE.search(e):
        return ('empty', None)
    return None


def score_expectation(
    cells: dict,
    orig: dict,
    projection: dict,
    *,
    kind: str = 'single',
    inquiry_count: int = 0,
    deal_count: int = 0,
    mode: str = 'doc',
    history_text: str = '',
    confirmed: bool = False,
    keep_resolver: Callable[[str], tuple[str, Any]] | None = None,
) -> tuple[bool, list[dict]]:
    """按人工纠错单元格给一轮投影打分。返回 (是否通过, 逐项检查列表)。

    口径（两种模式共用的单元格解释规则）：
    - 单元格首行是数字 -> 数值相等（容差 1e-6）；
    - 以“空”开头 / 含“请为空” -> 必须为空；
    - 单元格留白：若人工把原系统的非空值改成留白（corrected）-> 必须为空；未改动的留白不校验；
      原表列错位（原系统 market 列写着 bid/ofr）的行，债券代码/市场的留白不校验；
    - 债券简称：抽出单元格里所有形如简称的行/逗号片段，与输出简称集合相等；
    - 债券代码：单元格是纯代码列表时比较集合；若代码从未出现在原文/上下文（需要主数据才能补出）则不校验；
    - 市场 SH/SZ/IB、方向 bid/ofr/bilateral：字符串相等；
    - 其余为业务批注：含“撤销/ref/撤掉/撤回”-> 本轮意图须含 CANCEL；多券/多笔 kind 下“拆分/多条/批量/两笔”批注由
      条数检查替代；原系统值为空或 0 时批注不可校验；否则要求“输出 != 原系统错误值”（错误值已消除）。
    - kind=multi_inquiry/multi_deal：multi_inquiry_count / multi_deal_count ≥ 期望条数。
    模式差异：``doc`` 只看人工改过的字段（人工值 != 原系统值）；``strict`` 看全部写出值的字段，另外
    single_deal 要求本轮产出 ≥1 条成交。

    ``confirmed=True``（确认口径，K6）：首行“数字+说明”取数字；首行“bid/ofr+说明”取方向，我方“给你/给我”按 B1/B2
    词典折算；接受无年份前缀简称；批注“不更新/不要修改/保持…”= 与上一轮相同（经 ``keep_resolver`` 回溯为确定值，
    回溯不到时与上一轮输出比较）；“为空/没报…”= 必须为空；成交批注交给 K5 成交投影（不在询价字段上断言）。
    检查项 ok=None 表示数据不足无法校验（不计入通过/失败）。
    """
    if mode not in ('doc', 'strict'):
        raise ValueError(f'UNKNOWN_MODE: {mode}')
    checks: list[dict] = []
    shifted = _norm(orig.get('market')) in DIRECTION_WORDS
    multi = kind in ('multi_inquiry', 'multi_deal')

    def add(field, rule, expected, ok):
        checks.append({'field': field, 'rule': rule, 'expected': expected, 'actual': projection.get(field),
                       'ok': None if ok is None else bool(ok)})

    for f in FIELDS:
        a = _norm(orig.get(f))
        e = str(cells.get(f, '') if cells.get(f) is not None else '').strip()
        corrected = a != e
        if mode == 'doc' and not corrected:
            continue
        lines = [x.strip() for x in e.split('\n') if x.strip()]
        fl = lines[0] if lines else ''
        v = projection.get(f)
        if e == '':
            if not corrected:
                continue
            if shifted and f in ('bond_code', 'market'):
                continue
            is_emp = _is_empty(v) or (confirmed and f == 'filled_volume_wan' and _num_eq(v, 0.0))
            add(f, 'blank_corrected=empty', None, is_emp)
            continue
        if fl.startswith('空') or '请为空' in e or fl == '为空':
            add(f, 'empty', None, _is_empty(v))
            continue
        if f in NUM_FIELDS and _NUM_RE.match(fl):
            add(f, 'num', float(fl), _num_eq(v, float(fl)))
            continue
        if f == 'bond_name':
            exp = _names_in_cell(e, confirmed)
            if exp:
                if confirmed:
                    # 裁决单 S5/4.5：简称自带的“(免)”归一化；期望券名在会话原文中从未出现（需要主数据才能补出）时不校验，
                    # 与券码规则一致（如 R192–R196 原文“?21中国信达债01”、标注“22中国信达债01(免)”）
                    exp_n = [_norm_bond_name(x) for x in exp]
                    if not all(x in history_text for x in exp_n):
                        continue
                    add(f, 'names', exp, set(exp_n) == {_norm_bond_name(x) for x in _proj_names(v)})
                    continue
                add(f, 'names', exp, set(exp) == set(_proj_names(v)))
                continue
        if f == 'bond_code':
            if re.fullmatch(r'[\d,\s，]+', fl):
                codes = re.findall(r'\d{6,9}', fl)
                if codes:
                    if not any(cd in history_text for cd in codes):
                        continue  # 原文从未出现的代码需要主数据补齐，不校验
                    got = re.findall(r'\d{6,9}', _norm(v))
                    add(f, 'codes', codes, set(codes) == set(got))
                    continue
        if f == 'market' and fl in MARKETS:
            add(f, 'str', fl, _norm(v) == fl)
            continue
        if f == 'our_direction' and fl in DIRECTION_WORDS:
            add(f, 'str', fl, _norm(v) == fl)
            continue
        if confirmed:
            if f in NUM_FIELDS:
                m = _LEAD_NUM_RE.match(fl)
                if m:
                    add(f, 'num', float(m.group(1)), _num_eq(v, float(m.group(1))))
                    continue
            if f == 'our_direction':
                m = _LEAD_DIR_RE.match(fl)
                d = m.group(1).lower() if m else _DIR_PHRASES.get(fl)
                if d:
                    add(f, 'str', d, _norm(v) == d)
                    continue
        # 业务批注（只对人工改过的字段有意义）
        if not corrected:
            continue
        if multi and _SPLIT_ANNOTATION_RE.search(e):
            continue
        if _CANCEL_ANNOTATION_RE.search(e):
            add(f, 'annotation:cancel_intent', 'CANCEL', 'CANCEL' in (projection.get('intents') or []))
            continue
        if confirmed:
            if _DEAL_ANNOTATION_RE.search(e):
                continue  # K5：成交按成交投影打分
            if _K6_KEEP_RE.search(e):
                kind_, exp = keep_resolver(f) if keep_resolver else ('dynamic', MISSING)
                if kind_ == 'dynamic':
                    add(f, 'K6:keep=prev_output', None if exp is MISSING else exp,
                        None if exp is MISSING else _norm(v) == _norm(exp))
                else:
                    add(f, f'K6:keep={kind_}', exp, _value_ok(kind_, exp, v))
                continue
            if _K6_EMPTY_RE.search(e):
                add(f, 'K6:empty', None, _is_empty(v))
                continue
        if a in ('', '0'):
            continue
        add(f, 'annotation:neq_orig', '!=' + a, _norm(v) != a)
    if kind == 'multi_inquiry':
        add('multi_inquiry_count', 'count>=', inquiry_count, (projection.get('multi_inquiry_count') or 0) >= inquiry_count)
    elif kind == 'multi_deal':
        add('multi_deal_count', 'count>=', deal_count, (projection.get('multi_deal_count') or 0) >= deal_count)
    elif kind == 'single_deal' and mode == 'strict':
        add('multi_deal_count', 'count>=', max(1, deal_count), (projection.get('multi_deal_count') or 0) >= max(1, deal_count))
    return all(c['ok'] is not False for c in checks), checks


def score_case(case: dict, projection: dict, mode: str = 'doc', history_text: str | None = None,
               *, confirmed: bool = False, ctx: dict | None = None) -> tuple[bool, list[dict]]:
    """给一条 bad_cases_136 记录打分。history_text 缺省时用 raw_text + context。

    confirmed=True 时按确认口径（K1–K9）打分：先用确认口径解释单元格，再套用 ``CONFIRMED_OVERRIDES``。
    ctx 可提供 ``keep_resolver``（K6 回溯）与 ``prev_projections``（同会话段此前各轮投影，供“允许此前成交”使用）。
    """
    overrides = _facade_attr('CONFIRMED_OVERRIDES', CONFIRMED_OVERRIDES)
    es = case.get('expected_structured') or {}
    if history_text is None:
        history_text = str(case.get('raw_text') or '') + '\n' + '\n'.join(str(x.get('raw_text') or '') for x in case.get('context') or [])
    ctx = ctx or {}
    ok, checks = score_expectation(
        case.get('human_expected_cells') or {}, case.get('orig_actual') or {}, projection,
        kind=es.get('kind') or 'single', inquiry_count=int(es.get('inquiry_count') or 0),
        deal_count=int(es.get('deal_count') or 0), mode=mode, history_text=history_text,
        confirmed=confirmed, keep_resolver=ctx.get('keep_resolver'),
    )
    if confirmed and case.get('id') in overrides:
        checks = apply_override(overrides[case['id']], checks, projection, ctx)
        ok = all(c['ok'] is not False for c in checks)
    return ok, checks


def _bond_match(item: dict, bond: str) -> bool:
    return bond in _proj_names(item.get('bond_name')) or (bool(re.fullmatch(r'\d{6,9}', bond)) and _norm(item.get('bond_code')) == bond)


def _eval_spec(field: str, spec: dict, projection: dict, ctx: dict) -> dict:
    v = projection.get(field)
    rule = spec['rule']
    if rule == 'keep':
        kr = ctx.get('keep_resolver')
        kind_, exp = kr(field) if kr else ('dynamic', MISSING)
        if kind_ == 'dynamic':
            return {'field': field, 'rule': 'K:keep=prev_output', 'expected': None if exp is MISSING else exp, 'actual': v,
                    'ok': None if exp is MISSING else _norm(v) == _norm(exp)}
        return {'field': field, 'rule': f'K:keep={kind_}', 'expected': exp, 'actual': v, 'ok': _value_ok(kind_, exp, v)}
    exp = spec.get('value')
    return {'field': field, 'rule': 'K:' + rule, 'expected': exp, 'actual': v, 'ok': _value_ok(rule, exp, v)}


def _eval_extra(ex: dict, projection: dict, ctx: dict) -> dict:
    rule = ex['rule']
    out = {'field': rule, 'rule': 'K:' + rule, 'expected': {k: v for k, v in ex.items() if k != 'rule'}, 'actual': None, 'ok': None}
    act = projection.get('active_inquiries')
    if rule == 'no_new_inquiry':
        if 'inquiries_created' in projection:
            out['actual'], out['ok'] = projection['inquiries_created'], projection['inquiries_created'] == 0
        else:
            out['actual'] = projection.get('intents')
            out['ok'] = 'NEW_INQUIRY' not in (projection.get('intents') or [])
    elif rule == 'no_inquiry_for_bond':
        if act is not None:
            hits = [i for i in act if _bond_match(i, ex['bond'])]
            out['actual'], out['ok'] = len(hits), not hits
        else:
            hit = (projection.get('multi_inquiry_count') or 0) >= 1 and ex['bond'] in _proj_names(projection.get('bond_name'))
            out['actual'], out['ok'] = projection.get('bond_name'), not hit
    elif rule == 'inquiry_for_bond':
        cand = None
        if act is not None:
            hits = [i for i in act if _bond_match(i, ex['bond'])]
            cand = hits[-1] if hits else None
            if cand is None:
                out['actual'], out['ok'] = 'NO_INQUIRY', False
                return out
        elif (projection.get('multi_inquiry_count') or 0) == 1 and ex['bond'] in _proj_names(projection.get('bond_name')):
            cand = projection
        else:
            out['actual'] = 'UNVERIFIABLE(快照只有焦点询价)'
            return out
        bad = {f: cand.get(f) for f, sp in ex['fields'].items() if not _value_ok(sp['rule'], sp.get('value'), cand.get(f))}
        out['actual'] = {f: cand.get(f) for f in ex['fields']}
        out['ok'] = not bad
    elif rule == 'bond_identity':
        # 裁决单 S5/4.3（K5）：成交轮的询价字段只校验券身份；成交券没有询价单时从成交投影取券身份（R200 等）
        names = {_norm_bond_name(x) for x in _proj_names(projection.get('bond_name'))}
        deal_names = set()
        if 'deals' in projection:
            deal_names = {_norm_bond_name(x) for d in projection.get('deals') or [] for x in _proj_names(d.get('bond_name'))}
        want = _norm_bond_name(ex['bond'])
        out['field'] = 'bond_name'
        out['actual'] = {'inquiry': projection.get('bond_name'), 'deals': sorted(deal_names)}
        out['ok'] = want in names or want in deal_names
    elif rule == 'no_target_inquiry':
        if 'target_inquiry_count' in projection:
            out['actual'], out['ok'] = projection['target_inquiry_count'], projection['target_inquiry_count'] == 0
    elif rule == 'deal_count>=':
        out['actual'] = projection.get('multi_deal_count')
        out['ok'] = (projection.get('multi_deal_count') or 0) >= ex['value']
    elif rule == 'deal':
        if 'deals' not in projection:
            out['actual'] = 'UNVERIFIABLE(快照无成交明细)'
            return out
        pool = list(projection.get('deals') or [])
        if ex.get('allow_previous'):
            for p in ctx.get('prev_projections') or []:
                pool.extend((p or {}).get('deals') or [])

        def match(d):
            return (_bond_match(d, ex['bond']) and _num_eq(d.get('yield_pct'), ex['yield_pct'])
                    and _num_eq(d.get('volume_wan'), ex['volume_wan'])
                    and (not ex.get('our_direction') or _norm(d.get('our_direction')) == ex['our_direction']))
        out['actual'] = [{k: d.get(k) for k in ('bond_name', 'yield_pct', 'volume_wan', 'our_direction')} for d in projection.get('deals') or []]
        out['ok'] = any(match(d) for d in pool)
    else:
        raise ValueError(f'UNKNOWN_OVERRIDE_RULE: {rule}')
    return out


def apply_override(ov: dict, checks: list[dict], projection: dict, ctx: dict) -> list[dict]:
    """按覆盖表改写一条用例的检查项：fields 中的字段整体替换（None=不校验），deal_only 去掉询价价量字段，extra 追加。"""
    out = list(checks)
    if ov.get('deal_only'):
        out = [c for c in out if c['field'] not in DEAL_VALUE_FIELDS]
    for f, spec in (ov.get('fields') or {}).items():
        out = [c for c in out if c['field'] != f]
        if spec is not None:
            out.append(_eval_spec(f, spec, projection, ctx))
    for ex in ov.get('extra') or []:
        out.append(_eval_extra(ex, projection, ctx))
    for c in out:
        if c['rule'].startswith('K:'):
            c['k'] = ov.get('k')
    return out


def make_keep_resolver(seg_turns: list[dict], idx: int, cells_of: Callable[[str], dict],
                       prev_projection: Any) -> Callable[[str], tuple[str, Any]]:
    """K6“不更新=与上一轮相同”：沿同一会话段向前回溯上一轮的确定期望（覆盖表优先，其次单元格）；
    回溯不到确定值时，退回到“与本次运行上一轮输出相同”。"""
    overrides = _facade_attr('CONFIRMED_OVERRIDES', CONFIRMED_OVERRIDES)

    def resolve(field: str) -> tuple[str, Any]:
        j = idx - 1
        while j >= 0:
            tid = seg_turns[j]['id']
            ov = overrides.get(tid) or {}
            spec = None
            ovf = ov.get('fields') or {}
            if field in ovf:
                s = ovf[field]
                if s is None:
                    break
                spec = (s['rule'], s.get('value')) if s['rule'] != 'keep' else ('keep', None)
                if spec[0] == 'names':
                    break
            elif ov.get('deal_only') and field in DEAL_VALUE_FIELDS:
                break
            else:
                spec = _static_spec(field, cells_of(tid).get(field))
            if spec is None:
                break
            if spec[0] != 'keep':
                return spec
            j -= 1
        return ('dynamic', MISSING if prev_projection is None else (prev_projection or {}).get(field))
    return resolve
