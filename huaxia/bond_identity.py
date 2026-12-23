"""现券和资金共用的主数据校验及逐券风险，不修改消息原文和交易状态。"""

from __future__ import annotations

import math
import re
import unicodedata
from typing import Any

def _bond_identity_in_sandbox() -> bool:
    """Dify 沙箱约定：构建期注入 _DIFY_SANDBOX=True，或代码没有 __file__（内联到 code 节点）。"""
    return bool(globals().get('_DIFY_SANDBOX')) or '__file__' not in globals()


_monotonic = None
if not _bond_identity_in_sandbox():
    import time as _time  # noqa: PLC0415
    _monotonic = _time.monotonic


_BOND_IDENTITY_FUZZY_ERRORS = None
if not _bond_identity_in_sandbox():
    try:
        from huaxia.fuzzy_errors import EsResponseError, MasterRefreshError, MatchDeadline
        _BOND_IDENTITY_FUZZY_ERRORS = True
    except ImportError:
        pass
if not _BOND_IDENTITY_FUZZY_ERRORS:  # Dify Python3 隔离沙箱内不访问远端 ES，也不尝试导入 huaxia.*
    class MatchDeadline(TimeoutError):  # type: ignore[no-redef]
        def __init__(self, reason: str = 'MATCH_DEADLINE') -> None:
            self.reason = reason
            super().__init__(reason)

    class EsResponseError(RuntimeError):  # type: ignore[no-redef]
        def __init__(self, reason: str = 'ES_HTTP_ERROR', status: Any = None) -> None:
            self.reason = reason
            self.status = status
            super().__init__(reason)

    class MasterRefreshError(RuntimeError):  # type: ignore[no-redef]
        pass


def _log_warning(msg: str, *args: Any) -> None:
    """惰性日志：避免顶层 import logging 触发 Dify 1.18 沙箱 seccomp 拦截；沙箱内直接不记日志。"""
    if _bond_identity_in_sandbox():
        return
    try:
        import logging as _logging  # noqa: PLC0415
        _logging.getLogger(__name__).warning(msg, *args)
    except Exception:  # noqa: BLE001
        pass


_CODE = re.compile(r'([0-9]{6,12})(?:\.([A-Z]{2,4}))?')


class _BondSearchAborted(Exception):
    """检索失败时中止同一债券的回退查询，只向调用方传递原因码。"""

    def __init__(self, cause: Exception) -> None:
        if isinstance(cause, (MatchDeadline, EsResponseError, MasterRefreshError)):
            self.reason = getattr(cause, 'reason', None) or type(cause).__name__
        elif isinstance(cause, TypeError):
            self.reason = 'BOND_SEARCH_TYPE_ERROR'
        else:
            self.reason = 'BOND_SEARCH_FAILED'
        super().__init__(self.reason)


def bond_code_parts(code: str | None, market: str | None = None) -> tuple[str, str]:
    """只拆显式市场，不通过券码前缀猜市场，也不截断长券码。"""
    raw = str(code or '').strip().upper()
    suffix = str(market or '').strip().upper().lstrip('.')
    match = _CODE.fullmatch(raw)
    if match:
        return match[1], match[2] or suffix
    return raw, suffix if not raw else ''


def bond_code_display(code: str | None, market: str | None = None) -> str:
    digits, suffix = bond_code_parts(code, market)
    return f'{digits}.{suffix}' if digits and suffix else digits


def bond_lookup_key(code: str, market: str, name: str) -> str:
    suffix = str(market or '').strip().upper().lstrip('.')
    combined = bond_code_display(code, suffix)
    if combined:
        return f'{combined}@{name}' if name else combined
    return f'{name}@{suffix}' if suffix else name


def bond_name_key(name: str | None) -> str:
    """保留 BC、分层和括号中的品种标识。"""
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(name or ''))).upper()


def bond_name_parts(name):
    """拆出明确写出的发行年、主体、品种、期次、分层及括注，不从主数据猜缺项。"""
    key = bond_name_key(name)
    body = re.sub(r'\([^()]*\)', '', key)
    year = re.match(r'^\d{2}(?=\D)', body)
    body = body[2:] if year else body
    suffix = re.search(
        r'(?<=\D)(?:(\d{1,4})(优先?[A-Z]{0,2}\d{0,2}|次级?[A-Z]{0,2}\d{0,2}|夹层[A-Z]{0,2}\d{0,2}|[A-Z]{1,2}\d{0,2})?'
        r'|(优先?[A-Z]{0,2}\d{0,2}|次级?[A-Z]{0,2}\d{0,2}|夹层[A-Z]{0,2}\d{0,2}))$',
        body,
    )
    stem = body[:suffix.start()] if suffix else body
    product = re.search(r'(?<=\S)(?:ABN|PPN|MTN|SCP|CP|CD|GN|二级资本债|永续债|[KYDFCG])$', stem)
    raw_layer = (suffix[2] or suffix[3] or '') if suffix else ''
    return {
        'name': name, 'key': key, 'year': year[0] if year else '',
        'issuer': stem[:product.start()] if product else stem, 'product': product[0] if product else '',
        'series': (suffix[1] or '') if suffix else '',
        # “优”是“优先”的简写、“次”是“次级”的简写，保留尾部层级码（如 优A/优B/优A1）。
        'layer': re.sub(r'^优先', '优', re.sub(r'^次级', '次', raw_layer)),
        'note': ''.join(re.findall(r'\([^()]*\)', key)),
    }


def bond_name_conflict(name_a, name_b):
    if not name_a or not name_b or name_a == name_b:
        return False
    a, b = bond_name_parts(name_a), bond_name_parts(name_b)
    if a['year'] and b['year'] and a['year'] != b['year']:
        return True
    if a['series'] and b['series']:
        return int(a['series']) != int(b['series']) or a['layer'] != b['layer']
    return bool(a['layer'] and b['layer'] and a['layer'] != b['layer'])


def _name_matches(name: str, hit: dict) -> bool:
    key = bond_name_key(name)
    short = bond_name_key(
        hit.get('short_name') or hit.get('name') or hit.get('bond_name') or hit.get('entity_name')
    )
    if not key:
        return False
    if key in (short, bond_name_key(hit.get('full_name'))):
        return True
    # 分层/期次明确冲突时别名不能抹掉；“优”与“优先”已在 bond_name_parts 归一，不再误判冲突。
    if bond_name_conflict(key, short):
        return False
    if any(key == bond_name_key(alias) for alias in hit.get('aliases') or []):
        return True
    if (
        hit.get('matched_on') == 'alias'
        and hit.get('match_stage') == 'exact'
        and key == bond_name_key(hit.get('matched_value'))
    ):
        return True

    # 允许简称省略通用债券字样及格式分隔符，发行人、年份、期次、品种和分层必须一致。
    def compact(text: str) -> str:
        text = re.sub(r'(?<=[\u4e00-\u9fffA-Z])[-·](?=\d)', '', text)
        return re.sub(r'债券?(?=\d+[A-Z]*$)', '', text)

    core = compact(key)
    return bool(
        re.search(r'\d', core) and len(re.findall(r'[\u4e00-\u9fff]', core)) >= 2 and core == compact(short)
    )


def _score(hit: dict) -> float:
    for field in ('es_score', '_score', 'score'):
        if hit.get(field) is not None:
            try:
                score = float(hit[field])
            except (TypeError, ValueError):
                return 0.0
            return score if math.isfinite(score) else 0.0
    return 0.0


def bond_hit_matches(hit: dict | None, code: str = '', market: str = '', name: str = '') -> bool:
    """槽位、历史附带实体及跨行索引在使用前均需核对同一只券。"""
    if (
        not isinstance(hit, dict)
        or hit.get('entity_type', 'bond') != 'bond'
        or hit.get('match_status') == 'ambiguous'
    ):
        return False
    digits, suffix = bond_code_parts(code, market)
    candidate = str(hit.get('code') or hit.get('bond_code') or hit.get('entity_code') or '').strip().upper()
    match = _CODE.fullmatch(candidate)
    if not match or (digits and digits != match[1]) or (suffix and suffix != match[2]):
        return False
    if market and str(market).strip().upper().lstrip('.') != suffix:
        return False
    name = str(name or '').strip()
    if name and not _name_matches(name, hit):
        return False
    if hit.get('match_status') == 'review_required' or hit.get('review_required'):
        return bool(
            (digits and hit.get('matched_on') == 'code' and hit.get('match_stage') == 'contains')
            or (name and _name_matches(name, hit) and not digits)
        )
    return bool(digits or name)


def bond_span_matches(hit: dict) -> bool:
    """全文分词可能只命中较长券码的一截，不可据此生成一只新的押券。"""
    token = str(hit.get('text') or '').strip()
    if hit.get('matched_on') == 'code' or _CODE.fullmatch(token.upper()):
        return bond_hit_matches(hit, code=token)
    return bond_hit_matches(hit, name=token)


def _valid_bond_hit(hit: Any) -> bool:
    if not isinstance(hit, dict):
        return False
    aliases = hit.get('aliases')
    return aliases is None or (
        isinstance(aliases, (list, tuple)) and all(isinstance(alias, str) for alias in aliases)
    )


def bond_search_matches(response: Any) -> list[dict]:
    """空列表表示未命中。无效响应不能当作空列表进入本轮缓存。"""
    hits = response.get('matches') if isinstance(response, dict) else None
    if not isinstance(hits, list) or not all(_valid_bond_hit(hit) for hit in hits):
        raise EsResponseError('ES_INVALID_RESPONSE')
    return hits


def _search(
    service: Any,
    query: str,
    *,
    abort_on_transport_error: bool = False,
    deadline: float | None = None,
) -> list[dict]:
    if not query or service is None:
        return []
    if deadline is not None and _monotonic is not None and _monotonic() >= deadline:
        failure = _BondSearchAborted(MatchDeadline('TURN_BUDGET_EXCEEDED'))
        if abort_on_transport_error:
            raise failure
        _log_warning('[BOND_IDENTITY] search skipped: %s', failure.reason)
        return []
    try:
        if callable(getattr(type(service), 'fuzzy_match_cached', None)):
            res = service.fuzzy_match_cached(
                {'text': query, 'entity_types': ['bond'], 'size': 100},
                respect_circuit_breaker=True,
            )
            hits = bond_search_matches(res)
        else:
            es_base = getattr(service, 'es_base_url', None)
            cb = getattr(service, 'circuit_breaker', None)
            if (
                isinstance(es_base, str)
                and es_base
                and cb is not None
                and callable(getattr(cb, 'is_open', None))
                and cb.is_open() is True
            ):
                raise EsResponseError('ES_CIRCUIT_OPEN')
            if hasattr(service, 'fuzzy_match'):
                hits = bond_search_matches(service.fuzzy_match({'text': query, 'entity_types': ['bond'], 'size': 100}))
            elif hasattr(service, 'lookup_best_entity'):
                hit = service.lookup_best_entity(query, ('bond',))
                hits = [] if hit is None else [hit]
            elif hasattr(service, 'search_entities'):
                hits = service.search_entities(query, entity_types=['bond'], top_k=100)
            elif hasattr(service, 'search'):
                res = service.search(query, category='bond', size=100)
                hits = res.get('items', res.get('hits')) if isinstance(res, dict) else res
            else:
                return []
        if not isinstance(hits, (list, tuple)) or not all(_valid_bond_hit(h) for h in hits):
            raise EsResponseError('ES_INVALID_RESPONSE')
        return [h for h in hits if h.get('match_status') != 'ambiguous']
    except Exception as exc:  # 可插拔后端异常保留原值，错误信息不写入业务结果。
        failure = _BondSearchAborted(exc)
        if abort_on_transport_error:
            raise failure from exc
        _log_warning('[BOND_IDENTITY] search failed: %s', failure.reason)
        return []


def _risk(field: str, original: str, master: str, reason: str) -> dict:
    return {
        'source': 'bond_identity',
        'severity': 'high',
        'code': 'BOND_IDENTITY_CONFLICT',
        'field': field,
        'rule_value': original,
        'suspected_value': master,
        'reason': '高风险，' + reason,
    }


def _bond_select(hits: list[dict], market: str, name: str, code: str) -> tuple[dict | None, dict | None]:
    # 同一只券的多个词片只计一次。同分时保留服务顺序。
    unique: dict[str, dict] = {}
    for hit in hits:
        key = bond_code_display(hit.get('code') or hit.get('bond_code') or hit.get('entity_code'))
        if key not in unique or _score(hit) > _score(unique[key]):
            unique[key] = hit
    if not unique:
        return None, None
    markets = {bond_code_parts(k)[1] for k in unique}
    prefer_ib = not market and 'IB' in markets and len(markets) > 1
    eligible = [h for k, h in unique.items() if not prefer_ib or k.endswith('.IB')]
    chosen = dict(max(eligible, key=_score))
    chosen.setdefault('match_status', 'matched')
    chosen.setdefault('review_required', False)
    if len(unique) == 1:
        return chosen, None
    chosen_code = bond_code_display(
        chosen.get('code') or chosen.get('bond_code') or chosen.get('entity_code')
    )
    by_es = chosen.get('es_score') is not None or chosen.get('_score') is not None
    basis = ('跨市场优先银行间，' if prefer_ib else '') + ('按 ES 原始分' if by_es else '按本地匹配分')
    reason = f'匹配到 {len(unique)} 只债券，{basis}最高选取 {chosen_code}，同分按返回顺序'
    risk = _risk('bond_code', code or name, chosen_code, reason)
    risk.update(
        code='BOND_MULTIPLE_MATCHES',
        candidate_count=len(unique),
        selection_basis=basis,
        selected_code=chosen_code,
        es_score=_score(chosen) if by_es else None,
    )
    return chosen, risk


_select = _bond_select


def resolve_bond_identity(
    service: Any,
    code: str = '',
    market: str = '',
    name: str = '',
    *,
    warnings: list[dict] | None = None,
    deadline: float | None = None,
) -> tuple[dict | None, dict | None]:
    """先限制原文明示条件，再消歧。仅独立可验证的码名冲突才标记为主数据冲突。"""
    name = str(name or '').strip()
    digits, suffix = bond_code_parts(code, market)
    combined = bond_code_display(code, market)
    if not (combined or name) or (combined and not _CODE.fullmatch(combined)):
        return None, None
    if market and str(market).strip().upper().lstrip('.') != suffix:
        return None, _risk('market', str(market), suffix, f'券码 {combined} 的市场与所填市场 {market} 不一致')

    try:
        code_hits = (
            [h for h in _search(service, combined, abort_on_transport_error=True, deadline=deadline) if bond_hit_matches(h, digits)]
            if combined
            else []
        )
        if suffix and digits and not code_hits:
            code_hits = [
                h for h in _search(service, digits, abort_on_transport_error=True, deadline=deadline)
                if bond_hit_matches(h, digits)
            ]
        exact_code = [h for h in code_hits if bond_hit_matches(h, digits, suffix)]
        if exact_code and not name:
            return _bond_select(exact_code, suffix, name, combined)
        if exact_code and combined and bond_name_key(name) in (bond_name_key(combined), bond_name_key(digits)):
            return _bond_select(exact_code, suffix, '', combined)
        compatible = [h for h in exact_code if _name_matches(name, h)]
        if compatible:
            return _bond_select(compatible, suffix, name, combined)
        # 若显式市场与已命中的同数字代码+同简称主数据市场直接冲突，无需再发第 3 次按简称查 ES。
        if suffix and code_hits and not exact_code and name and any(_name_matches(name, h) for h in code_hits):
            name_hits = []
        elif name:
            name_hits = [
                h for h in _search(service, name, abort_on_transport_error=True, deadline=deadline)
                if bond_hit_matches(h, name=name)
            ]
        else:
            name_hits = []
    except _BondSearchAborted as aborted:
        reason = aborted.reason
        if warnings is not None:
            warnings.append({
                'source': 'bond_identity',
                'code': str(reason),
                'query': combined or name,
                'reason': f'债券主数据查询失败（{reason}），保留原值未核实',
            })
        else:
            _log_warning('[BOND_IDENTITY] aborted fallback queries: %s', reason)
        return None, None
    compatible = [h for h in name_hits if bond_hit_matches(h, digits, suffix, name)]
    if compatible:
        return _bond_select(compatible, suffix, name, combined)

    if suffix and ((code_hits and not exact_code) or (not digits and name_hits)):
        other = bond_code_parts((code_hits or name_hits)[0].get('code'))[1]
        if other:
            return None, _risk(
                'market', suffix, other, f'{combined or name} 的显式市场 {suffix} 与主数据市场 {other} 不一致'
            )
    if name_hits and digits:
        same_digits = [h for h in name_hits if bond_code_parts(h.get('code'))[0] == digits]
        best, _ = _bond_select(same_digits or name_hits, '', name, combined)
        other = str((best or {}).get('code') or '')
        if same_digits and suffix and bond_code_parts(other)[1]:
            return None, _risk(
                'market',
                suffix,
                bond_code_parts(other)[1],
                f'原券码 {combined} 与简称 {name} 对应的 {other} 市场不一致',
            )
        if other and not same_digits:
            reason = f'原券码 {combined} 与主数据中简称 {name} 对应的 {other} 不一致'
            if len(exact_code) == 1 and exact_code[0].get('short_name'):
                reason += f'，该券码对应简称 {exact_code[0]["short_name"]}'
            return None, _risk('bond_code', combined, other, reason)
    if exact_code and name:
        shorts = {str(h.get('short_name') or '') for h in exact_code}
        if len(shorts) == 1 and '' not in shorts:
            other = next(iter(shorts))
            return None, _risk(
                'bond_name', name, other, f'原简称 {name} 与主数据中券码 {combined} 对应的 {other} 不一致'
            )
    return None, None


def lookup_bond_entity(service: Any, code: str = '', market: str = '', name: str = '') -> dict | None:
    return resolve_bond_identity(service, code, market, name)[0]


def bound_bond_entity(fields: dict, lookup: dict) -> dict | None:
    """页面与 MQ 使用相同的逐券校验，跨行复用的裸码和简称不覆盖本行。"""
    code = str(fields.get('bond_code') or '').strip()
    market = str(fields.get('market') or '').strip()
    name = str(fields.get('bond_name_raw') or fields.get('bond_name') or '').strip()
    for key in (
        bond_lookup_key(code, market, name),
        bond_code_display(code, market),
        code,
        name,
        bond_lookup_key('', market, name),
    ):
        if key and bond_hit_matches(lookup.get(key), code, market, name):
            return lookup[key]
    hit = fields.get('es_entity')
    return hit if bond_hit_matches(hit, code, market, name) else None


def bond_risk_text(flags: list[dict], ref: str) -> str:
    return ' / '.join(dict.fromkeys(
        f['reason'] for f in flags if f.get('source') == 'bond_identity'
        and (f.get('target_ref') == ref or (ref and f.get('related_quote_id') == ref))
    ))
