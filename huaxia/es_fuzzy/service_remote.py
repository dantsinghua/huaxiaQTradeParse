"""EsFuzzyService 远端 Elasticsearch 7.17 _msearch 查询构建与命中解析 Mixin。"""
from __future__ import annotations

from collections import defaultdict
from fnmatch import fnmatchcase
import http.client
import json
import logging
import math
import re
import time
import unicodedata
import urllib.error

from huaxia.entity_resolution import normalize_entity_code
from huaxia.es_sync_fuzzy import (
    DASH_CONNECTOR_RE,
    DECORATIVE_SYMBOL_RE,
    INSTITUTION_GENEALOGY_ALIASES,
    ZERO_WIDTH_RE,
    decompose_institution_name,
)
from huaxia.fuzzy_errors import EsResponseError, MatchDeadline, fuzzy_error_response, match_error_response
from .constants import (
    DIRECT_AFFILIATION_BRIDGE_RE,
    ENABLED_ENTITY_TYPES,
    PLAN_GENERIC_TYPE_SUFFIX_RE,
    PRIMARY_CODE_META_KEY,
    _INST_ABBR_FULL_LOOKUP,
    _INST_ABBR_REPLACE_RE,
)
from .features import (
    _contract_org_prefixes,
    _extract_distinctive_cjk_runs,
    classify_span_entity_routing,
    derive_institution_affiliation_prefixes,
    expand_institution_query_text,
    extract_financial_features,
)
from .scoring import _INST_LEGAL_SUFFIX_RE, _extract_non_unit_brand_cjk, align_span_to_field
from .tokenizer import (
    _is_boilerplate_for_entity_type,
    _is_non_entity_noise_span,
    extract_entity_triplet,
    is_generic_boilerplate_span,
)
from .transport import _SearchBudget


class EsFuzzyRemoteMixin:
    """远端 Elasticsearch 查询计划、批量检索与三阶段命中过滤 Mixin。"""

    def _search_remote_es(self, spans: list[dict], requested_types: list[str], size: int = 5, *, full_text: str = '') -> list[dict]:
        """精确搜索、定向召回和必要的容错共用一次远程匹配的时间预算。"""
        eff_timeout = float(self.es_timeout)
        tls = getattr(self, '_local_tls', None)
        turn_deadline = getattr(tls, 'turn_deadline', None) if tls is not None else None
        if turn_deadline is not None:
            rem = turn_deadline - time.monotonic()
            if rem <= 0.0:
                raise MatchDeadline('TURN_BUDGET_EXCEEDED')
            eff_timeout = min(eff_timeout, max(0.08, rem))
        budget = _SearchBudget(eff_timeout)
        started = time.perf_counter()
        outcome = 'ok'
        try:
            return self._query_remote_es(spans, requested_types, size, full_text, budget)
        except Exception as exc:
            outcome = match_error_response(exc)[1]['error']
            raise
        finally:
            budget.close()
            elapsed = round((time.perf_counter() - started) * 1000)
            if outcome != 'ok' or elapsed >= 1000:
                logging.getLogger('huaxia.msg_receiver.es').warning(
                    '[ES_FUZZY] result=%s phase=%s batches=%d queries=%d wall_ms=%d es_ms=%d '
                    'gram=%s narrowed=%d exact_http_ms=%d prefix_http_ms=%d fallback_http_ms=%d',
                    outcome, budget.phase, budget.batches, budget.queries, elapsed, budget.es_ms,
                    budget.grams, budget.narrowed, budget.http_ms['exact'],
                    budget.http_ms['prefix'], budget.http_ms['fallback'],
                )

    def _query_remote_es(self, spans, requested_types, size, full_text, budget: _SearchBudget) -> list[dict]:
        batch_size = 8
        _remaining = budget.remaining
        sync_status = self._last_remote_sync_status
        revision = self._index_revision
        endpoint = (self.es_base_url, self.es_index)

        def _same_index() -> bool:
            # 本服务切换索引或正在同步时，不能根据上一批的候选排除新文档。
            # 不等同步锁，避免用完本次检索的剩余时间。
            if not self._lock.acquire(blocking=False):
                return False
            try:
                return (not self._index_writers and revision == self._index_revision
                        and sync_status is self._last_remote_sync_status
                        and endpoint == (self.es_base_url, self.es_index))
            finally:
                self._lock.release()

        cn_small = {
            1: '一', 2: '二', 3: '三', 4: '四', 5: '五', 6: '六', 7: '七', 8: '八', 9: '九', 10: '十',
            11: '十一', 12: '十二', 13: '十三', 14: '十四', 15: '十五', 16: '十六', 17: '十七', 18: '十八', 19: '十九', 20: '二十',
        }
        inst_filler_chars = {'信', '托', '理', '财', '资', '管', '证', '券', '基', '金', '银', '行', '财', '富', '公', '司', '有', '限'}

        def _wildcard_lit(s: str) -> str:
            return ''.join('\\' + ch if ch in '*?\\' else ch for ch in s)

        def _serial_tokens(ser: str) -> list[str]:
            toks = [ser]
            if ser.isdigit():
                iv = int(ser)
                if 1 <= iv <= 9:
                    z2 = f'{iv:02d}'
                    if z2 not in toks:
                        toks.append(z2)
                if iv in cn_small:
                    toks.append(cn_small[iv])
            return toks

        def _tenor_tokens(t_code: str) -> list[str]:
            toks: list[str] = []
            if '-' in t_code:
                m_rg = re.match(r'^(\d+-\d+)', t_code)
                if m_rg:
                    toks.append(m_rg.group(1))
                return toks
            m_n = re.match(r'^(\d+)([DMY])$', t_code)
            if not m_n:
                return toks
            iv, unit = int(m_n.group(1)), m_n.group(2)
            toks.append(str(iv))
            if iv in cn_small:
                toks.append(cn_small[iv])
                if iv == 2:
                    toks.append('两')
            if t_code == '6M':
                toks.extend(['半年', '六个月', '6个月'])
            elif t_code == '2M':
                toks.extend(['双月', '两个月'])
            elif t_code == '1Y':
                toks.extend(['一年', '12个月'])
            elif t_code == '2Y':
                toks.extend(['两年', '24个月'])
            elif t_code == '14D':
                toks.extend(['十四', '双周', '2周'])
            elif t_code == '18M':
                toks.append('十八')
            elif t_code == '30D':
                toks.append('三十')
            return list(dict.fromkeys(toks))

        def _prefix_skeleton_patterns(raw_s: str, et: str) -> list[str]:
            """用已知的名称字头、机构前缀或年份限制通配范围。"""
            pats: list[str] = []
            nfkc_s = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_s)).strip()
            nfkc_s = DECORATIVE_SYMBOL_RE.sub('', nfkc_s).strip()
            comp = re.sub(r'\s+', '', nfkc_s)
            if not comp or len(comp) < 2:
                return pats
            no_dash = DASH_CONNECTOR_RE.sub('', comp)
            dot_dash = DASH_CONNECTOR_RE.sub('·', comp)
            hyph_dash = DASH_CONNECTOR_RE.sub('-', comp)
            for v in dict.fromkeys([nfkc_s, comp, no_dash, hyph_dash, dot_dash]):
                if 2 <= len(v) <= 36 and ' ' not in v:
                    pats.append(_wildcard_lit(v) + '*')

            if et == 'institution':
                exp_s = expand_institution_query_text(raw_s)
                exp_comp = re.sub(r'\s+', '', exp_s)
                exp_nodash = DASH_CONNECTOR_RE.sub('', exp_comp)
                if exp_comp and exp_comp != comp and len(exp_comp) <= 48:
                    pats.append(_wildcard_lit(exp_comp) + '*')
                if exp_nodash and exp_nodash != no_dash and len(exp_nodash) <= 48:
                    pats.append(_wildcard_lit(exp_nodash) + '*')
                g_key = no_dash.casefold()
                if g_key in INSTITUTION_GENEALOGY_ALIASES:
                    _, _, es_prefs = INSTITUTION_GENEALOGY_ALIASES[g_key]
                    for ep in es_prefs:
                        pats.append(_wildcard_lit(ep) + '*')
                else:
                    qi = decompose_institution_name(exp_s or raw_s)
                    if qi['stem'] and len(qi['stem']) >= 2:
                        st_lit = _wildcard_lit(qi['stem'])
                        if qi.get('branch_core'):
                            br_lit = _wildcard_lit(qi['branch_core'])
                            pats.append(f'{st_lit}*{br_lit}*')
                            if exp_nodash and exp_nodash != no_dash:
                                pats.append(f'{_wildcard_lit(exp_nodash[:4])}*{br_lit}*')
                        elif qi['license'] == '资管':
                            pats.append(f'{st_lit}*资管*')
                            pats.append(f'{st_lit}*资产管理*')
                            pats.append(f'上海{st_lit}*资管*')
                        elif qi['license']:
                            pats.append(f'{st_lit}*{_wildcard_lit(qi["license"])}*')

            # 全 entity_type 通用：机构全称前缀可缩略且含特征品牌段时，生成零前导通配符骨架（如“交通银行理财施罗德基金”->“交银*施罗德*”）
            q_contracted = _contract_org_prefixes(no_dash)
            if q_contracted and q_contracted != no_dash and len(q_contracted) >= 4:
                c_runs = _extract_distinctive_cjk_runs(q_contracted)
                c_head2 = _wildcard_lit(q_contracted[:2])
                if c_runs:
                    for cr in c_runs[-2:]:
                        if cr != q_contracted[:2]:
                            pats.append(f'{c_head2}*{_wildcard_lit(cr)}*')
                pats.append(_wildcard_lit(q_contracted) + '*')

            qf = extract_financial_features(raw_s, et)
            cjk = _extract_non_unit_brand_cjk(raw_s, qf)

            # A. 中文机构/品牌字头锚定（如 "中粮福临7号" -> "中粮*福*7*", "中粮*7*"；"中银惠利6个月定开债A" -> "中银*半年*A*"）
            if not comp[0].isascii() and len(cjk) >= 2:
                head2 = _wildcard_lit(''.join(cjk[:2]))
                brand_chars = [ch for ch in cjk[2:] if ch not in inst_filler_chars]
                if qf['serials']:
                    for st in _serial_tokens(qf['serials'][0]):
                        st_lit = _wildcard_lit(st)
                        for bch in brand_chars[:2]:
                            pats.append(f'{head2}*{_wildcard_lit(bch)}*{st_lit}*')
                        pats.append(f'{head2}*{st_lit}*')
                elif qf['tenors']:
                    for tn in _tenor_tokens(qf['tenors'][0])[:4]:
                        tn_lit = _wildcard_lit(tn)
                        if qf['classes']:
                            pats.append(f'{head2}*{tn_lit}*{_wildcard_lit(qf["classes"][0])}*')
                        pats.append(f'{head2}*{tn_lit}*')
                elif len(cjk) >= 4:
                    tail2 = _wildcard_lit(''.join(cjk[-2:]))
                    pats.append(f'{head2}*{tail2}*')

            # B. 年份数字开头债券简称/全称骨架（如 "25 农行 二级 01A" -> "25*农行*1*"；"2000国开一期" -> "2000*国*一*", "00*国开*1*"）
            m_num = re.match(r'^(\d{2,4})', comp)
            if m_num and cjk:
                y_lead = m_num.group(1)
                iss2 = _wildcard_lit(''.join(cjk[:2])) if len(cjk) >= 2 else _wildcard_lit(cjk[0])
                iss1 = _wildcard_lit(cjk[0])
                ser_list = _serial_tokens(qf['serials'][0]) if qf['serials'] else ['']
                for st in ser_list:
                    st_seg = f'*{_wildcard_lit(st)}*' if st else '*'
                    pats.append(f'{y_lead}*{iss2}{st_seg}')
                    pats.append(f'{y_lead}*{iss1}{st_seg}')
                    if len(y_lead) == 4:
                        pats.append(f'{y_lead[-2:]}*{iss2}{st_seg}')
                    elif len(y_lead) == 2:
                        pats.append(f'20{y_lead}*{iss1}{st_seg}')
            return list(dict.fromkeys(pats))[:18]

        def _fallback_patterns(raw_s: str, et: str, gov_prefixes: tuple[str, ...], use_grams: bool) -> list[str]:
            """保留机构锚点。只有未确认分词索引可用时，才为旧索引生成有限的子串和错字模式。"""
            out: list[str] = []
            nfkc_s = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_s)).strip()
            nfkc_s = DECORATIVE_SYMBOL_RE.sub('', nfkc_s).strip()
            comp = re.sub(r'\s+', '', nfkc_s)
            no_dash = DASH_CONNECTOR_RE.sub('', comp)
            qf = extract_financial_features(raw_s, et)
            cjk = _extract_non_unit_brand_cjk(raw_s, qf)

            # A. 若前文存在 `<机构> 的 <产品>` 直接支配机构，优先构造零前导 `*` 的机构前缀关联骨架（如 `国泰海通*利*A*`、`海通证券*优*`）
            if et in ('plan', 'product') and gov_prefixes:
                for gp in gov_prefixes[:3]:
                    gp_lit = _wildcard_lit(gp)
                    if qf['serials']:
                        out.append(f'{gp_lit}*{_wildcard_lit(qf["serials"][0])}*')
                    if cjk:
                        out.append(f'{gp_lit}*{_wildcard_lit(cjk[0])}*')
                        if len(cjk) >= 2:
                            out.append(f'{gp_lit}*{_wildcard_lit(cjk[-1])}*')
                    if qf['classes']:
                        out.append(f'{gp_lit}*{_wildcard_lit(qf["classes"][0])}')
                    out.append(f'{gp_lit}*')

            if use_grams:
                return list(dict.fromkeys(out))[:12]

            for cand in dict.fromkeys([raw_s.strip(), nfkc_s, comp, no_dash]):
                if 2 <= len(cand) <= 32:
                    out.append('*' + _wildcard_lit(cand) + '*')
            if len(cjk) >= 2:
                b_full = _wildcard_lit(''.join(cjk[:4]))
                b2 = _wildcard_lit(''.join(cjk[:2]))
                b_heads = list(dict.fromkeys([b_full, b2]))
                if qf['serials']:
                    for bh in b_heads:
                        for st in _serial_tokens(qf['serials'][0]):
                            out.append(f'*{bh}*{_wildcard_lit(st)}*')
                if qf['tenors']:
                    for bh in b_heads:
                        for tn in _tenor_tokens(qf['tenors'][0])[:3]:
                            if qf['serials']:
                                out.append(f'*{bh}*{_wildcard_lit(tn)}*{_wildcard_lit(qf["serials"][0])}*')
                            elif qf['classes']:
                                out.append(f'*{bh}*{_wildcard_lit(tn)}*{_wildcard_lit(qf["classes"][0])}*')
                            out.append(f'*{bh}*{_wildcard_lit(tn)}*')
                # 支持品牌核中间单字同音异写（如 "君德利A" -> `*君?利*` 召回 `国泰海通君得利短债A`）
                if 3 <= len(cjk) <= 6:
                    c_lits = [_wildcard_lit(ch) for ch in cjk]
                    for idx_c in range(len(c_lits)):
                        pat_c = '*' + ''.join(c_lits[:idx_c]) + '?' + ''.join(c_lits[idx_c + 1 :]) + '*'
                        out.append(pat_c)
            if 4 <= len(no_dash) <= 16:
                chars = [_wildcard_lit(c) for c in no_dash]
                for i in range(len(chars)):
                    out.append('*' + ''.join(chars[:i]) + '?' + ''.join(chars[i + 1 :]) + '*')
            return list(dict.fromkeys(out))[:12]

        def _check_row(row: dict) -> None:
            if (not isinstance(row.get('timed_out', False), bool)
                    or type(row.get('status', 200)) is not int):
                raise EsResponseError('ES_INVALID_RESPONSE')
            error = row.get('error')
            kind = error.get('type') if isinstance(error, dict) else None
            if row.get('timed_out') or row.get('status') in (408, 504) or kind == 'timeout_exception':
                raise EsResponseError('ES_SEARCH_TIMEOUT', row.get('status'))
            if row.get('status') == 429 or kind == 'es_rejected_execution_exception':
                raise EsResponseError('ES_REJECTED', row.get('status'))
            if row.get('status') == 503:
                raise EsResponseError('ES_ITEM_ERROR', 503)
            shards = row.get('_shards', {})
            if error is not None or row.get('status', 200) != 200:
                raise EsResponseError('ES_ITEM_ERROR', row.get('status'))
            if not isinstance(shards, dict):
                raise EsResponseError('ES_INVALID_RESPONSE')
            if shards.get('failed'):
                raise EsResponseError('ES_SHARD_FAILED')
            hits = row.get('hits')
            if (not isinstance(hits, dict) or not isinstance(hits.get('hits'), list)
                    or not all(isinstance(hit, dict) for hit in hits['hits'])):
                raise EsResponseError('ES_INVALID_RESPONSE')

        def _msearch(bodies: list[dict], *, deferred: int = 0, cache_probe: dict | None = None) -> list[dict]:
            if not bodies:
                return []
            # 相同检索条件只发一次，按原顺序还原到每个位置，保留重复提及的跨度。
            keys = [json.dumps(b, ensure_ascii=False, separators=(',', ':')) for b in bodies]
            # 预取行仅在使用前验证。必需行有任何错误就中止，禁止按零命中扩大检索。
            required = set(keys[:len(keys) - deferred])
            by_key = dict(zip(keys, bodies))
            unique = list(by_key)
            header = json.dumps({'index': self.es_index}, ensure_ascii=False)
            results = {}
            for i in range(0, len(unique), batch_size):
                sub = unique[i : i + batch_size]
                # 不改实例共享超时，其他会话、同步任务和普通 ES 请求互不影响。
                seconds = _remaining()
                lines = []
                for key in sub:
                    limit_ms = max(1, int(seconds * 1000))
                    if by_key[key] is cache_probe:
                        # 只让 ES 缓存旧索引的候选探测。固定 timeout 避免剩余时间抖动破坏 ES request_cache 键，
                        # HTTP 连接仍在本轮精确截止时间关闭，不延长总等待。
                        limit_ms = max(100, math.ceil(self.es_timeout * 1000))
                        lines.append(json.dumps({'index': self.es_index, 'request_cache': True}, ensure_ascii=False))
                    else:
                        lines.append(header)
                    lines.append(json.dumps({**by_key[key], 'timeout': f'{limit_ms}ms'},
                                            ensure_ascii=False, separators=(',', ':')))
                payload = ('\n'.join(lines) + '\n').encode('utf-8')
                budget.batches += 1
                budget.queries += len(sub)
                self._local_tls.search_timeout = seconds
                self._local_tls.search_budget = budget
                http_start = time.perf_counter()
                try:
                    resp = self._es_request('/_msearch', body=payload, method='POST', content_type='application/x-ndjson')
                except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.HTTPException) as exc:
                    if isinstance(exc, urllib.error.HTTPError):
                        exc.close()
                    # 定时断开时可能收到 EOF、断连或残缺的 HTTP 报文。
                    _remaining()
                    _, data = fuzzy_error_response(exc)
                    if data['reason'] == 'ES_IO_TIMEOUT':
                        raise MatchDeadline('ES_IO_TIMEOUT') from exc
                    raise EsResponseError(data['reason'], data.get('upstream_status')) from exc
                except EsResponseError:
                    _remaining()
                    raise
                finally:
                    budget.http_ms[budget.phase] += round((time.perf_counter() - http_start) * 1000)
                    del self._local_tls.search_timeout
                    del self._local_tls.search_budget
                _remaining()
                rows = resp.get('responses') if isinstance(resp, dict) else None
                if (not isinstance(rows, list) or len(rows) != len(sub)
                        or not all(isinstance(row, dict) for row in rows)):
                    raise EsResponseError('ES_INVALID_RESPONSE')
                if isinstance(resp.get('took'), int):
                    budget.es_ms += resp['took']
                for key, row in zip(sub, rows):
                    if key in required:
                        _check_row(row)
                    results[key] = row
            return [results[key] for key in keys]

        name_fields = ('name.keyword', 'short_name', 'aliases.keyword')

        def _patterns(values: list[str]) -> list[dict]:
            return [
                {'wildcard': {field: {'value': value, 'case_insensitive': True}}}
                for value in values for field in name_fields
            ]

        allow_inactive = self._include_inactive_docs()

        def _body(et: str, should: list[dict], limit: int) -> dict:
            # ES 截断前排除明确停用或未审核的行（MASTER_DB_INCLUDE_INACTIVE=true 时保留停用行）。
            must_not = [{'term': {'reviewed': False}}]
            if not allow_inactive:
                must_not.insert(0, {'term': {'active': False}})
            return {
                'size': limit,
                'track_total_hits': False,
                'query': {'bool': {
                    'filter': [{'term': {'entity_type': et}}],
                    'must_not': must_not,
                    'should': should,
                    'minimum_should_match': 1,
                }},
            }

        def _primary(sp: dict, et: str) -> dict:
            st = sp['text']
            normalized = unicodedata.normalize('NFKC', st)
            name_cands = [st, normalized, re.sub(r'\s+', '', normalized)]
            if et == 'institution':
                exp_st = expand_institution_query_text(st)
                if exp_st and exp_st != st:
                    name_cands.append(exp_st)
                    exp_nodash = DASH_CONNECTOR_RE.sub('', re.sub(r'\s+', '', exp_st))
                    if exp_nodash:
                        name_cands.append(exp_nodash)
            names = dict.fromkeys(name_cands)
            codes = dict.fromkeys((st, st.upper(), st.lower(), normalized, normalized.upper(), normalized.lower()))
            code_fields = ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')
            terms = [{'term': {key: v}} for v in names if v for key in name_fields]
            terms.extend({'term': {key: v}} for v in codes for key in code_fields)
            # 编号、期限和人工分词的名称常与主数据写法不同。合并有明确字头的
            # 结构化查询，避免对每个空格组合多发一轮，精确结果仍由评分器优先保留。
            if _structured(sp, et):
                terms.extend(_patterns(_prefix_skeleton_patterns(st, et)))
            # 保留足够的精确并列项，不能因下游只取一条而把重名误判为唯一。
            return _body(et, terms, max(size * 3, 25))

        def _preferred_types(sp: dict, *, strict: bool = False) -> list[str]:
            if len(requested_types) <= 1:
                return requested_types
            if sp.get('code_token'):
                if sp.get('source') == 'composite_code' and sp['text'].upper().endswith('.IB') and 'bond' in requested_types:
                    return ['bond']
                return requested_types
            intent, is_strong = routing[sp['text']]
            if strict and not is_strong:
                return requested_types
            if intent == 'institution':
                narrowed = [t for t in requested_types if t == 'institution']
                return narrowed or requested_types
            if intent == 'bond':
                narrowed = [t for t in requested_types if t == 'bond']
                return narrowed or requested_types
            if intent == 'product_or_plan':
                narrowed = [t for t in requested_types if t in ('plan', 'product')]
                return narrowed or requested_types
            return requested_types

        def _target_types(sp: dict) -> list[str]:
            return _preferred_types(sp, strict=False)

        def _structured(sp: dict, et: str) -> bool:
            if sp.get('code_token') or et not in _target_types(sp):
                return False
            return sp.get('source') == 'space_phrase' or intents[sp['text']] == 'product_or_plan'

        def _extract_inst_discriminative_tails(raw_st: str, exp_str: str, qi_d: dict[str, str]) -> list[str]:
            """提取机构展开串的高区分度尾词/特征词（如 branch_core '南京'/'江苏' 或特征品牌词 '施罗德'），
            用于 name.gram 的 must 约束，避免公共母行名独自满足 60% 冲爆召回窗口。"""
            br_c = qi_d.get('branch_core') or ''
            if br_c:
                if len(br_c) >= 4:
                    return list(dict.fromkeys([br_c[:2], br_c[-2:]]))
                return [br_c]
            raw_clean = re.sub(r'\s+', '', unicodedata.normalize('NFKC', raw_st))
            exp_clean = re.sub(r'\s+', '', unicodedata.normalize('NFKC', exp_str))
            rem_runs: list[str] = []
            if exp_clean and exp_clean != raw_clean:
                replaced_targets: list[str] = []
                residual = raw_clean
                for m_ab in reversed(list(_INST_ABBR_REPLACE_RE.finditer(raw_clean))):
                    mk = m_ab.group(0)
                    tgt_v = _INST_ABBR_FULL_LOOKUP.get(mk, '')
                    if tgt_v and tgt_v != mk and tgt_v in exp_clean:
                        replaced_targets.append(tgt_v)
                        residual = residual[: m_ab.start()] + ' ' + residual[m_ab.end() :]
                for run in _extract_distinctive_cjk_runs(residual):
                    if len(run) >= 2 and not any(run in rt for rt in replaced_targets):
                        rem_runs.append(run)
                if not rem_runs:
                    cjk_toks = re.findall(r'[\u4e00-\u9fff]{2,}', residual)
                    alnum_toks = re.findall(r'[A-Za-z0-9]{2,}', residual)
                    for tok in (*cjk_toks, *alnum_toks):
                        if not any(tok in rt for rt in replaced_targets):
                            rem_runs.append(tok)
                if not rem_runs and len(exp_clean) >= 8:
                    for run in _extract_distinctive_cjk_runs(exp_clean):
                        if len(run) >= 2:
                            rem_runs.append(run)
            return list(dict.fromkeys(rem_runs))[:2]

        def _inst_gram_must_clause(gram_q: str, must_tails: list[str], *, boost: float = 3.0) -> dict:
            base_mm = {
                'multi_match': {
                    'query': gram_q,
                    'fields': ['name.gram', 'aliases.gram'],
                    'minimum_should_match': '60%',
                }
            }
            if not must_tails:
                return base_mm
            must_clauses: list[dict] = [base_mm]
            for tail_tok in must_tails:
                mm_tail: dict = {
                    'query': tail_tok,
                    'fields': ['name.gram', 'aliases.gram'],
                }
                if len(tail_tok) <= 3:
                    mm_tail['operator'] = 'and'
                else:
                    mm_tail['minimum_should_match'] = '75%'
                must_clauses.append({'multi_match': mm_tail})
            return {'bool': {'must': must_clauses, 'boost': boost}}

        def _branch_recall_clauses(
            comp: str,
            exp_comp: str,
            qi_d: dict[str, str],
            *,
            use_grams: bool,
            include_gram_bm25: bool,
        ) -> list[dict]:
            """分支机构召回加权：精准省/市分行短后缀高权重 + 下级支行相对降权 + name.gram BM25 长度归一化。"""
            br_core = qi_d.get('branch_core') or ''
            st_stem = qi_d.get('stem') or ''
            if not br_core or not st_stem:
                return []
            br_raw = qi_d.get('branch') or br_core
            lic = qi_d.get('license') or ''
            has_sub_unit = bool(re.search(r'(?:支行|分理处|储蓄所|营业部|分部)', br_raw))
            clauses: list[dict] = []
            st_lit = _wildcard_lit(st_stem)
            br_lit = _wildcard_lit(br_core)
            branch_pfxs = list(dict.fromkeys(
                p for p in (st_lit, _wildcard_lit(exp_comp[:4]) if len(exp_comp) >= 4 else '') if p
            ))
            if not has_sub_unit:
                if not br_raw.endswith(('分行', '分公司')):
                    suffixes = ('分公司', '分行', '省分行', '市分行') if lic == '证券' else ('分行', '省分行', '市分行', '分公司')
                    bases = list(dict.fromkeys(
                        b for b in (
                            exp_comp,
                            _INST_LEGAL_SUFFIX_RE.sub('', exp_comp) if exp_comp else '',
                            comp,
                            _INST_LEGAL_SUFFIX_RE.sub('', comp),
                        )
                        if len(b) >= 4
                    ))
                    for base in bases:
                        for suf in suffixes:
                            cand = base + suf
                            for field in name_fields:
                                clauses.append({'term': {field: {'value': cand, 'boost': 10.0}}})
                    for pfx in branch_pfxs:
                        for suf in suffixes:
                            pat = f'{pfx}*{br_lit}{suf}'
                            for field in name_fields:
                                clauses.append({'wildcard': {field: {'value': pat, 'case_insensitive': True, 'boost': 6.0}}})
                must_wc = [
                    {'wildcard': {'name.keyword': {'value': f'{pfx}*{br_lit}*', 'case_insensitive': True}}}
                    for pfx in branch_pfxs
                ]
                if use_grams:
                    sub_must_not = [{'match_phrase': {'name.gram': w}} for w in ('支行', '分理处', '储蓄所')]
                else:
                    sub_must_not = [
                        {'wildcard': {'name.keyword': {'value': f'{pfx}*{br_lit}*{w}*', 'case_insensitive': True}}}
                        for pfx in branch_pfxs
                        for w in ('支行', '分理处', '储蓄所')
                    ]
                clauses.append({
                    'bool': {
                        'must': [{'bool': {'should': must_wc, 'minimum_should_match': 1}}],
                        'must_not': sub_must_not,
                        'boost': 4.0,
                    }
                })
            if include_gram_bm25:
                gram_q = exp_comp or comp
                if gram_q:
                    must_tails = list(dict.fromkeys([br_core[:2], br_core[-2:]])) if len(br_core) >= 4 else [br_core]
                    clauses.append(_inst_gram_must_clause(gram_q, must_tails, boost=3.0))
            return clauses

        def _expanded(sp: dict, et: str, *, inner: list[dict] | None = None, use_grams: bool = False) -> dict:
            fallback = inner is not None
            st = sp['text']
            comp = re.sub(r'\s+', '', unicodedata.normalize('NFKC', st)) or st
            should: list[dict] = []
            exp_s = ''
            exp_comp = ''
            qi_inst: dict[str, str] = {}
            is_inst_branch = False
            if sp.get('code_token'):
                pat = {'value': '*' + _wildcard_lit(normalize_entity_code(st)) + '*', 'case_insensitive': True}
                for field in ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}'):
                    should.append({'wildcard': {field: pat}})
            else:
                if et == 'institution':
                    exp_s = expand_institution_query_text(st)
                    ec = re.sub(r'\s+', '', exp_s)
                    if ec and ec != comp:
                        exp_comp = ec
                    qi_inst = decompose_institution_name(exp_s or st)
                    is_inst_branch = bool(qi_inst.get('branch_core'))
                # 分词索引可用时，长名称的容错走倒排检索。短词保留一字误写的召回，
                # 旧索引则保留原有的编辑距离通路。
                if not use_grams or len(comp) <= 4:
                    should.append({'multi_match': {
                        'query': comp,
                        'fields': ['name^3', 'aliases^2'],
                        'type': 'best_fields',
                        'fuzziness': 1 if len(comp) <= 5 else 2,
                        'prefix_length': 0 if fallback else 1,
                        'max_expansions': 12,
                        'lenient': True,
                        'fuzzy_transpositions': True,
                    }})
                    if exp_comp and not use_grams:
                        should.append({'multi_match': {
                            'query': exp_comp,
                            'fields': ['name^3', 'aliases^2'],
                            'type': 'best_fields',
                            'fuzziness': 1 if len(exp_comp) <= 5 else 2,
                            'prefix_length': 1,
                            'max_expansions': 12,
                            'lenient': True,
                            'fuzzy_transpositions': True,
                        }})
                if inner is not None:
                    # 只对原词片做容错。内部词片用廉价的精确条件一起取候选，
                    # 用原有评分器在本地复核每个词片和原文位置。
                    # 高频类型词会让大量无关计划达到分词门槛。只精简召回词，
                    # 期号和份额仍参与召回，匹配评分和原文定位始终使用原词片。
                    core = PLAN_GENERIC_TYPE_SUFFIX_RE.sub('', comp)
                    compact = core != comp and len(core) >= 4
                    min_match = '67%' if compact and len(core) >= 6 else '60%'
                    # 全文自动扫描的无类型片段可能只是普通用语，须有更多字词重合。
                    if len(requested_types) == len(ENABLED_ENTITY_TYPES) and intents[st] == 'ambiguous' and st != full_text.strip():
                        min_match = '80%'
                    should.append({'multi_match': {
                        'query': core if compact else comp,
                        'fields': ['name.gram', 'aliases.gram'],
                        'minimum_should_match': min_match,
                    }})
                    if exp_comp:
                        must_tails = _extract_inst_discriminative_tails(st, exp_s, qi_inst)
                        should.append(_inst_gram_must_clause(exp_comp, must_tails, boost=3.0))
                    if is_inst_branch:
                        should.extend(_branch_recall_clauses(
                            comp,
                            exp_comp,
                            qi_inst,
                            use_grams=use_grams,
                            include_gram_bm25=not bool(exp_comp),
                        ))
                    patterns = _fallback_patterns(st, et, sp.get('gov_inst_prefixes', ()), use_grams)
                    if exp_comp:
                        extra_exp_pats = _prefix_skeleton_patterns(st, et)
                        if not use_grams and len(exp_comp) <= 32:
                            extra_exp_pats = [*extra_exp_pats, '*' + _wildcard_lit(exp_comp) + '*']
                        patterns = list(dict.fromkeys([*patterns, *extra_exp_pats]))[:18]
                    for part in dict.fromkeys(ng['text'] for ng in inner):
                        should.extend({'term': {field: part}} for field in name_fields)
                else:
                    if is_inst_branch:
                        should.extend(_branch_recall_clauses(
                            comp,
                            exp_comp,
                            qi_inst,
                            use_grams=use_grams,
                            include_gram_bm25=True,
                        ))
                    patterns = [] if _structured(sp, et) else _prefix_skeleton_patterns(st, et)
                should.extend(_patterns(patterns))
            if sp.get('code_token'):
                limit = min(max(size * 3, 25), 150)
            elif et == 'institution' and (is_inst_branch or bool(exp_comp)):
                limit = min(max(size * 4, 80), 200)
            else:
                limit = min(max(size * 2, 12), 100)
            return _body(et, should, limit)

        def _primary_rows(keys: list[tuple[dict, str]]) -> list[dict]:
            bodies = [_primary(sp, et) for sp, et in keys]
            if len(keys) <= batch_size:
                return _msearch(bodies)

            # 多券只合并同类型的纯等值条件。保留词片位置，结构化通配独立排序。
            simple = defaultdict(list)
            groups = []
            for i, (sp, et) in enumerate(keys):
                if _structured(sp, et):
                    groups.append(([i], bodies[i]))
                else:
                    simple[et].append(i)
            for et, indices in simple.items():
                for i in range(0, len(indices), batch_size):
                    members = indices[i:i + batch_size]
                    terms = [c for j in members for c in bodies[j]['query']['bool']['should']]
                    groups.append((members, _body(et, terms, bodies[members[0]]['size'])))

            # 组内候选占满窗口时逐词复查，不能让同名项淹没其他词片或制造唯一命中。
            rows = {}
            retry = []
            for (members, body), row in zip(groups, _msearch([b for _, b in groups])):
                if len(members) > 1 and len(row['hits']['hits']) >= body['size']:
                    retry.extend(members)
                else:
                    rows.update(dict.fromkeys(members, row))
            rows.update(zip(retry, _msearch([bodies[i] for i in retry])))
            return [rows[i] for i in range(len(keys))]

        def _prune_empty_code_groups(keys: list[tuple[dict, str]]) -> list[tuple[dict, str]]:
            # 数字代码跨类别检索时，按 (entity_type, 6位/长码) 分桶检查是否存在任何包含匹配。
            # 仅排除整组无候选的键；6位短码与长码分桶隔离，避免单个短码牵连长码回查。
            groups = defaultdict(dict)
            for i, (sp, et) in enumerate(keys):
                if sp.get('code_token'):
                    code = normalize_entity_code(sp['text'])
                    if re.fullmatch(r'[0-9]{6,18}', code):
                        bucket = (et, 'len6' if len(code) == 6 else 'long')
                        groups[bucket].setdefault(code, []).append(i)
            if sum(map(len, groups.values())) <= batch_size or not _same_index():
                return keys

            probes = []
            members = []
            for (et, _bucket_tag), by_code in groups.items():
                codes = list(by_code)
                for i in range(0, len(codes), batch_size):
                    chunk = codes[i:i + batch_size]
                    if len(chunk) < 3:
                        continue
                    # 严格限制为纯数字，每组至多 8 项，不把原文当作正则表达式。
                    pattern = '.*(' + '|'.join(chunk) + ').*'
                    fields = ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')
                    probe = _body(et, [{'regexp': {field: pattern}} for field in fields], 1)
                    probe.update({'_source': False, 'terminate_after': 1})
                    probes.append(probe)
                    members.append([j for code in chunk for j in by_code[code]])
            if not probes:
                return keys
            empty = set()
            for indices, row in zip(members, _msearch(probes)):
                if not row['hits']['hits'] and not row.get('terminated_early'):
                    empty.update(indices)
            return [key for i, key in enumerate(keys) if i not in empty] if _same_index() else keys

        name_window = 128

        def _legacy_name_probe(bodies: list[dict]) -> dict | None:
            # 旧索引没有 name.gram。把同一简称的前置通配合成每字段一次的等价并集，
            # 仅限定为实际需要检索的实体类型（例如带编号资管产品仅查 plan/product，跳过百万级 bond）。
            patterns = dict.fromkeys(
                spec['value'] for body in bodies for clause in body['query']['bool']['should']
                for spec in clause.get('wildcard', {}).values()
            )
            if not patterns or not all(re.fullmatch(r'\*[\u3400-\u9fffA-Za-z0-9*?]{2,32}\*', p) for p in patterns):
                return None
            alternatives = [p[1:-1].replace('*', '.*').replace('?', '.') for p in patterns]
            expression = '.*(' + '|'.join(alternatives) + ').*'
            if len(expression) > 256:
                return None
            probe_types = list(dict.fromkeys(
                f['term']['entity_type']
                for body in bodies
                for f in (body.get('query', {}).get('bool', {}).get('filter') or [])
                if isinstance(f, dict) and isinstance(f.get('term'), dict) and f['term'].get('entity_type')
            )) or list(requested_types)
            probe = _body('', [{'regexp': {field: {'value': expression, 'case_insensitive': True}}} for field in name_fields], name_window)
            probe['query']['bool']['filter'] = [{'terms': {'entity_type': probe_types}}]
            probe['track_total_hits'] = name_window
            probe['_source'] = ['name', 'short_name', 'aliases']
            probe['fields'] = list(name_fields)
            return probe

        def _narrow_name_queries(bodies: list[dict], row: dict) -> list[dict]:
            _check_row(row)
            hits = row['hits']['hits']
            if len(hits) >= name_window or row.get('terminated_early') or not _same_index():
                return bodies
            # 部分兼容接口不执行 regexp，却会返回没有精确总数的空行。
            # 空结果须明确为零；计数缺口或只有下界时不能排除任何名称。
            total = row['hits'].get('total')
            if (not hits or total is not None) and total != {'relation': 'eq', 'value': len(hits)}:
                return bodies
            # 只有能核对字段完整性才缩小查询。自定义映射、候选截断等情况仍查原式。
            values = {field: set() for field in name_fields}
            for hit in hits:
                source, fields = hit.get('_source'), hit.get('fields')
                if not isinstance(source, dict) or not isinstance(fields, dict) or not fields:
                    return bodies
                for field in name_fields:
                    original = source.get(field.split('.')[0])
                    expected = original if isinstance(original, list) else [original] if original is not None else []
                    actual = fields.get(field, [])
                    if (not isinstance(actual, list) or not all(isinstance(v, str) for v in expected + actual)
                            or set(expected) != set(actual)):
                        return bodies
                    values[field].update(actual)
                    if len(values[field]) > 512:
                        return bodies

            # 各类别独立排序。每一个原通配条件仍独立贡献一份恒定分值；
            # 名称容错、内部词片、类型过滤和最终的本地评分都保持不变。
            budget.narrowed = True
            for body in bodies:
                clauses = []
                for clause in body['query']['bool']['should']:
                    if 'wildcard' not in clause:
                        clauses.append(clause)
                        continue
                    field, spec = next(iter(clause['wildcard'].items()))
                    terms = sorted(v for v in values[field] if fnmatchcase(v.casefold(), spec['value'].casefold()))
                    if terms:
                        clauses.append({'constant_score': {'filter': {'terms': {field: terms}}}})
                body['query']['bool']['should'] = clauses
            return bodies

        def _with_gram_check(bodies: list[dict]) -> tuple[list[dict], dict]:
            # 复用同一个 _msearch，在调用方指定的类型中检查已索引词项，不读 mapping 或文档原文。
            if len(requested_types) == 1:
                scope: dict = {'term': {'entity_type': requested_types[0]}}
            else:
                scope = {'terms': {'entity_type': requested_types}}
            exists = {'exists': {'field': 'name.gram', '_name': 'hx_gram'}}
            constraints = {'filter': [scope, exists]}
            if len(requested_types) == len(ENABLED_ENTITY_TYPES):
                constraints = {'filter': [exists], 'should': [scope], 'minimum_should_match': 1}
            probe = {
                'size': 1, '_source': False, 'track_total_hits': False, 'terminate_after': 1,
                'query': {'bool': constraints},
            }
            rows = _msearch([*bodies, probe], deferred=1)
            return rows[:-1], rows[-1]

        def _numbered_primary(keys: list[tuple[dict, str]]) -> tuple[list[dict], dict]:
            # 计划和产品仍各自查结构化名称。若另两类已被强类型裁剪掉则直接并查分词字段。
            bodies = [_primary(sp, et) for sp, et in keys]
            exact = [i for i, (sp, et) in enumerate(keys) if not _structured(sp, et)]
            structured = [i for i in range(len(keys)) if i not in exact]
            if not exact:
                return _with_gram_check(bodies)
            combined = {
                'size': sum(bodies[i]['size'] for i in exact),
                'track_total_hits': False,
                'query': {'bool': {
                    'filter': [{'terms': {'entity_type': [keys[i][1] for i in exact]}}],
                    'should': [bodies[i]['query'] for i in exact],
                    'minimum_should_match': 1,
                }},
            }
            rows, probe = _with_gram_check([combined, *(bodies[i] for i in structured)])
            result = dict(zip(structured, rows[1:]))
            hits = rows[0]['hits']['hits']
            if len(hits) >= combined['size']:
                result.update(zip(exact, _msearch([bodies[i] for i in exact])))
            else:
                by_type = defaultdict(list)
                for hit in hits:
                    doc = hit.get('_source')
                    if not isinstance(doc, dict) or not isinstance(doc.get('entity_type'), str):
                        raise EsResponseError('ES_INVALID_RESPONSE')
                    by_type[doc['entity_type']].append(hit)
                for i in exact:
                    result[i] = {'hits': {'hits': by_type[keys[i][1]][:bodies[i]['size']]}}
            return [result[i] for i in range(len(keys))], probe

        def _has_grams(probe: dict) -> bool:
            _check_row(probe)
            available = any('hx_gram' in (h.get('matched_queries') or ()) for h in probe['hits']['hits'])
            budget.grams = 'yes' if available else 'no'
            return available

        def _fallback_keys(
            unresolved: list[dict],
            *,
            preferred_only: bool = False,
            exclude: set[tuple[int, int, str]] | None = None,
            inst_only_spans: list[dict] | None = None,
        ) -> list[tuple[dict, str, list[dict]]]:
            # 机构 + 产品简称：沿用已确认的机构锚点，按原文位置关联。
            inst_hits = sorted(
                (h for h in found if h['entity_type'] == 'institution' and h['matched_on'] != 'code' and h['score'] >= 0.88),
                key=lambda h: -h['score'],
            )
            covered_ranges = [(h['start'], h['end']) for h in found if h['score'] >= 0.80]
            excl = exclude or set()
            seen_keys: set[tuple[int, int, str]] = set()
            keys = []
            for sp in unresolved[:20]:
                start, end = sp['start'], sp['end']
                for ih in inst_hits:
                    if full_text and 0 <= start - ih['end'] <= 6 and DIRECT_AFFILIATION_BRIDGE_RE.match(full_text[ih['end']:start]):
                        sp = {**sp, 'gov_inst_prefixes': derive_institution_affiliation_prefixes(ih)}
                        break
                inner = []
                if not any(a < end and start < b for a, b in covered_ranges):
                    min_length = 2 if end - start <= 14 else 4
                    inner = [
                        ng for ng in spans if ng.get('source') == 'ngram'
                        and start <= ng['start'] and ng['end'] <= end
                        and ng['end'] - ng['start'] >= min_length and not is_generic_boilerplate_span(ng['text'])
                    ]
                    inner = sorted(inner, key=lambda ng: (ng['start'] - ng['end'], ng['start']))[:18]
                # 模糊回退优先按首选类型检索；未限定 preferred_only 时按调用方 requested_types 顺序补齐剩余类型。
                pref = _target_types(sp)
                if preferred_only:
                    cand_types = pref
                else:
                    pref_set = set(pref)
                    cand_types = [*pref, *(t for t in requested_types if t not in pref_set)]
                for et in cand_types:
                    k_t = (start, end, et)
                    if k_t not in excl and k_t not in seen_keys:
                        seen_keys.add(k_t)
                        keys.append((sp, et, inner))
            # P0-C1：允许 institution 且存在机构展开串时，即使 span 已被 bond/plan/product 覆盖，仍须为 institution 独立完成模糊召回
            if inst_only_spans:
                for sp in inst_only_spans[:20]:
                    k_inst = (sp['start'], sp['end'], 'institution')
                    if k_inst not in excl and k_inst not in seen_keys:
                        seen_keys.add(k_inst)
                        keys.append((sp, 'institution', []))
            return keys

        primary_sources = {'composite_code', 'code_token', 'space_phrase', 'segment', 'clause'}
        raw_primary = [sp for sp in spans if sp.get('source') in primary_sources] or spans[:16]
        primary_spans = [
            sp for sp in raw_primary
            if not _is_non_entity_noise_span(sp['text'])
        ]
        if not primary_spans:
            return []
        routing = {s: classify_span_entity_routing(s) for s in dict.fromkeys(sp['text'] for sp in primary_spans)}
        intents = {s: r[0] for s, r in routing.items()}
        # Pass 1 精确匹配必须覆盖调用方允许的全部 requested_types，禁止按启发式硬裁剪漏掉跨类精确主数据。
        primary_keys = [(sp, et) for sp in primary_spans for et in requested_types]
        found: list[dict] = []

        # 单个带编号的计划、产品简称没有跨词片依赖。首轮并查分词字段，
        # 第二轮只在前一阶段未覆盖时才使用预取行。
        numbered_name = (
            len(primary_spans) == 1 and not primary_spans[0].get('code_token')
            and intents[primary_spans[0]['text']] == 'product_or_plan'
            and bool(re.search(r'[0-9一二三四五六七八九十百千万]', primary_spans[0]['text']))
        )
        single_name = (
            len(primary_spans) == 1 and not primary_spans[0].get('code_token')
            and (numbered_name or len(requested_types) < len(ENABLED_ENTITY_TYPES))
        )
        if numbered_name and len(requested_types) == len(ENABLED_ENTITY_TYPES):
            primary_rows, probe_row = _numbered_primary(primary_keys)
        elif single_name:
            primary_rows, probe_row = _with_gram_check([_primary(sp, et) for sp, et in primary_keys])
        else:
            primary_rows = _primary_rows(primary_keys)
        for (sp, et), row in zip(primary_keys, primary_rows):
            found.extend(self._parse_es_row_hits(sp, et, row, 'auto' if _structured(sp, et) else 'exact'))

        def _has_inst_expansion(text_s: str) -> bool:
            exp_s = expand_institution_query_text(text_s)
            return bool(exp_s and exp_s != text_s.strip())

        def _uncovered_names() -> list[dict]:
            allow_inst = 'institution' in requested_types
            covered_all: list[tuple[int, int]] = []
            exact_raw_full: set[tuple[int, int]] = set()
            covered_by_type: dict[str, list[tuple[int, int]]] = defaultdict(list)
            for h in found:
                if h['score'] >= 0.80:
                    rng = (h['start'], h['end'])
                    covered_all.append(rng)
                    covered_by_type[h['entity_type']].append(rng)
                    if h.get('match_stage') == 'exact':
                        raw_norm = re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(h.get('text') or ''))).lower()
                        val_norm = re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(h.get('matched_value') or ''))).lower()
                        if raw_norm and raw_norm == val_norm:
                            exact_raw_full.add(rng)
            out_names: list[dict] = []
            for sp in primary_spans:
                if sp.get('code_token'):
                    continue
                if (
                    _is_boilerplate_for_entity_type(sp['text'], 'institution')
                    if allow_inst
                    else is_generic_boilerplate_span(sp['text'])
                ):
                    continue
                if not any(a <= sp['start'] and sp['end'] <= b for a, b in covered_all):
                    out_names.append(sp)
                    continue
                # 若整段 span 已按原文精确全等命中（未依赖机构简称展开），遵循 F09 单轮返回，不再额外发起跨类型模糊检索；
                # 若仅经机构简称展开才命中 institution（如 "20工行永续01BC" -> "20中国工商银行股份有限公司永续01BC"），
                # 仍须放行原词在其首选非机构类型（如 bond）的模糊召回。
                if (sp['start'], sp['end']) in exact_raw_full:
                    continue
                if allow_inst and _has_inst_expansion(sp['text']):
                    pref_non_inst = [t for t in _target_types(sp) if t != 'institution']
                    if pref_non_inst and not any(
                        a <= sp['start'] and sp['end'] <= b
                        for t in pref_non_inst
                        for a, b in covered_by_type.get(t, ())
                    ):
                        out_names.append(sp)
            return out_names

        def _uncovered_inst_expanded(exclude: set[tuple[int, int, str]] | None = None) -> list[dict]:
            if 'institution' not in requested_types:
                return []
            all_covered = [
                (h['start'], h['end'])
                for h in found
                if h['score'] >= 0.80
            ]
            inst_covered = [
                (h['start'], h['end'])
                for h in found
                if h['entity_type'] == 'institution' and h['score'] >= 0.80
            ]
            excl = exclude or set()
            return [
                sp for sp in primary_spans
                if not sp.get('code_token')
                and _has_inst_expansion(sp['text'])
                and not _is_boilerplate_for_entity_type(sp['text'], 'institution')
                and (sp['start'], sp['end'], 'institution') not in excl
                and not any(a <= sp['start'] and sp['end'] <= b for a, b in inst_covered)
                and not any(
                    a <= sp['start'] and sp['end'] <= b and (b - a) > (sp['end'] - sp['start'])
                    for a, b in all_covered
                )
            ]

        budget.phase = 'prefix'
        missing_names = _uncovered_names()
        missing_name_spans = {(sp['start'], sp['end']) for sp in missing_names}
        # 若 span 已在 missing_names 中，Pass 2 遵循路由优先（先查首选类型如 bond），未覆盖的 institution 交由 Pass 3 独立补查；
        # 若 span 在 Pass 1 已被非机构类型（如 bond/plan/product）覆盖而不在 missing_names 中，则 Pass 2 立即为 institution 独立展开召回。
        inst_missing_p2 = [
            sp for sp in _uncovered_inst_expanded()
            if (sp['start'], sp['end']) not in missing_name_spans
        ]
        prefix_keys = [(sp, et) for sp in missing_names for et in _target_types(sp)]
        prefix_seen = {(sp['start'], sp['end'], et) for sp, et in prefix_keys}
        for sp in inst_missing_p2:
            if (sp['start'], sp['end'], 'institution') not in prefix_seen:
                prefix_keys.append((sp, 'institution'))
                prefix_seen.add((sp['start'], sp['end'], 'institution'))
        # 不带市场后缀的代码可跨类型重叠，某一类精确命中不能阻止其余类别的包含匹配；.IB 复合码优先查债券，零命中再兜底其余允许类型。
        exact_codes = {(h['start'], h['end'], h['entity_type']) for h in found if h['matched_on'] == 'code'}
        for sp in primary_spans:
            if not sp.get('code_token') or len(normalize_entity_code(sp['text'])) < 4:
                continue
            code_types = _target_types(sp)
            missing = [et for et in code_types if (sp['start'], sp['end'], et) not in exact_codes]
            if sp.get('source') != 'composite_code' or len(missing) == len(code_types):
                prefix_keys.extend((sp, et) for et in missing)
        prefix_keys = _prune_empty_code_groups(prefix_keys)
        prefix_bodies = [_expanded(sp, et) for sp, et in prefix_keys]
        fallback_keys = []
        legacy_bodies = []
        has_name_work = bool(missing_names or inst_missing_p2)
        if single_name and has_name_work:
            try:
                grams = _has_grams(probe_row)
            except EsResponseError:
                # 探测为预取项。定向查询若能覆盖就不依赖它，否则在真正扩查时抛原错误。
                grams = None
            if grams:
                fallback_keys = _fallback_keys(missing_names, preferred_only=True, inst_only_spans=inst_missing_p2)
                prefix_bodies.extend(_expanded(sp, et, inner=parts, use_grams=True) for sp, et, parts in fallback_keys)
            elif grams is False and numbered_name and _same_index():
                keys = _fallback_keys(missing_names, preferred_only=True, inst_only_spans=inst_missing_p2)
                bodies = [_expanded(sp, et, inner=parts) for sp, et, parts in keys]
                probe = _legacy_name_probe(bodies)
                if probe:
                    fallback_keys, legacy_bodies = keys, bodies
                    prefix_bodies.append(probe)
        if has_name_work and not single_name:
            prefix_rows, probe_row = _with_gram_check(prefix_bodies)
        else:
            prefix_rows = _msearch(prefix_bodies, deferred=1 if legacy_bodies else len(fallback_keys),
                                   cache_probe=prefix_bodies[-1] if legacy_bodies else None)
        for (sp, et), row in zip(prefix_keys, prefix_rows):
            found.extend(self._parse_es_row_hits(sp, et, row, 'auto'))

        # 若代码类词片在优先类型（如 .IB -> bond）零命中，补查调用方允许的剩余类型。
        hit_code_spans = {(h['start'], h['end']) for h in found if h['matched_on'] == 'code'}
        code_fallback_keys = []
        for sp in primary_spans:
            if not sp.get('code_token') or len(normalize_entity_code(sp['text'])) < 4:
                continue
            if (sp['start'], sp['end']) in hit_code_spans:
                continue
            tried_code_types = set(_target_types(sp))
            rem_code_types = [et for et in requested_types if et not in tried_code_types]
            if rem_code_types:
                code_fallback_keys.extend((sp, et) for et in rem_code_types)
        if code_fallback_keys:
            code_fallback_keys = _prune_empty_code_groups(code_fallback_keys)
            if code_fallback_keys:
                cf_rows = _msearch([_expanded(sp, et) for sp, et in code_fallback_keys])
                for (sp, et), row in zip(code_fallback_keys, cf_rows):
                    found.extend(self._parse_es_row_hits(sp, et, row, 'auto'))

        _remaining()
        unresolved = _uncovered_names()
        inst_unresolved = _uncovered_inst_expanded()
        if not unresolved and not inst_unresolved:
            return found
        budget.phase = 'fallback'
        tried_fallback: set[tuple[int, int, str]] = set()
        use_grams_eff = False
        if legacy_bodies:
            fallback_rows = _msearch(_narrow_name_queries(legacy_bodies, prefix_rows[-1]))
        elif fallback_keys:
            use_grams_eff = True
            fallback_rows = prefix_rows[len(prefix_keys):]
            for row in fallback_rows:
                _check_row(row)
        else:
            # 多词片先等机构与覆盖关系确定。空索引或旧索引保留有上限的容错查询；
            # 优先类型排前、剩余调用方允许类型排后（按调用方 requested_types 顺序）。
            use_grams_eff = _has_grams(probe_row)
            fallback_keys = _fallback_keys(unresolved, preferred_only=False, inst_only_spans=inst_unresolved)
            fallback_rows = _msearch([
                _expanded(sp, et, inner=parts, use_grams=use_grams_eff) for sp, et, parts in fallback_keys
            ])
        for (sp, et, inner), row in zip(fallback_keys, fallback_rows):
            tried_fallback.add((sp['start'], sp['end'], et))
            full_hits = self._parse_es_row_hits(sp, et, row, 'auto')
            found.extend(full_hits)
            # 完整名称已被覆盖时，内部片段只保留精确证据。避免同一文档的通用
            # 后缀以更高的模糊分替换完整命中，继而被其他同后缀的候选挤掉。
            stage = 'exact' if any(h['score'] >= 0.80 for h in full_hits) else 'auto'
            for ng in inner:
                found.extend(self._parse_es_row_hits(ng, et, row, stage))
            _remaining()

        # 优先类型在 Pass 2/3 模糊查询均零命中时，按调用方 requested_types 优先顺序补查剩余允许类型。
        still_unresolved = _uncovered_names()
        still_inst_unresolved = _uncovered_inst_expanded(exclude=tried_fallback)
        if still_unresolved or still_inst_unresolved:
            rem_fallback_keys = _fallback_keys(
                still_unresolved,
                preferred_only=False,
                exclude=tried_fallback,
                inst_only_spans=still_inst_unresolved,
            )
            if rem_fallback_keys:
                rem_rows = _msearch([
                    _expanded(sp, et, inner=parts, use_grams=use_grams_eff) for sp, et, parts in rem_fallback_keys
                ])
                for (sp, et, inner), row in zip(rem_fallback_keys, rem_rows):
                    full_hits = self._parse_es_row_hits(sp, et, row, 'auto')
                    found.extend(full_hits)
                    stage = 'exact' if any(h['score'] >= 0.80 for h in full_hits) else 'auto'
                    for ng in inner:
                        found.extend(self._parse_es_row_hits(ng, et, row, stage))
                    _remaining()
        return found

    def _parse_es_row_hits(self, span: dict, entity_type: str, row: dict, stage: str) -> list[dict]:
        hits_arr = ((row or {}).get('hits') or {}).get('hits') or []
        is_code_tok = bool(span.get('code_token'))
        if entity_type in ('plan', 'product') and span.get('trailing_prod_mod') and not is_code_tok:
            qf_sp = extract_financial_features(span['text'], entity_type)
            if not qf_sp['serials'] and not qf_sp['tenors']:
                return []
        exact_out: list[dict] = []
        non_exact_out: list[dict] = []

        for h in hits_arr:
            src = h.get('_source')
            if (not isinstance(src, dict) or not isinstance(src.get('entity_id'), str) or not src['entity_id'].strip()
                    or not isinstance(src.get('entity_type'), str)
                    or any(not isinstance(src.get(k), list) or not all(isinstance(v, str) for v in src[k])
                           for k in ('aliases', 'codes') if src.get(k) is not None)
                    or (src.get('metadata') is not None and not isinstance(src['metadata'], dict))):
                raise EsResponseError('ES_INVALID_RESPONSE')
            if src.get('entity_type') != entity_type:
                continue
            if (not self._include_inactive_docs() and src.get('active', True) is False) or src.get('reviewed', True) is False:
                continue
            _, _, code = extract_entity_triplet(src, entity_type)
            candidates: list[tuple[str, str]] = []
            if stage != 'contains':
                candidates.extend(self._iter_doc_name_alias_pairs(src, entity_type))
            if stage != 'fuzzy' and code:
                candidates.append(('code', code))

            best = None
            for kind, val in candidates:
                sc = align_span_to_field(span['text'], val, kind, entity_type)
                if sc is None:
                    continue
                if stage == 'exact' and sc < 1.0:
                    continue
                # 与本地索引 3 阶段契约严格对齐：代码 Token 非精确命中时仅允许代码连续子串 (contains)，不走名称模糊
                if stage == 'auto' and is_code_tok and sc < 1.0 and kind != 'code':
                    continue
                if stage == 'auto' and not is_code_tok and sc < 1.0 and kind == 'code':
                    continue
                if best is None or sc > best[0]:
                    best = (sc, kind, val)

            if best is not None:
                if best[0] >= 1.0:
                    eff_stage = 'exact'
                elif best[1] == 'code':
                    eff_stage = 'contains'
                else:
                    eff_stage = 'fuzzy' if stage == 'auto' else stage
                es_sc = h.get('_score')
                item = self._build_hit_item(
                    span,
                    entity_type,
                    src,
                    best[1],
                    best[2],
                    eff_stage,
                    best[0],
                    es_sc if isinstance(es_sc, (int, float)) else None,
                )
                if eff_stage == 'exact':
                    exact_out.append(item)
                else:
                    non_exact_out.append(item)

        # 若当前 (span, entity_type) 已存在 1.0 精确命中，则与 3 阶段模型一致直接返回精确命中，抑制同词片低分噪声
        return exact_out if exact_out else non_exact_out
