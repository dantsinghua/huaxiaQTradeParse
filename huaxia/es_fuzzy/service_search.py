"""EsFuzzyService 模糊匹配校验、缓存路由、本地倒排检索与最优实体查找 Mixin。"""
from __future__ import annotations

from collections import Counter
import threading
import time

from huaxia.bond_identity import _name_matches as bond_name_matches
from huaxia.entity_resolution import normalize_entity_code, normalize_entity_name
from huaxia.es_sync_fuzzy import DASH_CONNECTOR_RE
from huaxia.fuzzy_errors import EsResponseError, MasterRefreshError, MatchDeadline, MatchInputError
from .constants import (
    ENABLED_ENTITY_TYPES,
    ENTITY_TYPE_ALIASES,
    ENTITY_TYPE_LABELS,
    MATCHED_FIELD_LABELS,
    MATCH_STAGE_LABELS,
    MAX_QUERY_TEXT_LEN,
    _LOCAL_FULL_SCAN_LIMIT,
)
from .features import (
    _contract_org_prefixes,
    _is_ordered_subsequence,
    _phonetic_brand_key,
    classify_span_entity_routing,
    expand_institution_query_text,
    extract_financial_features,
    normalize_cn_serials_in_text,
    normalize_tenors_in_core_text,
)
from .scoring import (
    _dedup_paired_bond_hits,
    _hit_missing_chars,
    _local_name_chars,
    align_span_to_field,
    apply_contextual_nlp_disambiguation,
    collapse_fuzzy_hits,
    normalize_requested_types,
    significant_cjk,
)
from .tokenizer import (
    _is_boilerplate_for_entity_type,
    _is_non_entity_noise_span,
    extract_entity_triplet,
    segment_query_spans,
)
from .transport import (
    _MATCH_CONTROL_CHAR_RE,
    _MATCH_SIZE_INT_RE,
    _drop_issuer_prefix_of_numbered_mention,
)


class EsFuzzySearchMixin:
    """模糊匹配入口、查询缓存、本地倒排检索与单实体最优匹配 Mixin。"""

    @staticmethod
    def _validate_match_payload(payload: dict) -> tuple[str, list[str], int]:
        """统一校验模糊匹配请求体，避免 fuzzy_match_cached 未命中时在 fuzzy_match 重复校验。"""
        if not isinstance(payload, dict):
            raise MatchInputError('MATCH_BODY_INVALID')
        text = payload.get('text')
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_QUERY_TEXT_LEN:
            raise MatchInputError('MATCH_TEXT_INVALID')
        if _MATCH_CONTROL_CHAR_RE.search(text):
            raise MatchInputError('MATCH_TEXT_CONTROL_CHARS_INVALID')
        requested_types = normalize_requested_types(payload.get('entity_types'), ENABLED_ENTITY_TYPES)
        raw_size = payload.get('size')
        if raw_size is None:
            top_k = 50
        elif isinstance(raw_size, bool):
            raise MatchInputError('MATCH_SIZE_INVALID')
        elif isinstance(raw_size, int):
            if raw_size <= 0:
                raise MatchInputError('MATCH_SIZE_INVALID')
            top_k = max(1, min(raw_size, 100))
        elif isinstance(raw_size, str):
            stripped_size = raw_size.strip()
            if not _MATCH_SIZE_INT_RE.fullmatch(stripped_size):
                raise MatchInputError('MATCH_SIZE_INVALID')
            try:
                parsed_size = int(stripped_size)
            except ValueError as exc:
                raise MatchInputError('MATCH_SIZE_INVALID') from exc
            if parsed_size <= 0:
                raise MatchInputError('MATCH_SIZE_INVALID')
            top_k = max(1, min(parsed_size, 100))
        else:
            raise MatchInputError('MATCH_SIZE_INVALID')
        return text, requested_types, top_k

    def _finalize_fuzzy_match_response(
        self,
        *,
        text: str,
        requested_types: list[str],
        top_k: int,
        spans: list[dict],
        truncated: bool,
        found: list[dict],
        driver_used: str,
        t0: float,
    ) -> dict:
        trimmed = _drop_issuer_prefix_of_numbered_mention(found, text)
        disambiguated = apply_contextual_nlp_disambiguation(text, trimmed, requested_types)
        collapsed = _dedup_paired_bond_hits(text, collapse_fuzzy_hits(disambiguated, requested_types))[:top_k]
        grouped = {
            t: {
                'entity_type': t,
                'entity_type_label': ENTITY_TYPE_LABELS[t],
                'count': 0,
                'items': [],
            }
            for t in ENABLED_ENTITY_TYPES
        }
        for hit in collapsed:
            et = hit['entity_type']
            if et in grouped:
                grouped[et]['items'].append(hit)
                grouped[et]['count'] += 1

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            'protocol': 'huaxia.entity-fuzzy.v1',
            'driver': driver_used,
            'source_mode': self.source_mode,
            'es_index': self.es_index,
            'enabled_types': list(ENABLED_ENTITY_TYPES),
            'enabled_type_labels': [ENTITY_TYPE_LABELS[t] for t in ENABLED_ENTITY_TYPES],
            'searched_types': requested_types,
            'searched_type_labels': [ENTITY_TYPE_LABELS[t] for t in requested_types],
            'tokens': [
                {'text': sp['text'], 'start': sp['start'], 'end': sp['end'], 'code_token': bool(sp.get('code_token')), 'source': sp.get('source', 'window')}
                for sp in spans
                if sp.get('source') in ('composite_code', 'code_token', 'space_phrase', 'segment', 'clause') or len(spans) <= 36
            ][:60],
            'candidate_span_count': len(spans),
            'matches': collapsed,
            'grouped_matches': grouped,
            'match_count': len(collapsed),
            'truncated': truncated,
            'elapsed_ms': elapsed_ms,
            'score_semantics': 'ranking_only_not_probability',
        }

    def _fuzzy_match_validated(
        self,
        text: str,
        requested_types: list[str],
        top_k: int,
        *,
        skip_db_refresh: bool = False,
    ) -> dict:
        t0 = time.perf_counter()
        spans, truncated = segment_query_spans(text)

        # 若配置为【数据库直查 db_direct】且业务库已就绪，按 TTL（TTL=0 时每次直查）刷新主数据与业务主键
        # （由 fuzzy_match_cached 在缓存前已刷新过时跳过，避免单次查询两次全库同步）
        if not skip_db_refresh:
            self._ensure_db_direct_fresh()

        es_url, es_idx, _, _ = self._snapshot_remote_config()
        bond_pairs: list[tuple[tuple[int, int], tuple[int, int]]] = []
        if requested_types == ['bond']:
            from huaxia.workflow_candidates import find_paired_bond_spans

            bond_pairs = find_paired_bond_spans(text)

        def _run_search(active_spans: list[dict]) -> list[dict]:
            if not active_spans:
                return []
            if es_url:
                return self._search_remote_es(active_spans, requested_types, size=min(max(top_k, 10), 100), full_text=text)
            return self._search_local_index(active_spans, requested_types)

        if bond_pairs:
            # 债券单类查询：同行配对 (代码, 简称) 优先只按代码查询（避免给相邻简称与 code+name 组合短语发冗余查询）；
            # 仅当某行代码零命中时，再回退查询该行的配对简称。
            primary_spans = [
                sp for sp in spans
                if not any(ns < sp['end'] and sp['start'] < ne for _, (ns, ne) in bond_pairs)
            ]
            existing_keys = {(sp['start'], sp['end']) for sp in primary_spans}
            for cs, ce in (p[0] for p in bond_pairs):
                if (cs, ce) not in existing_keys:
                    primary_spans.append({
                        'start': cs,
                        'end': ce,
                        'text': text[cs:ce],
                        'code_token': True,
                        'source': 'code_token',
                        'trailing_prod_mod': False,
                    })
                    existing_keys.add((cs, ce))
            found = _run_search(primary_spans)
            # 代码命中且与同行简称一致（正常配对）直接结束；代码未命中或码名冲突时回退补查简称，保留冲突检测
            missed_names: list[tuple[int, int]] = []
            for (cs, ce), (ns, ne) in bond_pairs:
                code_hits = [
                    h for h in found
                    if h.get('entity_type') == 'bond' and h['start'] < ce and cs < h['end']
                ]
                if not code_hits or not any(bond_name_matches(text[ns:ne], h) for h in code_hits):
                    missed_names.append((ns, ne))
            if missed_names:
                fb_spans = [
                    sp for sp in spans
                    if not sp.get('code_token') and any(ns <= sp['start'] and sp['end'] <= ne for ns, ne in missed_names)
                ]
                fb_keys = {(sp['start'], sp['end']) for sp in fb_spans}
                for ns, ne in missed_names:
                    if (ns, ne) not in fb_keys:
                        fb_spans.append({
                            'start': ns,
                            'end': ne,
                            'text': text[ns:ne],
                            'code_token': False,
                            'source': 'segment',
                            'trailing_prod_mod': False,
                        })
                        fb_keys.add((ns, ne))
                found.extend(_run_search(fb_spans))
        else:
            found = _run_search(spans)

        if es_url:
            driver_used = 'es-http'
        else:
            driver_used = (
                f'db-direct-{self.db_source.dialect}'
                if (self.source_mode == 'db_direct' and self.db_source.is_configured())
                else 'es-local-index'
            )

        return self._finalize_fuzzy_match_response(
            text=text,
            requested_types=requested_types,
            top_k=top_k,
            spans=spans,
            truncated=truncated,
            found=found,
            driver_used=driver_used,
            t0=t0,
        )

    def fuzzy_match_cached(self, payload: dict, *, respect_circuit_breaker: bool = True) -> dict:
        """带修订号/TTL LRU 缓存与熔断保护的模糊匹配入口（供语料联动、批量查询与生产链路复用）。"""
        text, requested_types, top_k = self._validate_match_payload(payload)

        is_db_direct = self.source_mode == 'db_direct'
        cache_allowed = not is_db_direct or self.db_source.cache_ttl_seconds > 0
        cb = self.circuit_breaker
        pre_es_url = self._snapshot_remote_config()[0]
        cb_checked = bool(respect_circuit_breaker and pre_es_url)
        permit = None

        def _cb_enter() -> None:
            nonlocal permit
            # 只在真正要碰远端 ES 检索时才申请许可；开路时直接拒绝，绝不穿透
            if not cb_checked or permit is not None:
                return
            permit = cb.acquire_permit()
            if permit is None:
                raise EsResponseError('ES_CIRCUIT_OPEN')

        try:
            # db_direct 刷新放在 _cb_enter() 之前：绝不在慢 DB 4 表读取期间占住 ES 半开探针；
            # 若熔断器已开路则先非消耗式快速拒绝（不穿透触发 DB/ES 推送），仅在真正推送远端 ES 时按需拿探针。
            if is_db_direct and self._db_direct_refresh_needed():
                if cb_checked and cb.is_open():
                    raise EsResponseError('ES_CIRCUIT_OPEN')
                self._ensure_db_direct_fresh(respect_circuit_breaker=cb_checked)

            es_url, es_idx, _, start_rev = self._snapshot_remote_config()
            cache_key = (text, tuple(requested_types), top_k, start_rev, es_url, es_idx, self.source_mode)
            if cache_allowed:
                cached = self._query_cache.get(cache_key)
                if cached is not None:
                    cached['cache_hit'] = True
                    return cached

            _cb_enter()
            use_direct_validated = (
                'fuzzy_match' not in self.__dict__
                and type(self).fuzzy_match is _DEFAULT_ES_FUZZY_MATCH
            )
            if use_direct_validated:
                res = self._fuzzy_match_validated(
                    text,
                    requested_types,
                    top_k,
                    skip_db_refresh=is_db_direct,
                )
            else:
                tls = self.__dict__.setdefault('_match_tls', threading.local())
                prev_skip = getattr(tls, 'skip_db_refresh', False)
                tls.skip_db_refresh = is_db_direct
                try:
                    res = self.fuzzy_match(payload)
                finally:
                    tls.skip_db_refresh = prev_skip
            if es_url and permit is not None:
                permit.finish(cb.record_success)
        except (MatchDeadline, EsResponseError) as exc:
            reason = getattr(exc, 'reason', '')
            if reason != 'ES_CIRCUIT_OPEN':
                if permit is not None:
                    permit.finish(cb.record_failure, reason, probe_owned=permit.probe)
                elif cb_checked and not getattr(exc, '_cb_recorded', False):
                    cb.record_failure(reason, probe_owned=False)
            raise
        finally:
            if permit is not None and permit.probe and not permit.settled:
                permit.finish(cb.release_probe, owned=True)
        _, _, _, end_rev = self._snapshot_remote_config()
        if end_rev == start_rev and cache_allowed:
            ttl_ov = (
                min(self._query_cache.ttl_seconds, float(self.db_source.cache_ttl_seconds))
                if self.source_mode == 'db_direct'
                else None
            )
            self._query_cache.put(cache_key, res, ttl_seconds=ttl_ov)
        return res

    def fuzzy_match(self, payload: dict) -> dict:
        """执行分词 + 四类实体（机构/债券/资管计划/产品）三字段（全称/简称/代码）自动识别模糊匹配。"""
        text, requested_types, top_k = self._validate_match_payload(payload)
        skip_db = bool(getattr(getattr(self, '_match_tls', None), 'skip_db_refresh', False))
        return self._fuzzy_match_validated(text, requested_types, top_k, skip_db_refresh=skip_db)

    def _build_hit_item(self, span: dict, entity_type: str, doc: dict, matched_on: str, matched_val: str, stage: str, score: float, es_score: float | None = None) -> dict:
        full_name, short_name, code = extract_entity_triplet(doc, entity_type)
        meta = doc.get('metadata') if isinstance(doc.get('metadata'), dict) else {}
        primary_key = str(
            doc.get('primary_key')
            or meta.get('primary_key')
            or meta.get('business_id')
            or code
            or doc['entity_id']
        ).strip()
        item = {
            'entity_type': entity_type,
            'entity_type_label': ENTITY_TYPE_LABELS[entity_type],
            'matched_category': ENTITY_TYPE_LABELS[entity_type],
            'matched_on': matched_on,
            'matched_field_label': MATCHED_FIELD_LABELS[matched_on],
            'matched_value': matched_val,
            'match_stage': stage,
            'match_stage_label': MATCH_STAGE_LABELS.get(stage, stage),
            'text': span['text'],
            'start': span['start'],
            'end': span['end'],
            'full_name': full_name,
            'short_name': short_name,
            'code': code,
            'primary_key': primary_key,
            'standard_name': full_name,
            'aliases': doc.get('aliases') or ([short_name] if short_name else []),
            'codes': doc.get('codes') or ([code] if code else []),
            'entity_id': doc['entity_id'],
            'entity_version': doc.get('version', 1),
            'score': score,
        }
        if es_score is not None:
            item['es_score'] = float(es_score) if entity_type in ('bond', 'product', 'plan') else round(float(es_score), 6)
        return item

    def _search_local_index(self, spans: list[dict], requested_types: list[str]) -> list[dict]:
        """在本地倒排内存索引中执行与 Elasticsearch 7.17 一致的 3 阶段（exact -> contains -> fuzzy）检索评分（支持20万+行毫秒级响应）。"""
        found: list[dict] = []
        with self._lock:
            inv_by_type = {t: self._inv[t] for t in requested_types}

        for span in spans:
            stext = span['text']
            is_code_tok = bool(span.get('code_token'))
            n_name = normalize_entity_name(stext)
            n_code = normalize_entity_code(stext).casefold()

            for etype in requested_types:
                inv = inv_by_type[etype]
                docs = inv['doc_list']
                if not docs:
                    continue

                # 阶段 1：O(1) 哈希精确匹配（全称、简称、代码并列同级；institution 同步检查内置简称固化全称）
                exact_by_doc: dict[int, tuple[float, str, str]] = {}
                inst_exp_raw = expand_institution_query_text(stext) if etype == 'institution' else ''
                n_inst_exp = normalize_entity_name(inst_exp_raw) if inst_exp_raw else ''
                n_inst_exp_nodash = (
                    normalize_entity_name(DASH_CONNECTOR_RE.sub('', inst_exp_raw))
                    if inst_exp_raw
                    else ''
                )
                exact_name_keys = [k for k in dict.fromkeys([n_name, n_inst_exp, n_inst_exp_nodash]) if k]
                for ek in exact_name_keys:
                    if ek in inv['exact_name']:
                        for doc_idx, kind, val in inv['exact_name'][ek]:
                            prev = exact_by_doc.get(doc_idx)
                            if prev is None:
                                exact_by_doc[doc_idx] = (1.0, kind, val)
                if n_code and n_code in inv['exact_code']:
                    for doc_idx, kind, val in inv['exact_code'][n_code]:
                        if doc_idx not in exact_by_doc:
                            exact_by_doc[doc_idx] = (1.0, kind, val)

                exact_hits: list[dict] = [
                    self._build_hit_item(span, etype, docs[doc_idx], best[1], best[2], 'exact', best[0])
                    for doc_idx, best in exact_by_doc.items()
                ]
                if exact_hits:
                    found.extend(exact_hits)

                # 阶段 2：若为代码 Token 且无代码精确匹配，通过 4-gram 倒排快速定位连续代码子串包含 (如 110066 命中 110066.IB)
                if is_code_tok and not any(h['matched_on'] == 'code' for h in exact_hits):
                    if len(n_code) >= 4:
                        cand_indices = inv['code_4gram'].get(n_code[:4], ())
                        for doc_idx in cand_indices:
                            doc = docs[doc_idx]
                            _, _, code = extract_entity_triplet(doc, etype)
                            sc = align_span_to_field(stext, code, 'code', etype)
                            if sc is not None and sc < 1.0:
                                found.append(self._build_hit_item(span, etype, doc, 'code', code, 'contains', sc))

                if exact_hits or is_code_tok:
                    continue

                # 阶段 3：精确未命中时，利用 2-gram / 字符倒排召回候选集并执行子串及 OCR 编辑距离模糊匹配
                if not n_name or _is_boilerplate_for_entity_type(stext, etype):
                    continue
                if etype in ('plan', 'product') and span.get('trailing_prod_mod'):
                    qf_sp = extract_financial_features(stext, etype)
                    if not qf_sp['serials'] and not qf_sp['tenors']:
                        continue
                local_fields = inv.get('local_fields')
                if len(docs) <= _LOCAL_FULL_SCAN_LIMIT:
                    # 前五层都需要原文、规范化名称或机构词根至少有一个公共字符；
                    # 第六层只允许一次或两次编辑，单字词可能全替换，必须走原评分。
                    query_chars = _local_name_chars(stext, etype, query=True) if local_fields and len(n_name) > 1 else None
                    cand_doc_indices = range(len(docs))
                else:
                    gram_map = inv['char_gram']
                    n_ser_q = normalize_entity_name(normalize_tenors_in_core_text(normalize_cn_serials_in_text(stext)))
                    q_src_list = [n_name, n_ser_q]
                    if etype == 'institution' and n_inst_exp and n_inst_exp != n_name:
                        q_src_list.append(n_inst_exp)
                    q_contracted = _contract_org_prefixes(n_name)
                    if q_contracted and q_contracted != n_name:
                        q_src_list.append(q_contracted)
                    if etype in ('plan', 'product'):
                        q_src_list.append(_phonetic_brand_key(n_ser_q))
                    q_grams: list[str] = []
                    for q_src in dict.fromkeys(q_src_list):
                        if len(q_src) >= 2:
                            for i in range(len(q_src) - 1):
                                bg = q_src[i : i + 2]
                                if bg not in q_grams:
                                    q_grams.append(bg)
                    if len(n_name) <= 12:
                        for ch in dict.fromkeys(n_ser_q or n_name):
                            if ch not in q_grams:
                                q_grams.append(ch)
                    hit_counts: Counter[int] = Counter()
                    max_posting = min(2000, max(400, int(len(docs) * 0.35)))
                    skipped_high_freq: list[tuple[str, list[int]]] = []
                    for g in q_grams:
                        postings = gram_map.get(g)
                        if not postings:
                            continue
                        # 跳过极高频通用后缀/单字倒排（单条上限 2000，防 5w+ 全库倒排扫爆 CPU）
                        if len(postings) > max_posting:
                            if len(postings) <= max(400, int(len(docs) * 0.35)):
                                skipped_high_freq.append((g, postings))
                            continue
                        for didx in postings:
                            hit_counts[didx] += 2 if len(g) == 2 else 1
                    min_score = 2
                    if skipped_high_freq and not any(sc >= min_score for sc in hit_counts.values()):
                        # 低频 gram 没有任何文档达到 min_score（含“只命中了一个无关单字”的情况）时，启用高频兜底：
                        # ① 先用已有低频命中文档、以及两条最短高频倒排的交集作为种子，按集合成员关系加分——
                        #    不受倒排表插入顺序截断影响，相关文档排在 2000 名之后也不会丢；
                        # ② 再叠加对最短倒排表的有界前 2000 扫描（与旧行为一致，保证召回只增不减；种子分数更高、排序靠前）。
                        skipped_high_freq.sort(key=lambda item: len(item[1]))
                        fb_lists = skipped_high_freq[:2]
                        fb_sets = [(2 if len(g) == 2 else 1, set(postings)) for g, postings in fb_lists]
                        seeds: set[int] = set(hit_counts)
                        if len(fb_sets) == 2:
                            seeds |= fb_sets[0][1] & fb_sets[1][1]
                        if seeds:
                            for w, pset in fb_sets:
                                for didx in seeds & pset:
                                    hit_counts[didx] += w
                        for (g, postings), (w, _pset) in zip(fb_lists, fb_sets):
                            for didx in postings[:2000]:
                                if didx not in seeds:
                                    hit_counts[didx] += w
                    cand_doc_indices = [didx for didx, sc_cnt in hit_counts.most_common(96) if sc_cnt >= min_score]

                for doc_idx in cand_doc_indices:
                    doc = docs[doc_idx]
                    best_fz = None
                    if local_fields:
                        pairs = ((k, v) for k, v, chars in local_fields[doc_idx]
                                 if not query_chars or not chars.isdisjoint(query_chars))
                    else:
                        pairs = self._iter_doc_name_alias_pairs(doc, etype)
                    for kind, val in pairs:
                        sc = align_span_to_field(stext, val, kind, etype, local_index=True)
                        if sc is not None:
                            if best_fz is None or sc > best_fz[0]:
                                best_fz = (sc, kind, val)
                    if best_fz is not None:
                        eff_stage = 'exact' if best_fz[0] >= 1.0 else 'fuzzy'
                        hit = self._build_hit_item(span, etype, doc, best_fz[1], best_fz[2], eff_stage, best_fz[0])
                        if hit['score'] <= 0.835 and self._typo_explained_by_other_doc(hit, inv, doc_idx):
                            continue
                        found.append(hit)
        return found

    def _typo_explained_by_other_doc(self, hit: dict, inv: dict, doc_idx: int) -> bool:
        """错字命中的品牌存在性校验：若查询里本实体没有的字（如“福临广悦7号”的“悦”对广盈7号）连同其余特征字
        按顺序出现在同类另一份主数据里（福临广悦1号/2号），说明用户写的是另一个真实品牌、只是该品牌没有这个编号，
        不是错字；此时不得用编辑距离把它配到近似品牌。不存在该字的品牌（“华夏合赢46号”的“赢”）仍按错字容错。"""
        q_sig = significant_cjk(hit['text'])
        if len(q_sig) < 2 or not _hit_missing_chars(hit, q_sig):
            return False
        gram_map = inv['char_gram']
        cand: set[int] | None = None
        for ch in sorted(set(q_sig), key=lambda c: len(gram_map.get(c, ()))):
            postings = gram_map.get(ch)
            if not postings:
                return False
            cand = set(postings) if cand is None else (cand & set(postings))
            if not cand:
                return False
        docs = inv['doc_list']
        etype = hit['entity_type']
        for other_idx in cand or ():
            if other_idx == doc_idx:
                continue
            for _kind, val in self._iter_doc_name_alias_pairs(docs[other_idx], etype):
                if _is_ordered_subsequence(q_sig, significant_cjk(val)):
                    return True
        return False

    @staticmethod
    def _prune_preferred_types_for_mention(mention: str, preferred_types: tuple[str, ...]) -> tuple[str, ...]:
        """对带强语义形态特征的槽位词片提前裁剪无关 ES 实体类型（如带编号资管产品仅查 plan/product）。"""
        if len(preferred_types) <= 1:
            return preferred_types
        intent, strong = classify_span_entity_routing(mention)
        if not strong:
            return preferred_types
        if intent == 'product_or_plan':
            narrowed = tuple(t for t in preferred_types if t in ('plan', 'product'))
            return narrowed or preferred_types
        if intent == 'bond':
            narrowed = tuple(t for t in preferred_types if t == 'bond')
            return narrowed or preferred_types
        if intent == 'institution':
            narrowed = tuple(t for t in preferred_types if t == 'institution')
            return narrowed or preferred_types
        return preferred_types

    def lookup_best_entity(
        self,
        raw_mention: str,
        preferred_types: tuple[str, ...] = ENABLED_ENTITY_TYPES,
        *,
        warnings: list[dict] | None = None,
    ) -> dict | None:
        """只在指定类型内定位最优标准实体。本方产品与工作流共用 ES 原始分。"""
        mention = (raw_mention or '').strip()
        if not mention or len(mention) < 2 or _is_non_entity_noise_span(mention):
            return None
        eff_types = tuple(dict.fromkeys(t for t in preferred_types if t in ENABLED_ENTITY_TYPES or t == 'org'))
        if not eff_types:
            return None
        try:
            res = self.fuzzy_match_cached(
                {'text': mention, 'entity_types': list(eff_types), 'size': 20},
                respect_circuit_breaker=True,
            )
        except (MatchDeadline, EsResponseError, MasterRefreshError) as exc:
            reason = getattr(exc, 'reason', None) or type(exc).__name__
            if warnings is not None:
                warnings.append({
                    'source': 'es_lookup',
                    'code': str(reason),
                    'query': mention,
                    'entity_types': list(eff_types),
                    'reason': f'主数据实体查询失败（{reason}），保留原文未核实',
                })
            return None
        except Exception:
            return None
        prio = {ENTITY_TYPE_ALIASES[t]: idx for idx, t in enumerate(eff_types)}
        matches = [m for m in res.get('matches') or [] if isinstance(m, dict)
                   and ENTITY_TYPE_ALIASES.get(m.get('entity_type')) in prio]
        if not matches:
            return None

        def _rank(m: dict) -> tuple:
            if eff_types == ('plan',):
                es_sc = m.get('es_score', m.get('_score', m.get('score')))
                if type(es_sc) not in (int, float) or not 0 <= es_sc < float('inf'):
                    es_sc = -1
                return (
                    1 if m.get('match_stage') == 'exact' else 0,
                    m.get('score', 0.0),
                    m.get('end', 0) - m.get('start', 0),
                    es_sc,
                )
            return (
                1 if m.get('match_stage') == 'exact' else 0,
                m.get('score', 0.0),
                m.get('end', 0) - m.get('start', 0),
                -prio.get(m.get('entity_type', ''), 99),
            )

        best = max(matches, key=_rank)
        best_rank = _rank(best)
        if eff_types == ('plan',) and best_rank[3] < 0:
            return None
        best_key = best_rank[:4] if eff_types == ('plan',) else best_rank[:3]
        tied: dict[tuple, dict] = {}
        org_keys: dict[tuple, dict] = {}
        for m in matches:
            cand_key = _rank(m)[:4] if eff_types == ('plan',) else _rank(m)[:3]
            if cand_key == best_key:
                # 文件同步(type-code)与DB同步(type:pk)在 preserve_existing 下指向同一标准实体时按业务三元组去重，避免误判 ambiguous
                sig = (
                    m.get('entity_type', ''),
                    normalize_entity_code(str(m.get('code') or '')),
                    normalize_entity_name(str(m.get('full_name') or '')),
                )
                dedup_key = sig if (sig[1] or sig[2]) else ('id', m['entity_id'])
                if eff_types == ('plan',):
                    dedup_key = ('plan', m.get('primary_key') or m['entity_id'])
                tied.setdefault(dedup_key, m)
                if eff_types in (('org',), ('institution',)) and m.get('primary_key'):
                    org_keys.setdefault(('institution', m['primary_key']), m)
        # 机构单类查询中 org 与 institution 是同一类。明确异主键不得按同名同码合并。
        # 缺主键的旧来源沿用业务三元组，不能覆盖已有的主键冲突。
        if len(org_keys) > 1 or (org_keys and all(row.get('primary_key') for row in tied.values())):
            tied = org_keys
        if len(tied) > 1:
            match_status = 'ambiguous'
            review_required = True
        elif best.get('match_stage') == 'exact':
            match_status = 'matched'
            review_required = False
        else:
            match_status = 'review_required'
            review_required = True

        is_ambig = (len(tied) > 1)
        out = {
            'raw_mention': mention,
            'entity_id': '' if is_ambig else best['entity_id'],
            'primary_key': '' if is_ambig else best.get('primary_key', best.get('code') or best['entity_id']),
            'entity_type': best['entity_type'],
            'entity_type_label': best['entity_type_label'],
            'matched_on': best['matched_on'],
            'matched_field_label': best['matched_field_label'],
            'matched_value': best['matched_value'],
            'match_stage': best['match_stage'],
            'match_stage_label': best['match_stage_label'],
            'match_status': match_status,
            'review_required': review_required,
            'full_name': '' if is_ambig else best['full_name'],
            'short_name': '' if is_ambig else best['short_name'],
            'code': '' if is_ambig else best['code'],
            'score': best['score'],
        }
        if 'es_score' in best:
            out['es_score'] = best['es_score']
        if len(tied) > 1:
            out['ambiguous_candidates'] = [
                {
                    'entity_id': m['entity_id'],
                    'primary_key': m.get('primary_key', m.get('code') or m['entity_id']),
                    'entity_type': m['entity_type'],
                    'code': m['code'],
                    'full_name': m['full_name'],
                    'score': m['score'],
                }
                for m in tied.values()
            ]
        return out


_DEFAULT_ES_FUZZY_MATCH = EsFuzzySearchMixin.fuzzy_match
_DEFAULT_ES_FUZZY_MATCH_CACHED = EsFuzzySearchMixin.fuzzy_match_cached
_DEFAULT_ES_LOOKUP_BEST_ENTITY = EsFuzzySearchMixin.lookup_best_entity
