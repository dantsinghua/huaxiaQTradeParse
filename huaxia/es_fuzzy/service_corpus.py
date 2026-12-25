"""EsFuzzyService 远端 _msearch 批量预取与业务语料全槽位实体解析 Mixin。"""
from __future__ import annotations

import http.client
import json
import os
import re
import threading
import time
import unicodedata
import urllib.error

from huaxia.bond_identity import bond_code_display, bond_code_parts, bond_hit_matches, bond_lookup_key
from huaxia.entity_resolution import normalize_entity_code, normalize_entity_name
from huaxia.es_sync_fuzzy import DASH_CONNECTOR_RE
from huaxia.fuzzy_errors import EsResponseError, MatchDeadline, MatchInputError, fuzzy_error_response
from huaxia.identity import collateral_own_account, counterparty_org_text, slot_entity_matches, slot_entity_type
from huaxia.money_brokers import BROKERS, broker_id, broker_label_id
from .constants import ENABLED_ENTITY_TYPES, ENTITY_TYPE_ALIASES, PRIMARY_CODE_META_KEY
from .features import expand_institution_query_text
from .scoring import _business_request_types
from .service_search import (
    _DEFAULT_ES_FUZZY_MATCH,
    _DEFAULT_ES_FUZZY_MATCH_CACHED,
    _DEFAULT_ES_LOOKUP_BEST_ENTITY,
)
from .tokenizer import (
    _is_boilerplate_for_entity_type,
    _is_non_entity_noise_span,
    is_generic_boilerplate_span,
    segment_query_spans,
)
from .transport import _SearchBudget, _call_resolve_bond_identity

# 由门面 huaxia/es_sync_fuzzy.py 在组装完成 EsFuzzyService 后注入。
EsFuzzyService = None


def _parse_explicit_bond_request(req_item: dict) -> tuple[str, str, str]:
    """统一解析显式债券检索请求中的 (code, market, name)，确保批量预热与正式回填缓存键 100% 对齐。"""
    code = str(req_item.get('code') or '').strip()
    market = str(req_item.get('market') or '').strip()
    name = str(req_item.get('name') or '').strip()
    raw_text = str(req_item.get('raw_text') or '').strip()
    if not code and raw_text:
        cm = re.fullmatch(r'([0-9]{6,12})(?:\.([A-Za-z]{2,4}))?', raw_text)
        if cm:
            code = cm.group(1)
            market = market or (cm.group(2) or '').upper()
        elif not name:
            name = raw_text
    return code, market, name


class EsFuzzyCorpusMixin:
    """远端批量预取、批量实体解析与现券/资金全槽位实体识别 Mixin。"""

    def _can_use_remote_prefetch(self) -> bool:
        return bool(
            isinstance(self, EsFuzzyService)
            and self.es_base_url
            and 'fuzzy_match' not in self.__dict__
            and type(self).fuzzy_match is _DEFAULT_ES_FUZZY_MATCH
            and 'fuzzy_match_cached' not in self.__dict__
            and type(self).fuzzy_match_cached is _DEFAULT_ES_FUZZY_MATCH_CACHED
            and 'lookup_best_entity' not in self.__dict__
            and type(self).lookup_best_entity is _DEFAULT_ES_LOOKUP_BEST_ENTITY
        )

    @staticmethod
    def _validate_es_msearch_row(row: dict) -> None:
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

    def _prefetch_mentions_msearch(
        self,
        items: list[tuple[str, tuple[str, ...], int]],
        *,
        deadline: float | None = None,
    ) -> int:
        """远端 ES 批量预热：将单轮多个唯一债券/实体词条的精确（及裸券码包含）查询合并为 1~2 次 `/_msearch`，
        回填 `_query_cache`，保留未完全命中项交由常规 Pass-2/3 模糊回退执行。
        """
        if not items or not self.es_base_url:
            return 0
        if deadline is not None and time.monotonic() >= deadline:
            return 0

        is_db_direct = self.source_mode == 'db_direct'
        cache_allowed = not is_db_direct or self.db_source.cache_ttl_seconds > 0
        if not cache_allowed or self._query_cache.ttl_seconds <= 0.0:
            return 0

        cb = self.circuit_breaker
        if is_db_direct and self._db_direct_refresh_needed():
            if cb.is_open():
                return 0
            try:
                self._ensure_db_direct_fresh(respect_circuit_breaker=True)
            except Exception:  # noqa: BLE001
                return 0

        es_url, es_idx, _, start_rev = self._snapshot_remote_config()
        if not es_url:
            return 0

        primary_sources = {'composite_code', 'code_token', 'space_phrase', 'segment', 'clause'}
        ttl_ov = (
            min(self._query_cache.ttl_seconds, float(self.db_source.cache_ttl_seconds))
            if self.source_mode == 'db_direct'
            else None
        )

        prepared: list[dict] = []
        seen_cache_keys: set[tuple] = set()
        t_start = time.perf_counter()
        for raw_text, raw_types, raw_top_k in items:
            try:
                text, req_types, top_k = self._validate_match_payload({
                    'text': raw_text,
                    'entity_types': list(raw_types),
                    'size': raw_top_k,
                })
            except MatchInputError:
                continue
            cache_key = (text, tuple(req_types), top_k, start_rev, es_url, es_idx, self.source_mode)
            if cache_key in seen_cache_keys or self._query_cache.has(cache_key):
                continue
            seen_cache_keys.add(cache_key)
            spans, truncated = segment_query_spans(text)
            raw_primary = [sp for sp in spans if sp.get('source') in primary_sources] or spans[:16]
            primary_spans = [sp for sp in raw_primary if not _is_non_entity_noise_span(sp['text'])]
            if not primary_spans:
                empty_res = self._finalize_fuzzy_match_response(
                    text=text,
                    requested_types=req_types,
                    top_k=top_k,
                    spans=spans,
                    truncated=truncated,
                    found=[],
                    driver_used='es-http',
                    t0=t_start,
                )
                self._query_cache.put(cache_key, empty_res, ttl_seconds=ttl_ov, snapshot_owned=True)
                continue
            prepared.append({
                'cache_key': cache_key,
                'text': text,
                'requested_types': req_types,
                'top_k': top_k,
                'spans': spans,
                'truncated': truncated,
                'primary_spans': primary_spans,
                'found': [],
            })

        if len(prepared) < 2:
            return 0

        permit = cb.acquire_permit()
        if permit is None:
            return 0

        allow_inactive = self._include_inactive_docs()
        name_fields = ('name.keyword', 'short_name', 'aliases.keyword')

        def _make_body(et: str, should: list[dict], limit: int) -> dict:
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

        def _exact_body(sp: dict, et: str, top_k_val: int) -> dict:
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
            size_eff = min(max(top_k_val, 5), 20)
            return _make_body(et, terms, max(size_eff * 3, 25))

        def _wildcard_lit(s: str) -> str:
            return ''.join('\\' + ch if ch in '*?\\' else ch for ch in s)

        def _code_contains_body(sp: dict, et: str, top_k_val: int) -> dict:
            st = sp['text']
            pat = {'value': '*' + _wildcard_lit(normalize_entity_code(st)) + '*', 'case_insensitive': True}
            should = [{'wildcard': {field: pat}} for field in ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')]
            size_eff = min(max(top_k_val, 5), 20)
            return _make_body(et, should, max(size_eff * 3, 25))

        eff_timeout = float(self.es_timeout)
        if deadline is not None:
            rem = deadline - time.monotonic()
            if rem <= 0.0:
                if permit.probe and not permit.settled:
                    permit.finish(cb.release_probe, owned=True)
                return 0
            eff_timeout = min(eff_timeout, rem)

        budget = _SearchBudget(eff_timeout)
        warmed = 0

        def _run_msearch(bodies: list[dict]) -> list[dict]:
            if not bodies:
                return []
            keys = [json.dumps(b, ensure_ascii=False, separators=(',', ':')) for b in bodies]
            by_key = dict(zip(keys, bodies))
            unique = list(by_key)
            header = json.dumps({'index': es_idx}, ensure_ascii=False)
            results: dict[str, dict] = {}
            chunk_size = 64
            for i in range(0, len(unique), chunk_size):
                sub = unique[i : i + chunk_size]
                seconds = budget.remaining()
                limit_ms = max(1, int(seconds * 1000))
                lines: list[str] = []
                for key in sub:
                    lines.append(header)
                    lines.append(json.dumps({**by_key[key], 'timeout': f'{limit_ms}ms'}, ensure_ascii=False, separators=(',', ':')))
                payload = ('\n'.join(lines) + '\n').encode('utf-8')
                self._local_tls.search_timeout = seconds
                self._local_tls.search_budget = budget
                try:
                    resp = self._es_request('/_msearch', body=payload, method='POST', content_type='application/x-ndjson')
                except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.HTTPException) as exc:
                    if isinstance(exc, urllib.error.HTTPError):
                        exc.close()
                    budget.remaining()
                    _, data = fuzzy_error_response(exc)
                    if data['reason'] == 'ES_IO_TIMEOUT':
                        raise MatchDeadline('ES_IO_TIMEOUT') from exc
                    raise EsResponseError(data['reason'], data.get('upstream_status')) from exc
                finally:
                    if hasattr(self._local_tls, 'search_timeout'):
                        del self._local_tls.search_timeout
                    if hasattr(self._local_tls, 'search_budget'):
                        del self._local_tls.search_budget
                budget.remaining()
                rows = resp.get('responses') if isinstance(resp, dict) else None
                if (not isinstance(rows, list) or len(rows) != len(sub)
                        or not all(isinstance(row, dict) for row in rows)):
                    raise EsResponseError('ES_INVALID_RESPONSE')
                for key, row in zip(sub, rows):
                    self._validate_es_msearch_row(row)
                    results[key] = row
            return [results[key] for key in keys]

        def _is_pass1_complete(entry: dict) -> bool:
            found = entry['found']
            req_types = entry['requested_types']
            allow_inst = 'institution' in req_types
            covered = [(h['start'], h['end']) for h in found if h['score'] >= 0.80]
            inst_covered = [
                (h['start'], h['end'])
                for h in found
                if h['entity_type'] == 'institution' and h['score'] >= 0.80
            ]
            exact_codes = {(h['start'], h['end'], h['entity_type']) for h in found if h['matched_on'] == 'code'}
            for sp in entry['primary_spans']:
                if sp.get('code_token'):
                    if len(normalize_entity_code(sp['text'])) < 4:
                        continue
                    if sp.get('source') == 'composite_code' and sp['text'].upper().endswith('.IB') and 'bond' in req_types:
                        code_types = ['bond']
                    else:
                        code_types = req_types
                    missing = [et for et in code_types if (sp['start'], sp['end'], et) not in exact_codes]
                    if sp.get('source') != 'composite_code' or len(missing) == len(code_types):
                        if missing:
                            return False
                else:
                    is_bp = (
                        _is_boilerplate_for_entity_type(sp['text'], 'institution')
                        if allow_inst
                        else is_generic_boilerplate_span(sp['text'])
                    )
                    if not is_bp and not any(a <= sp['start'] and sp['end'] <= b for a, b in covered):
                        return False
                    if allow_inst and not is_bp:
                        exp_s = expand_institution_query_text(sp['text'])
                        if exp_s and exp_s != sp['text'].strip() and not any(
                            a <= sp['start'] and sp['end'] <= b for a, b in inst_covered
                        ):
                            return False
            return True

        try:
            # Pass 1：全量精确词项一次打包查询
            p1_slots: list[tuple[int, dict, str]] = []
            p1_bodies: list[dict] = []
            for idx, entry in enumerate(prepared):
                for sp in entry['primary_spans']:
                    for et in entry['requested_types']:
                        p1_slots.append((idx, sp, et))
                        p1_bodies.append(_exact_body(sp, et, entry['top_k']))

            p1_rows = _run_msearch(p1_bodies)
            for (idx, sp, et), row in zip(p1_slots, p1_rows):
                prepared[idx]['found'].extend(self._parse_es_row_hits(sp, et, row, 'exact'))

            _, _, _, mid_rev = self._snapshot_remote_config()
            pass2_bond_entries: list[dict] = []
            for entry in prepared:
                if _is_pass1_complete(entry):
                    if mid_rev == start_rev:
                        res_obj = self._finalize_fuzzy_match_response(
                            text=entry['text'],
                            requested_types=entry['requested_types'],
                            top_k=entry['top_k'],
                            spans=entry['spans'],
                            truncated=entry['truncated'],
                            found=entry['found'],
                            driver_used='es-http',
                            t0=t_start,
                        )
                        self._query_cache.put(entry['cache_key'], res_obj, ttl_seconds=ttl_ov, snapshot_owned=True)
                        warmed += 1
                elif (
                    entry['requested_types'] == ['bond']
                    and len(entry['primary_spans']) == 1
                    and entry['primary_spans'][0].get('code_token')
                    and len(normalize_entity_code(entry['primary_spans'][0]['text'])) >= 4
                ):
                    pass2_bond_entries.append(entry)

            # Pass 2：单券裸数字代码（如 256250 -> 256250.SH）合并一次 wildcard 批查
            if pass2_bond_entries and (deadline is None or time.monotonic() < deadline):
                p2_bodies = [
                    _code_contains_body(entry['primary_spans'][0], 'bond', entry['top_k'])
                    for entry in pass2_bond_entries
                ]
                p2_rows = _run_msearch(p2_bodies)
                _, _, _, end_rev = self._snapshot_remote_config()
                for entry, row in zip(pass2_bond_entries, p2_rows):
                    sp = entry['primary_spans'][0]
                    entry['found'].extend(self._parse_es_row_hits(sp, 'bond', row, 'auto'))
                    if end_rev == start_rev:
                        res_obj = self._finalize_fuzzy_match_response(
                            text=entry['text'],
                            requested_types=entry['requested_types'],
                            top_k=entry['top_k'],
                            spans=entry['spans'],
                            truncated=entry['truncated'],
                            found=entry['found'],
                            driver_used='es-http',
                            t0=t_start,
                        )
                        self._query_cache.put(entry['cache_key'], res_obj, ttl_seconds=ttl_ov, snapshot_owned=True)
                        warmed += 1

            permit.finish(cb.record_success)
            return warmed
        except (MatchDeadline, EsResponseError) as exc:
            reason = getattr(exc, 'reason', '')
            if isinstance(exc, MatchDeadline) or reason in (
                'MATCH_DEADLINE',
                'TURN_BUDGET_EXCEEDED',
                'ES_IO_TIMEOUT',
                'ES_HTTP_TIMEOUT',
                'ES_SEARCH_TIMEOUT',
                'ES_CONNECTION_FAILED',
                'ES_UNREACHABLE',
                'ES_CIRCUIT_OPEN',
            ):
                self._local_tls.prefetch_timed_out = True
            if reason != 'ES_CIRCUIT_OPEN':
                permit.finish(cb.record_failure, reason, probe_owned=permit.probe)
            return warmed
        except Exception:  # noqa: BLE001
            return warmed
        finally:
            budget.close()
            if permit.probe and not permit.settled:
                permit.finish(cb.release_probe, owned=True)

    @staticmethod
    def _parse_explicit_bond_request(req_item: dict) -> tuple[str, str, str]:
        return _parse_explicit_bond_request(req_item)

    def resolve_entity_batch(
        self,
        requests: list[dict],
        *,
        turn_budget_s: float | None = None,
    ) -> dict:
        """统一批量实体解析契约（供 Dify 工作流输出 `entity_lookup_requests` 后由宿主薄层一次性去重回填）。

        每条请求格式：
        `{'ref': str, 'role': str, 'raw_text': str, 'entity_types': list[str], 'code': str, 'market': str, 'name': str}`
        """
        t0 = time.perf_counter()
        if turn_budget_s is not None:
            eff_b = float(turn_budget_s)
            deadline: float | None = (time.monotonic() + eff_b) if eff_b >= 0.0 else None
        else:
            deadline = None
        results: dict[str, dict | None] = {}
        bond_risks: dict[str, dict] = {}
        warnings: list[dict] = []
        bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] = {}
        slot_cache: dict[tuple[str, tuple[str, ...]], dict | None] = {}
        es_calls = 0
        cache_hits = 0

        self_dict = getattr(self, '__dict__', None)
        tls = self_dict.setdefault('_local_tls', threading.local()) if isinstance(self_dict, dict) else threading.local()
        prev_turn_deadline = getattr(tls, 'turn_deadline', None)
        prev_prefetch_to = getattr(tls, 'prefetch_timed_out', False)
        tls.turn_deadline = deadline
        tls.prefetch_timed_out = False
        try:
            if self._can_use_remote_prefetch() and isinstance(requests, list) and len(requests) >= 2:
                pre_items: list[tuple[str, tuple[str, ...], int]] = []
                for item in requests:
                    if not isinstance(item, dict):
                        continue
                    raw_text = str(item.get('raw_text') or '').strip()
                    etypes = _business_request_types(item)
                    if not etypes:
                        continue
                    if etypes == ('bond',):
                        code, market, name = _parse_explicit_bond_request(item)
                        q = bond_code_display(code, market) or name
                        if q:
                            pre_items.append((q, ('bond',), 100))
                    elif raw_text and len(raw_text) >= 2 and not broker_label_id(raw_text) and not _is_non_entity_noise_span(raw_text):
                        pre_items.append((raw_text, etypes, 20))
                if len(pre_items) >= 2:
                    self._prefetch_mentions_msearch(pre_items, deadline=deadline)

            for idx, item in enumerate(requests or []):
                if not isinstance(item, dict):
                    continue
                ref = str(item.get('ref') or f'req-{idx}').strip()
                raw_text = str(item.get('raw_text') or '').strip()
                etypes = _business_request_types(item)
                if not etypes:
                    results[ref] = None
                    continue

                if getattr(tls, 'prefetch_timed_out', False) or (deadline is not None and time.monotonic() >= deadline):
                    warnings.append({
                        'source': 'es_batch',
                        'code': 'TURN_BUDGET_EXCEEDED',
                        'ref': ref,
                        'query': raw_text or str(item.get('code') or item.get('name') or ''),
                        'reason': '单轮 ES 批量核验超时预算耗尽，保留原值未核实',
                    })
                    results[ref] = None
                    continue

                if etypes == ('bond',):
                    code, market, name = _parse_explicit_bond_request(item)
                    bkey = (code, market, name)
                    if bkey in bond_cache:
                        cache_hits += 1
                    else:
                        es_calls += 1
                        bond_cache[bkey] = _call_resolve_bond_identity(self, code, market, name, warnings, deadline=deadline)
                    hit, risk = bond_cache[bkey]
                    results[ref] = hit
                    if risk:
                        bond_risks[ref] = {**risk, 'target_ref': ref}
                else:
                    if not raw_text or broker_label_id(raw_text):
                        results[ref] = None
                        continue
                    eff_types = etypes
                    skey = (raw_text, eff_types)
                    if skey in slot_cache:
                        cache_hits += 1
                    else:
                        es_calls += 1
                        if isinstance(self, EsFuzzyService):
                            slot_cache[skey] = self.lookup_best_entity(raw_text, eff_types, warnings=warnings)
                        else:
                            slot_cache[skey] = self.lookup_best_entity(raw_text, eff_types)
                    hit = slot_cache[skey]
                    results[ref] = (hit if hit and ENTITY_TYPE_ALIASES.get(hit.get('entity_type')) == ENTITY_TYPE_ALIASES[eff_types[0]]
                                    else None)
        finally:
            tls.turn_deadline = prev_turn_deadline
            tls.prefetch_timed_out = prev_prefetch_to

        return {
            'results': results,
            'bond_risks': bond_risks,
            'warnings': warnings,
            'es_calls': es_calls,
            'cache_hits': cache_hits,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def resolve_corpus_entities(
        self,
        domain: str,
        message: dict,
        engine_out: dict,
        *,
        precomputed_fuzzy: dict | None = None,
        entity_lookup_requests: list[dict] | None = None,
        bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] | None = None,
        turn_budget_s: float | None = None,
    ) -> dict:
        """对已提取的标的、本方产品和对手机构分别核验。对手产品保留原文。"""
        t0 = time.perf_counter()
        recognitions: list[dict] = []
        seen_keys: set[tuple[str, str]] = set()
        slots: dict[str, dict | None] = {
            'our_account': None,
            'counterparty_account': None,
            'counterparty_institution': None,
            'focus_bond': None,
        }
        bond_lookup: dict[str, dict] = {}
        es_warnings: list[dict] = []
        budget_warned_keys: set[tuple[str, str]] = set()

        raw_es_base = getattr(self, 'es_base_url', '')
        es_base = raw_es_base if isinstance(raw_es_base, str) else ''
        if turn_budget_s is not None:
            eff_budget = float(turn_budget_s)
            deadline: float | None = (time.monotonic() + eff_budget) if eff_budget >= 0.0 else None
        else:
            raw_env_budget = (os.environ.get('ES_CORPUS_TURN_BUDGET_SECONDS') or '').strip()
            if raw_env_budget:
                try:
                    env_b = float(raw_env_budget)
                except ValueError:
                    env_b = 12.0 if es_base else 0.0
                deadline = (time.monotonic() + env_b) if env_b > 0.0 else None
            elif es_base:
                deadline = time.monotonic() + 12.0
            else:
                deadline = None

        self_dict = getattr(self, '__dict__', None)
        tls = self_dict.setdefault('_local_tls', threading.local()) if isinstance(self_dict, dict) else threading.local()

        def _budget_exceeded(query: str = '', *, source: str = 'es_corpus', ref: str = '') -> bool:
            prefetch_short = bool(getattr(tls, 'prefetch_timed_out', False))
            if not prefetch_short and (deadline is None or time.monotonic() < deadline):
                return False
            wkey = (source, query or ref)
            if wkey not in budget_warned_keys:
                budget_warned_keys.add(wkey)
                warn_obj = {
                    'source': source,
                    'code': 'TURN_BUDGET_EXCEEDED',
                    'query': query,
                    'reason': '单轮 ES 实体核验预算耗尽，保留原值未核实',
                }
                if ref:
                    warn_obj['ref'] = ref
                es_warnings.append(warn_obj)
            return True

        prev_turn_deadline = getattr(tls, 'turn_deadline', None)
        prev_prefetch_to = getattr(tls, 'prefetch_timed_out', False)
        tls.turn_deadline = deadline
        tls.prefetch_timed_out = False
        try:
            return EsFuzzyService._resolve_corpus_entities_body(
                self,
                domain=domain, message=message, engine_out=engine_out,
                precomputed_fuzzy=precomputed_fuzzy, entity_lookup_requests=entity_lookup_requests,
                bond_cache=bond_cache, deadline=deadline, t0=t0, es_base=es_base,
                recognitions=recognitions, seen_keys=seen_keys, slots=slots,
                bond_lookup=bond_lookup, es_warnings=es_warnings,
                _budget_exceeded=_budget_exceeded,
            )
        finally:
            tls.turn_deadline = prev_turn_deadline
            tls.prefetch_timed_out = prev_prefetch_to

    def _resolve_corpus_entities_body(
        self,
        *,
        domain: str,
        message: dict,
        engine_out: dict,
        precomputed_fuzzy: dict | None,
        entity_lookup_requests: list[dict] | None,
        bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] | None,
        deadline: float | None,
        t0: float,
        es_base: str,
        recognitions: list[dict],
        seen_keys: set[tuple[str, str]],
        slots: dict[str, dict | None],
        bond_lookup: dict[str, dict],
        es_warnings: list[dict],
        _budget_exceeded,
    ) -> dict:

        def _is_unambiguous(rec_obj: dict | None) -> bool:
            return bool(isinstance(rec_obj, dict) and rec_obj.get('match_status') != 'ambiguous' and rec_obj.get('entity_id'))

        bond_recognitions: dict[str, dict] = {}

        def _register(role_code: str, role_label: str, hit: dict | None, raw_override: str = '') -> dict | None:
            if not hit:
                return None
            rec = {
                **hit,
                'role_code': role_code,
                'role_label': role_label,
                'raw_mention': raw_override or hit.get('raw_mention') or hit.get('matched_value') or '',
            }
            dedup_id = rec['entity_id'] or f"AMBIG:{rec['entity_type']}:{rec['raw_mention']}"
            # 同一张定向报价也会生成一笔询价。主数据展示一次，冲突仍逐业务引用记录。
            if domain == 'spot_bond' and rec['entity_type'] == 'bond' and _is_unambiguous(rec):
                existing = bond_recognitions.setdefault(dedup_id, rec)
                if existing is not rec:
                    if existing['role_code'] != role_code:
                        roles = existing.setdefault('role_codes', [existing['role_code']])
                        if role_code not in roles:
                            roles.append(role_code)
                    return rec
            dedup_key = (role_code, dedup_id)
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                recognitions.append(rec)
            return rec

        raw_text = str(message.get('raw_text') or '').strip()

        ambiguous_keys: set[str] = set()
        primary_keys: set[str] = set()
        registered_bond_keys: set[tuple[str, str, str]] = set()
        registered_bond_codes: set[tuple[str, str]] = set()
        if bond_cache is None:
            bond_cache = {}
        slot_cache: dict[tuple[str, tuple[str, ...]], dict | None] = {}
        risk_flags: list[dict] = []
        # 仅处理业务角色，旧图中的对手账户、全文扫描或提示词建议均不能触发补查。
        requests = entity_lookup_requests if entity_lookup_requests is not None else engine_out.get('entity_lookup_requests')
        explicit_reqs = []
        for item in requests if isinstance(requests, list) else ():
            if not isinstance(item, dict):
                continue
            role = str(item.get('role') or '').strip()
            if slot_entity_type(role):
                explicit_reqs.append(item)
            elif domain == 'money_market' and role == 'llm_hint' and item.get('entity_types') == ['bond']:
                # 旧资金图会给押券附带纯债券提示。它只能作为提及券，不能抢正式询价或赋予交易角色。
                explicit_reqs.append({**item, 'role': 'mentioned_bond'})

        def _cached_slot_lookup(mention: str, role: str, *, cached_only=False) -> dict | None:
            m = str(mention or '').strip()
            kind = slot_entity_type(role)
            if not kind or not m or broker_label_id(m):
                return None
            types = (kind,)
            key = (normalize_entity_name(m) or m, types)
            if key not in slot_cache and not cached_only:
                if _budget_exceeded(m, source='es_corpus', ref=role):
                    return None
                if isinstance(self, EsFuzzyService):
                    hit = self.lookup_best_entity(m, types, warnings=es_warnings)
                else:
                    hit = self.lookup_best_entity(m, types)
                slot_cache[key] = hit if slot_entity_matches(role, hit) else None
            return slot_cache.get(key)

        directed_risks = {}

        def _register_bond(fields: dict, role: str, label: str, ref: str, *,
                           allow_existing_entity: bool = False, represented_quote=None) -> None:
            code = str(fields.get('bond_code') or '').strip()
            market = str(fields.get('market') or '').strip()
            name = str(fields.get('bond_name_raw') or fields.get('bond_name') or '').strip()
            digits, suffix = bond_code_parts(code, market)
            combined = bond_code_display(code, market)
            key = code, market, name
            canon_key = digits, suffix, name
            registered_bond_keys.add(key)
            registered_bond_keys.add(canon_key)
            if digits:
                registered_bond_codes.add((digits, suffix))
            if key not in bond_cache:
                if canon_key in bond_cache:
                    bond_cache[key] = bond_cache[canon_key]
                elif (
                    allow_existing_entity
                    and slot_entity_matches(role, fields.get('es_entity'))
                    and fields['es_entity'].get('entity_id')
                    and bond_hit_matches(fields['es_entity'], code, market, name)
                ):
                    bond_cache[key] = (fields['es_entity'], None)
                    bond_cache[canon_key] = bond_cache[key]
                elif _budget_exceeded(combined or name, source='es_corpus_bond', ref=ref):
                    return
                else:
                    res_pair = _call_resolve_bond_identity(self, code, market, name, es_warnings, deadline=deadline)
                    bond_cache[key] = res_pair
                    bond_cache[canon_key] = res_pair
            hit, risk = bond_cache[key]
            if hit and not slot_entity_matches(role, hit):
                hit = None
            if risk and ref:
                existing = directed_risks.get((ref, canon_key)) if role == 'quote_bond' else None
                if existing is not None and all(existing.get(k) == v for k, v in risk.items()):
                    # 同轮同档只计一次，同时保留报价卡与询价行各自的风险定位。
                    existing['related_quote_id'] = ref
                else:
                    entry = {**risk, 'target_ref': ref}
                    risk_flags.append(entry)
                    if represented_quote:
                        directed_risks[represented_quote, canon_key] = entry
            rec = _register(role, label, hit, combined or name)
            if _is_unambiguous(rec) and domain == 'spot_bond' and slots['focus_bond'] is None:
                slots['focus_bond'] = rec
            if not _is_unambiguous(rec):
                return
            # 按原文直接查询的键优先，其他行附带的简称和裸码不能覆盖直接查询的选择。
            primary = bond_lookup_key(code, market, name)
            bond_lookup[primary] = hit
            primary_keys.add(primary)
            for k in (combined, code, name):
                if not k or k in ambiguous_keys or k in primary_keys:
                    continue
                if k in bond_lookup and bond_lookup[k]['entity_id'] != hit['entity_id']:
                    ambiguous_keys.add(k)
                    bond_lookup.pop(k, None)
                else:
                    bond_lookup[k] = hit

        def _register_broker(record: dict) -> None:
            fields = record.get('fields') or record
            code = broker_id(fields, record.get('evidence_text') or fields.get('evidence_text'), raw_text)
            if not code:
                return
            full, short, *_ = BROKERS[code]
            mention = fields.get('broker_raw') or (fields.get('quote_party_raw') if broker_label_id(fields.get('quote_party_raw')) else short)
            _register('broker_institution', '经纪商机构', {
                'entity_id': f'broker-{code}', 'primary_key': '', 'entity_type': 'institution',
                'entity_type_label': '机构', 'short_name': short, 'full_name': full, 'code': code,
                'matched_on': 'alias', 'matched_field_label': '经纪商名录', 'matched_value': mention,
                'match_stage': 'exact', 'match_stage_label': '精确', 'match_status': 'matched',
                'review_required': False, 'score': 1.0,
            }, mention)

        analysis = engine_out.get('message_analysis') or {}
        identity_only = domain == 'spot_bond' and analysis.get('primary_intent') == 'BOND_INFO'
        conflicting_party = domain == 'spot_bond' and any(
            issue.get('code') == 'DIALOG_PARTY_MISMATCH' for issue in engine_out.get('issues') or []
            if isinstance(issue, dict)
        )

        def _dedup_collateral_columns(col_list: list, item_list: list) -> tuple[list[dict], int]:
            """合并 collateral_results 与 message_items 中的押券记录，去除同 record_id 或同消息同券列表的重复项。"""
            mid_str = str(message.get('message_id') or '')

            def _col_sig(rec: dict) -> tuple:
                out_sig = []
                for b in rec.get('bond_items') or []:
                    if not isinstance(b, dict):
                        continue
                    d, s = bond_code_parts(b.get('bond_code'), b.get('market'))
                    nm = str(b.get('bond_name_raw') or b.get('bond_name') or '').strip()
                    out_sig.append((d, s, nm))
                return tuple(out_sig)

            deduped: list[dict] = []
            seen_rids: set[str] = set()
            seen_sigs: set[tuple[str, tuple]] = set()
            for c in col_list or []:
                if not isinstance(c, dict):
                    continue
                rid = str(c.get('record_id') or c.get('collateral_id') or '').strip()
                if rid:
                    if rid in seen_rids:
                        continue
                    seen_rids.add(rid)
                sig = _col_sig(c)
                if sig:
                    srcs = {str(sm) for sm in (c.get('source_message_ids') or ()) if sm}
                    if c.get('source_message_id'):
                        srcs.add(str(c['source_message_id']))
                    if not srcs and mid_str:
                        srcs.add(mid_str)
                    for sm in srcs:
                        seen_sigs.add((sm, sig))
                deduped.append(c)
            primary_count = len(deduped)
            for x in item_list or []:
                if not isinstance(x, dict) or not x.get('bond_items'):
                    continue
                rid = str(x.get('record_id') or x.get('collateral_id') or '').strip()
                if rid and rid in seen_rids:
                    continue
                sig = _col_sig(x)
                xmid = str(x.get('source_message_id') or mid_str)
                if sig and (xmid, sig) in seen_sigs:
                    continue
                if rid:
                    seen_rids.add(rid)
                if sig:
                    seen_sigs.add((xmid, sig))
                deduped.append(x)
            return deduped, primary_count

        # 0. 远端 ES 批量预热：将本轮待查的唯一债券与实体词条合并为 1~2 次 `/_msearch`，消除 30~50 券 N+1 串行 RTT
        if isinstance(self, EsFuzzyService) and self._can_use_remote_prefetch():
            prefetch_items: list[tuple[str, tuple[str, ...], int]] = []
            queued_bonds: set[tuple[str, str, str]] = set()

            def _queue_bond(fields: dict) -> None:
                if not isinstance(fields, dict):
                    return
                c = str(fields.get('bond_code') or '').strip()
                mk = str(fields.get('market') or '').strip()
                nm = str(fields.get('bond_name_raw') or fields.get('bond_name') or '').strip()
                digits, suffix = bond_code_parts(c, mk)
                ckey = (digits, suffix, nm)
                if (c, mk, nm) in bond_cache or ckey in bond_cache or ckey in queued_bonds:
                    return
                queued_bonds.add(ckey)
                q = bond_code_display(c, mk) or nm
                if q:
                    prefetch_items.append((q, ('bond',), 100))

            def _queue_slot(val: str, role: str) -> None:
                s = str(val or '').strip()
                if not s or len(s) < 2 or broker_label_id(s) or _is_non_entity_noise_span(s):
                    return
                if kind := slot_entity_type(role):
                    prefetch_items.append((s, (kind,), 20))

            if domain == 'money_market':
                cur_inqs_pre = engine_out.get('current_results') or []
                cur_ids_pre = {c.get('inquiry_id') for c in cur_inqs_pre if isinstance(c, dict)}
                state_inqs_pre = (engine_out.get('state') or {}).get('inquiries') or []
                hist_inqs_pre = [
                    x for x in state_inqs_pre
                    if isinstance(x, dict) and x.get('inquiry_id') not in cur_ids_pre and x.get('status') != 'cancelled'
                ]
                for inq in reversed(cur_inqs_pre):
                    if not isinstance(inq, dict) or inq.get('status') == 'cancelled':
                        continue
                    inf = inq.get('fields') or {}
                    _queue_slot(inf.get('our_account_raw'), 'our_account')
                    _queue_slot(counterparty_org_text(inf), 'counterparty_institution')
                for inq in reversed(hist_inqs_pre):
                    if inq.get('status') in ('confirmed', 'done', 'closed', 'rejected') and cur_inqs_pre:
                        continue
                    inf = inq.get('fields') or {}
                    _queue_slot(inf.get('our_account_raw'), 'our_account')
                    _queue_slot(counterparty_org_text(inf), 'counterparty_institution')
                cols_pre, _ = _dedup_collateral_columns(
                    engine_out.get('collateral_results') or [],
                    engine_out.get('message_items') or [],
                )
                for col in cols_pre:
                    _queue_slot(collateral_own_account(col, [*cur_inqs_pre, *hist_inqs_pre]), 'our_account')
                    for b in col.get('bond_items') or []:
                        _queue_bond(b)
            elif identity_only or conflicting_party:
                if not conflicting_party:
                    for bf in analysis.get('bond_mentions') or []:
                        _queue_bond(bf)
            else:
                for d in engine_out.get('deal_results') or []:
                    df = d.get('fields') or {}
                    _queue_bond(df)
                    _queue_slot(counterparty_org_text(df), 'counterparty_institution')
                    _queue_slot(df.get('our_account_raw'), 'our_account')
                inqs_pre = list(engine_out.get('current_results') or [])
                cur_ids_sp = {it.get('inquiry_id') for it in inqs_pre}
                inqs_pre.extend(it for it in (engine_out.get('final_results') or []) if it.get('inquiry_id') not in cur_ids_sp)
                for inq in inqs_pre:
                    inf = inq.get('fields') or inq
                    _queue_bond(inf)
                    _queue_slot(inf.get('our_account_raw'), 'our_account')
                for q in engine_out.get('quote_results') or []:
                    _queue_bond(q.get('fields') or {})

            if isinstance(explicit_reqs, list):
                for req_item in explicit_reqs:
                    if not isinstance(req_item, dict):
                        continue
                    rc = str(req_item.get('role') or 'text_mention').strip()
                    if slot_entity_type(rc) == 'bond':
                        p_code, p_mkt, p_name = _parse_explicit_bond_request(req_item)
                        _queue_bond({
                            'bond_code': p_code,
                            'market': p_mkt,
                            'bond_name': p_name,
                        })
                    else:
                        _queue_slot(req_item.get('raw_text'), rc)

            if len(prefetch_items) >= 2:
                self._prefetch_mentions_msearch(prefetch_items, deadline=deadline)

        if domain == 'money_market':
            cur_inqs = [c for c in (engine_out.get('current_results') or []) if isinstance(c, dict)]
            cur_ids = {c.get('inquiry_id') for c in cur_inqs}
            state_inqs = [x for x in ((engine_out.get('state') or {}).get('inquiries') or []) if isinstance(x, dict)]
            hist_inqs = [x for x in state_inqs if x.get('inquiry_id') not in cur_ids]
            collaterals = engine_out.get('collateral_results') or []
            msg_items = engine_out.get('message_items') or []
            for quote in engine_out.get('quote_results') or []:
                _register_broker(quote)

            # 1. 优先识别本轮当前询价账户，再按需补充未结案历史询价；对已终态且未变更的历史询价避免重复打 ES
            def _process_money_inquiry(inq: dict, *, is_historical: bool) -> None:
                status = inq.get('status')
                if status == 'cancelled':
                    return
                is_terminal_hist = is_historical and status in ('confirmed', 'done', 'closed', 'rejected')
                inf = inq.get('fields') or {}
                for raw_val, role_code, role_lbl in (
                    (inf.get('our_account_raw'), 'our_account', '本方产品/账户'),
                    (counterparty_org_text(inf), 'counterparty_institution', '对手机构'),
                ):
                    raw_val = str(raw_val or '').strip()
                    # 本轮已经有交易对象时，旧终态不能在本轮未命中时复活旧名或主键。
                    if is_terminal_hist and cur_inqs and raw_val not in raw_text:
                        continue
                    cached_only = is_terminal_hist and slots[role_code] is not None and raw_val not in raw_text
                    hit = _cached_slot_lookup(raw_val, role_code, cached_only=cached_only)
                    rec = _register(role_code, role_lbl, hit, raw_val)
                    if _is_unambiguous(rec) and slots[role_code] is None:
                        slots[role_code] = rec

            for inq in reversed(cur_inqs):
                _process_money_inquiry(inq, is_historical=False)
            for inq in reversed(hist_inqs):
                _process_money_inquiry(inq, is_historical=True)

            # 2. 识别验券 / 对券与质押债券清单中的每一只债券（即使仅输入纯数字代码如 1105001 或简称如 11工行01 也能自动补齐 ES 全称/简称/代码.市场）
            columns, primary_col_cnt = _dedup_collateral_columns(collaterals, msg_items)
            seen_non_primary_bonds: set[tuple[str, str, str]] = set()
            for index, col in enumerate(columns, 1):
                account = collateral_own_account(col, [*cur_inqs, *hist_inqs])
                if account and slots['our_account'] is None:
                    rec = _register('our_account', '本方产品/账户', _cached_slot_lookup(account, 'our_account'), account)
                    if _is_unambiguous(rec):
                        slots['our_account'] = rec

                mid = message.get('message_id')
                current = not col.get('source_message_id') or mid == col.get('source_message_id') or mid in (col.get('source_message_ids') or [])
                is_primary_col = index <= primary_col_cnt or not primary_col_cnt
                for number, b in enumerate(col.get('bond_items') or [], 1):
                    if not isinstance(b, dict):
                        continue
                    bd, bs = bond_code_parts(b.get('bond_code'), b.get('market'))
                    bnm = str(b.get('bond_name_raw') or b.get('bond_name') or '').strip()
                    b_sig = (bd, bs, bnm)
                    if not is_primary_col and b_sig in seen_non_primary_bonds:
                        continue
                    seen_non_primary_bonds.add(b_sig)
                    ref = f"{col.get('record_id') or 'collateral-' + str(index)}#{number}"
                    _register_bond(
                        b,
                        'collateral_bond',
                        '质押/验券债券',
                        ref if current and is_primary_col else '',
                        allow_existing_entity=(not current),
                    )
        elif identity_only or conflicting_party:
            # 本方转发只查当前行涉及的券，不能把历史询价的产品或本行价量当成新实体。
            if not conflicting_party:
                first_match = None
                for index, fields in enumerate(analysis.get('bond_mentions') or [], 1):
                    _register_bond(fields, 'mentioned_bond', '提及现券', f'bond-{index}')
                    if index == 1:
                        first_match = slots['focus_bond']
                slots['focus_bond'] = first_match
        else:
            # 经纪商使用六家固定名录，独立于交易对手、产品和一般机构召回。
            for index, d in enumerate(engine_out.get('deal_results') or [], 1):
                df = d.get('fields') or {}
                _register_bond(df, 'deal_bond', '成交现券', d.get('deal_id') or f'deal-{index}')
                _register_broker(d)
                for cp_fld, r_code, r_lbl in (
                    (counterparty_org_text(df), 'counterparty_institution', '成交对手机构'),
                    (df.get('our_account_raw'), 'our_account', '本方产品/账户'),
                ):
                    s_val = str(cp_fld or '').strip()
                    if s_val and not broker_label_id(s_val):
                        rec = _register(r_code, r_lbl, _cached_slot_lookup(s_val, r_code), s_val)
                        if _is_unambiguous(rec) and slots[r_code] is None:
                            slots[r_code] = rec

            inquiries = list(engine_out.get('current_results') or [])
            current_ids = {it.get('inquiry_id') for it in inquiries}
            inquiries.extend(it for it in engine_out.get('final_results') or [] if it.get('inquiry_id') not in current_ids)
            directed_targets = set(analysis.get('target_inquiry_ids') or ()) if analysis.get('quote_scope') == 'directed' else set()
            for index, inq in enumerate(reversed(inquiries), 1):
                inf = inq.get('fields') or inq
                qid = inf.get('counter_market_quote_id')
                linked = (len(directed_targets) == 1 and inq.get('inquiry_id') in directed_targets
                          and qid in (inq.get('related_quote_ids') or ())
                          and inf.get('counter_market_source_message_id') == message.get('message_id'))
                _register_bond(inf, 'inquiry_bond', '询价现券', inq.get('inquiry_id') or f'inquiry-{index}',
                               represented_quote=qid if linked else None)
                _register_broker(inq)
                our_acct = str(inf.get('our_account_raw') or '').strip()
                if our_acct:
                    rec = _register('our_account', '本方产品/账户', _cached_slot_lookup(our_acct, 'our_account'), our_acct)
                    if _is_unambiguous(rec) and slots['our_account'] is None:
                        slots['our_account'] = rec

            for index, q in enumerate(engine_out.get('quote_results') or [], 1):
                _register_bond(q.get('fields') or {}, 'quote_bond', '报价现券', q.get('quote_id') or f'sq-{index}')
                _register_broker(q)

        # 2.5 若工作流已直接产出定向裁剪的 entity_lookup_requests，按其显式 entity_types 补充核验（零重复查）
        if isinstance(explicit_reqs, list) and explicit_reqs:
            role_labels = {
                'our_account': '本方产品/账户',
                'counterparty_institution': '对手机构',
                'quote_bond': '报价现券',
                'inquiry_bond': '询价现券',
                'deal_bond': '成交现券',
                'collateral_bond': '质押/验券债券',
                'mentioned_bond': '提及现券',
            }
            for idx, req_item in enumerate(explicit_reqs):
                if not isinstance(req_item, dict):
                    continue
                role_c = str(req_item.get('role') or 'text_mention').strip()
                if slot_entity_type(role_c) == 'bond':
                    r_code, r_mkt, r_name = _parse_explicit_bond_request(req_item)
                    r_digits, r_suffix = bond_code_parts(r_code, r_mkt)
                    if (
                        (r_code, r_mkt, r_name) in registered_bond_keys
                        or (r_digits, r_suffix, r_name) in registered_bond_keys
                        or (not r_name and r_digits and (r_digits, r_suffix) in registered_bond_codes)
                    ):
                        continue
                    _register_bond(
                        {
                            'bond_code': r_code,
                            'market': r_mkt,
                            'bond_name': r_name,
                        },
                        role_c,
                        role_labels.get(role_c, '债券'),
                        str(req_item.get('ref') or f'req-bond-{idx}'),
                    )
                else:
                    r_txt = str(req_item.get('raw_text') or '').strip()
                    if r_txt and not broker_label_id(r_txt):
                        hit = _cached_slot_lookup(r_txt, role_c)
                        rec = _register(role_c, role_labels.get(role_c, '主数据实体'), hit, r_txt)
                        if _is_unambiguous(rec) and role_c in slots and slots[role_c] is None:
                            slots[role_c] = rec

        # 业务路径仅展示上面已按槽位查询的实体。全文搜索由独立的手工模糊匹配入口提供。
        by_category_counts = {t: 0 for t in ENABLED_ENTITY_TYPES}
        seen_unique_entities: set[str] = set()
        for r in recognitions:
            u_eid = r['entity_id'] or f"AMBIG:{r.get('entity_type')}:{r.get('raw_mention')}"
            if u_eid not in seen_unique_entities:
                seen_unique_entities.add(u_eid)
                et = r.get('entity_type')
                if et in by_category_counts:
                    by_category_counts[et] += 1

        return {
            'driver': 'es-http' if es_base else 'es-local-index',
            'es_index': getattr(self, 'es_index', ''),
            'count': len(recognitions),
            'counts_by_type': by_category_counts,
            'slots': slots,
            'bond_lookup': bond_lookup,
            'risk_flags': risk_flags,
            'es_warnings': es_warnings,
            'items': recognitions,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
        }
