"""Standalone fuzzy entity lookup against the bank Elasticsearch.

A caller names one or more entity types and a text. Each configured type is
queried on its own enabled fields. One surface form that hits two types stays
two results. Scores only rank candidates.
"""
import http.client
import json
import math
import os
import re
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request

from huaxia.entity_resolution import normalize_entity_code, normalize_entity_name, _critical_tokens
from huaxia.es_sync_fuzzy import (
    ATTACHED_SERIAL_IN_TEXT_RE,
    CONNECTOR_SPLIT_RE,
    DASH_CONNECTOR_RE,
    DECORATIVE_SYMBOL_RE,
    FOLLOWING_PRODUCT_MODIFIER_RE,
    HARD_PUNCT_BOUNDARY_RE,
    HORIZONTAL_SPACE_RE,
    INSTITUTION_GENEALOGY_ALIASES,
    LEADING_CLAUSE_ADVERB_RE,
    PURE_CONNECTOR_TOKEN_RE,
    PURE_TENOR_TOKEN_RE,
    ZERO_WIDTH_RE,
    _compatible_entity_tokens,
    _contract_org_prefixes,
    _extract_distinctive_cjk_runs,
    _extract_non_unit_brand_cjk,
    _is_boilerplate_for_entity_type,
    _length_diff_closeness,
    align_span_to_field,
    apply_contextual_nlp_disambiguation,
    decompose_institution_name,
    expand_institution_query_text,
    extract_financial_features,
    is_generic_boilerplate_span,
)
from runtime.feed import ContractError, api_token, endpoint, fetch_json, integer
from runtime.obs_log import log_debug, log_error, log_info, log_warn, preview_text, redact_url


TYPE_LABELS = {
    'institution': '机构',
    'bond': '债券',
    'plan': '资管计划',
    'product': '产品',
    'account': '账户',
    'trader': '交易员',
}
DEFAULT_ENABLED_TYPES = ('institution', 'bond', 'plan', 'product')
TYPE_INPUT = {code: code for code in TYPE_LABELS}
TYPE_INPUT.update({label: code for code, label in TYPE_LABELS.items()})
TYPE_INPUT.update({
    'org': 'institution',
    'asset_plan': 'plan',
    '资管': 'plan',
    'prod': 'product',
})
FIELD_INPUT = {
    'name': 'name', '全称': 'name',
    'alias': 'alias', '简称': 'alias', '别名': 'alias',
    'code': 'code', '代码': 'code',
}
MATCHED_FIELD_LABELS = {
    'name': '全称',
    'alias': '简称',
    'code': '代码',
}
CODE_KEYS = {
    'institution': ('institution_code', 'code'),
    'bond': ('bond_code', 'code'),
    'plan': ('plan_code', 'code'),
    'product': ('product_code', 'code'),
    'account': ('account_code', 'account_number', 'code'),
    'trader': ('trader_code', 'code'),
}
SOURCE_FIELDS = (
    'entity_id', 'entity_type', 'name', 'short_name', 'code', 'aliases', 'codes', 'version', 'reviewed',
    'metadata', 'status', 'active',
)
INACTIVE = {'inactive', 'deleted', 'disabled', 'retired'}
BOUNDARY = re.compile(r'[\s,，。！？、；：;:!?\n\r\t（）()【】\[\]〔〕〖〗「」『』《》<>“”"\'‘’/\\|★☆※◆●▲▪▫]+')
PAREN_SPAN_RE = re.compile(
    r'[A-Za-z0-9\u4e00-\u9fff_\-—–―−~～·•・]+(?:[（(【\[][A-Za-z0-9\u4e00-\u9fff_\-—–―~～·•・]{1,24}[)）】\]][A-Za-z0-9\u4e00-\u9fff_\-—–―−~～·•・]*)+'
)
CONNECTOR_RE = CONNECTOR_SPLIT_RE
COMPOSITE_CODE_TOKEN = re.compile(r'(?<![A-Za-z0-9._-])[A-Za-z0-9]{2,24}\.[A-Za-z]{2,6}(?![A-Za-z0-9])')
CODE_TOKEN = re.compile(r'(?<![A-Za-z0-9.])[A-Za-z0-9_-]{4,32}(?![A-Za-z0-9.])')
QUANTITY_UNIT_RE = re.compile(r'^\s*(?:(?:bp|BP|[kKwWeE])(?![A-Za-z0-9])|万|亿|元|块|%|天|日|个月|月|年|点|折|手|张)')
MONETARY_TOKEN_RE = re.compile(r'\d+(?:\.\d+)?\s*(?:万元|亿元|万|亿|(?:bp|BP|[kKwWeE])(?![A-Za-z0-9])|%)')
GENERIC_STOP_SPANS = {
    '公司', '有限', '股份', '集团', '银行', '证券', '信托', '基金', '理财', '保险', '资管', '资产', '管理',
    '有限公司', '股份公司', '有限责任公司', '股份有限公司', '管理有限公司', '理财有限责任公司', '基金管理有限公司',
    '计划', '产品', '债券', '机构', '代码', '简称', '全称', '资管计划', '资产管理计划', '集合资产管理计划',
    '单一资产管理计划', '理财产品', '可转换公司债券', '公司债券',
}
MAX_SPANS = 160
MAX_TEXT = 4000


class EsLookupError(Exception):
    """Fixed public code. The message must not carry a response body."""

    def __init__(self, code='ELASTICSEARCH_LOOKUP_FAILED'):
        super().__init__(code)


class EsCatalog:
    def __init__(self, opener, base, index, key, size, timeout, types):
        self.opener = opener
        self.base = base.rstrip('/')
        self.index = index
        self.key = key
        self.size = size
        self.timeout = timeout
        self.types = types

    def _request(self, url, payload=None, content_type='application/json'):
        if payload is None:
            data = None
        elif isinstance(payload, bytes):
            data = payload
        else:
            data = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        headers = {}
        if data is not None:
            headers['Content-Type'] = content_type
        if self.key:
            headers['Authorization'] = es_authorization(self.key)
        request = urllib.request.Request(url, data=data, headers=headers)
        try:
            return fetch_json(self.opener, request, self.timeout)
        except ContractError:
            raise EsLookupError('ELASTICSEARCH_RESPONSE_INVALID') from None
        except urllib.error.HTTPError as error:
            code = error.code if isinstance(error.code, int) and 100 <= error.code <= 599 else 0
            raise EsLookupError('ELASTICSEARCH_HTTP_' + str(code) if code else 'ELASTICSEARCH_LOOKUP_FAILED') from None
        except (urllib.error.URLError, OSError, http.client.HTTPException, TimeoutError):
            raise EsLookupError('ELASTICSEARCH_UNAVAILABLE') from None

    def ping(self):
        started = time.monotonic()
        body = self._request(self.base)
        number = ''
        if isinstance(body, dict):
            version = body.get('version')
            if isinstance(version, dict) and isinstance(version.get('number'), str):
                number = version['number']
        if not number.startswith('7.17.'):
            log_error(
                "ES",
                "es_version_unsupported",
                base_url=redact_url(self.base),
                index=self.index,
                version=number or "unknown",
            )
            raise EsLookupError('ELASTICSEARCH_VERSION_UNSUPPORTED')
        log_info(
            "ES",
            "es_ping_ok",
            base_url=redact_url(self.base),
            index=self.index,
            version=number,
            elapsed_ms=(time.monotonic() - started) * 1000,
        )

    def match(self, body, redis_client=None):
        started = time.monotonic()
        if not isinstance(body, dict):
            raise ContractError('MATCH_BODY_INVALID')
        requested = _requested_types(body.get('entity_types'), self.types)
        text = body.get('text')
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT or re.search(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', text):
            raise ContractError('MATCH_TEXT_INVALID')
        cache_query = {'entity_types': requested, 'text': text}
        if redis_client is not None:
            cached = redis_client.cache_get_es_match(self.index, cache_query)
            if isinstance(cached, dict) and cached.get('protocol') == 'huaxia.entity-fuzzy.v1':
                log_info(
                    "ES",
                    "es_match_from_redis_cache",
                    index=self.index,
                    types=requested,
                    matches=len(cached.get('matches', [])),
                    elapsed_ms=(time.monotonic() - started) * 1000,
                )
                return cached
        spans, truncated = candidate_spans(text)
        queries = [(span, entity_type) for span in spans for entity_type in requested]
        found = self._search(queries) if queries else []
        disambiguated = apply_contextual_nlp_disambiguation(text, found, requested)
        collapsed = _collapse(disambiguated, requested)
        response = {
            'protocol': 'huaxia.entity-fuzzy.v1',
            'enabled_types': list(self.types.keys()),
            'enabled_type_labels': [TYPE_LABELS[t] for t in self.types.keys()],
            'searched_types': requested,
            'searched_type_labels': [TYPE_LABELS[t] for t in requested],
            'matches': collapsed,
            'truncated': truncated,
            'score_semantics': 'ranking_only_not_probability',
        }
        if redis_client is not None:
            redis_client.cache_set_es_match(self.index, cache_query, response)
        top_preview = [
            f"{m['entity_type']}:{m['standard_name']}@{m['match_stage']}:{m['score']}"
            for m in collapsed[:5]
        ]
        log_info(
            "ES",
            "es_fuzzy_match_done",
            index=self.index,
            types=requested,
            text_len=len(text),
            text_preview=preview_text(text, 80),
            spans=len(spans),
            truncated=truncated,
            raw_hits=len(found),
            matches=len(collapsed),
            top_hits=top_preview if top_preview else None,
            elapsed_ms=(time.monotonic() - started) * 1000,
        )
        return response

    def _search(self, queries):
        # Exact name, alias and code are peers: any one hit is enough. Fuzzy runs only after that tier misses.
        exact_keys = []
        exact_bodies = []
        for span, entity_type in queries:
            body = _exact_query(span['text'], entity_type, self.types[entity_type], self.size)
            if body is None:
                continue
            exact_keys.append((span, entity_type))
            exact_bodies.append(body)
        found = []
        contains_keys = []
        contains_bodies = []
        fuzzy_keys = []
        fuzzy_bodies = []
        for key, row in zip(exact_keys, self._msearch(exact_bodies)):
            span, entity_type = key
            kinds = self.types[entity_type]
            hits = _hits(span, entity_type, kinds, row, 'exact')
            if hits:
                found.extend(hits)
            # A code that equals the token wins. Contains (LIKE '%code%') runs only when nothing equals it.
            if span.get('code_token') and 'code' in kinds and not any(item['matched_on'] == 'code' for item in hits):
                body = _code_contains_query(span['text'], entity_type, kinds, self.size)
                if body is not None:
                    contains_keys.append(key)
                    contains_bodies.append(body)
            if hits or span.get('code_token'):
                continue
            if entity_type in ('plan', 'product') and span.get('trailing_prod_mod'):
                qf_sp = extract_financial_features(span['text'], entity_type)
                if not qf_sp['serials'] and not qf_sp['tenors']:
                    continue
            fuzzy = _fuzzy_query(span['text'], entity_type, kinds, self.size)
            if fuzzy is not None:
                fuzzy_keys.append(key)
                fuzzy_bodies.append(fuzzy)
        for key, row in zip(contains_keys, self._msearch(contains_bodies)):
            span, entity_type = key
            hits = _hits(span, entity_type, self.types[entity_type], row, 'contains')
            equals = [item for item in hits if item['score'] >= 1]
            found.extend(equals or hits)
        for key, row in zip(fuzzy_keys, self._msearch(fuzzy_bodies)):
            span, entity_type = key
            found.extend(_hits(span, entity_type, self.types[entity_type], row, 'fuzzy'))
        return found

    def _msearch(self, bodies):
        if not bodies:
            return []
        started = time.monotonic()
        lines = []
        for body in bodies:
            lines.append(json.dumps({'index': self.index}, ensure_ascii=False))
            lines.append(json.dumps(body, ensure_ascii=False))
        payload = ('\n'.join(lines) + '\n').encode('utf-8')
        response = self._request(self.base + '/_msearch', payload, 'application/x-ndjson')
        rows = response.get('responses')
        if not isinstance(rows, list) or len(rows) != len(bodies):
            log_error("ES", "es_msearch_invalid_response", index=self.index, queries=len(bodies))
            raise EsLookupError('ELASTICSEARCH_RESPONSE_INVALID')
        log_debug(
            "ES",
            "es_msearch_batch_ok",
            index=self.index,
            queries=len(bodies),
            bytes=len(payload),
            elapsed_ms=(time.monotonic() - started) * 1000,
        )
        return rows


def load_es(opener):
    """Return a catalog when ES_BASE_URL is set. An empty value leaves the endpoint unavailable."""
    if not os.environ.get('ES_BASE_URL', '').strip():
        return None
    url = endpoint('ES_BASE_URL')
    parts = urllib.parse.urlsplit(url)
    if parts.path not in ('', '/') or parts.query:
        raise ContractError('ES_BASE_URL_INVALID')
    index = os.environ.get('ES_INDEX', '').strip()
    if not index:
        raise ContractError('ES_INDEX_REQUIRED')
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_.-]{0,254}', index):
        raise ContractError('ES_INDEX_INVALID')
    key = es_key_from_env()
    selection = os.environ.get('ES_ENTITY_TYPES')
    listed = ','.join(DEFAULT_ENABLED_TYPES) if selection is None else selection.strip()
    if not listed:
        raise ContractError('ES_ENTITY_TYPES_REQUIRED')
    types = {}
    for name in _csv(listed, TYPE_INPUT, 'ES_ENTITY_TYPES_INVALID'):
        if name in types:
            raise ContractError('ES_ENTITY_TYPES_INVALID')
        default_fields = 'name,alias' if selection is None and name == 'trader' else 'name,alias,code'
        raw = os.environ.get('ES_FIELDS_' + name.upper(), default_fields).strip() or default_fields
        types[name] = tuple(_csv(raw, FIELD_INPUT, 'ES_FIELDS_' + name.upper() + '_INVALID'))
    return EsCatalog(opener, url, index, key, integer('ES_RESULT_SIZE', 5, 1, 20),
                     integer('ES_TIMEOUT_SECONDS', 10, 1, 60), types)


def candidate_spans(text):
    spans = []
    located = {}
    truncated = False
    monetary_ranges = [(m.start(), m.end()) for m in MONETARY_TOKEN_RE.finditer(text)]
    attached_serial_ranges = [(m.start(), m.end()) for m in ATTACHED_SERIAL_IN_TEXT_RE.finditer(text)]

    def push(start, end, code_tok=False, is_ngram=False):
        nonlocal truncated
        while start < end and text[start].isspace():
            start += 1
        while end > start and text[end - 1].isspace():
            end -= 1
        if not 2 <= end - start <= 40:
            return True
        if is_ngram:
            if any(ms < end and start < me for ms, me in monetary_ranges):
                return True
            if start > 0 and text[start - 1].isascii() and text[start - 1].isalnum() and text[start].isascii() and text[start].isalnum():
                return True
            if end < len(text) and text[end - 1].isascii() and text[end - 1].isalnum() and text[end].isascii() and text[end].isalnum():
                return True
            if any(start < ser_s and max(start + 2, ser_s - 3) <= end < ser_e for ser_s, ser_e in attached_serial_ranges):
                return True
            if any(ser_s < start < ser_e for ser_s, ser_e in attached_serial_ranges):
                return True
        key = (start, end)
        if key in located:
            if code_tok:
                located[key]['code_token'] = True
            return True
        if len(spans) >= MAX_SPANS:
            truncated = True
            return False
        item = {
            'start': start,
            'end': end,
            'text': text[start:end],
            'trailing_prod_mod': bool(FOLLOWING_PRODUCT_MODIFIER_RE.match(text[end:end + 16])),
        }
        if code_tok:
            item['code_token'] = True
        spans.append(item)
        located[key] = item
        return True

    if len(text.strip()) <= 40 and DECORATIVE_SYMBOL_RE.search(text):
        s0, e0 = 0, len(text)
        while s0 < e0 and text[s0].isspace():
            s0 += 1
        while e0 > s0 and text[e0 - 1].isspace():
            e0 -= 1
        if 2 <= e0 - s0 <= 40:
            if not push(s0, e0):
                return spans, True

    # Priority 1: extract all COMPOSITE_CODE_TOKEN and CODE_TOKEN across the entire text first
    comp_ranges = []
    for cm in COMPOSITE_CODE_TOKEN.finditer(text):
        s, e = cm.start(), cm.end()
        comp_ranges.append((s, e))
        if not push(s, e, code_tok=True):
            return spans, True

    for match in CODE_TOKEN.finditer(text):
        s, e = match.start(), match.end()
        if any(cs <= s and e <= ce for cs, ce in comp_ranges):
            continue
        tok = text[s:e]
        if tok.isdigit() and QUANTITY_UNIT_RE.match(text[e:e + 6]):
            continue
        if not push(s, e, code_tok=True):
            return spans, True

    # Priority 1.5: bundle human space-tokenized financial entity phrases (e.g. "中粮 福临 广盈 7号")
    hard_clauses = []
    h_last = 0
    for h_mark in HARD_PUNCT_BOUNDARY_RE.finditer(text):
        if h_mark.start() > h_last:
            hard_clauses.append((h_last, h_mark.start()))
        h_last = h_mark.end()
    if h_last < len(text):
        hard_clauses.append((h_last, len(text)))

    for hc_s, hc_e in hard_clauses:
        hc_str = text[hc_s:hc_e]
        if not HORIZONTAL_SPACE_RE.search(hc_str):
            continue
        space_toks = []
        t_last = 0
        for sp_m in HORIZONTAL_SPACE_RE.finditer(hc_str):
            if sp_m.start() > t_last:
                space_toks.append((hc_s + t_last, hc_s + sp_m.start()))
            t_last = sp_m.end()
        if t_last < len(hc_str):
            space_toks.append((hc_s + t_last, hc_e))
        if len(space_toks) < 2:
            continue
        space_verb_stop = {'借', '出', '发', '押', '收', '买', '卖', '询', '报', '给'}
        valid_flags = [
            bool(text[ts:te].strip())
            and (te - ts) <= 20
            and text[ts:te].strip() not in space_verb_stop
            and not PURE_CONNECTOR_TOKEN_RE.match(text[ts:te].strip())
            and not re.match(r'^(?:借|出|押|收)\d', text[ts:te].strip())
            and not any(cs <= ts and te <= ce for cs, ce in comp_ranges)
            and not any(ms < te and ts < me for ms, me in monetary_ranges)
            and not PURE_TENOR_TOKEN_RE.match(text[ts:te].strip())
            and not CONNECTOR_RE.search(text[ts:te])
            for ts, te in space_toks
        ]
        bridge_flags = [
            bool(PURE_CONNECTOR_TOKEN_RE.match(text[ts:te].strip()))
            for ts, te in space_toks
        ]
        n_toks = len(space_toks)
        for cnt in range(min(8, n_toks), 1, -1):
            for i_s in range(0, n_toks - cnt + 1):
                i_e = i_s + cnt
                if not (valid_flags[i_s] and valid_flags[i_e - 1]):
                    continue
                if all(valid_flags[k] or bridge_flags[k] for k in range(i_s, i_e)):
                    cs_p, ce_p = space_toks[i_s][0], space_toks[i_e - 1][1]
                    if ce_p - cs_p <= 40 and re.search(r'[\u4e00-\u9fff]', text[cs_p:ce_p]):
                        if not push(cs_p, ce_p):
                            return spans, True

    # Priority 2: extract parenthesized entity phrases, all punctuation clauses, and CONNECTOR_RE sub-phrases
    def _push_paren_segment(seg_s, seg_e):
        if seg_e - seg_s < 2:
            return True
        if not push(seg_s, min(seg_e, seg_s + 40)):
            return False
        sub = text[seg_s:seg_e]
        first_open = next((idx for idx, ch in enumerate(sub) if ch in '(（【['), -1)
        ascii_lead = -1
        if first_open > 0 and not sub[0].isascii():
            for idx in range(1, first_open):
                if sub[idx].isascii() and sub[idx].isalnum():
                    ascii_lead = seg_s + idx
                    break
        if ascii_lead > seg_s:
            if not push(ascii_lead, min(seg_e, ascii_lead + 40)):
                return False
        for idx, ch in enumerate(sub):
            if ch in ')）】]':
                rp = seg_s + idx + 1
                if rp < seg_e:
                    if not push(seg_s, rp):
                        return False
                if ascii_lead > seg_s:
                    if not push(ascii_lead, rp):
                        return False
        return True

    for pm in PAREN_SPAN_RE.finditer(text):
        ps, pe = pm.start(), pm.end()
        if not _push_paren_segment(ps, pe):
            return spans, True
        p_clause = text[ps:pe]
        p_last = 0
        has_p_conn = False
        for conn in CONNECTOR_RE.finditer(p_clause):
            has_p_conn = True
            if conn.start() > p_last:
                if not _push_paren_segment(ps + p_last, ps + conn.start()):
                    return spans, True
            p_last = conn.end()
        if has_p_conn and p_last < len(p_clause):
            if not _push_paren_segment(ps + p_last, pe):
                return spans, True

    last = 0
    pieces = []
    for mark in BOUNDARY.finditer(text):
        if mark.start() > last:
            pieces.append((last, mark.start()))
        last = mark.end()
    if last < len(text):
        pieces.append((last, len(text)))

    def _push_with_trimmed_adverb(seg_s, seg_e):
        if not push(seg_s, min(seg_e, seg_s + 40)):
            return False
        m_adv = LEADING_CLAUSE_ADVERB_RE.match(text[seg_s:seg_e])
        if m_adv and seg_e - (seg_s + m_adv.end()) >= 2:
            adv_s = seg_s + m_adv.end()
            sub_segments.append((adv_s, seg_e))
            if not push(adv_s, min(seg_e, adv_s + 40)):
                return False
        return True

    sub_segments = []
    for start, end in pieces:
        if not push(start, min(end, start + 40)):
            return spans, True
        clause = text[start:end]
        c_last = 0
        has_conn = False
        for conn in CONNECTOR_RE.finditer(clause):
            has_conn = True
            if conn.start() > c_last:
                seg_s, seg_e = start + c_last, start + conn.start()
                sub_segments.append((seg_s, seg_e))
                if not _push_with_trimmed_adverb(seg_s, seg_e):
                    return spans, True
            c_last = conn.end()
        if has_conn and c_last < len(clause):
            seg_s, seg_e = start + c_last, end
            sub_segments.append((seg_s, seg_e))
            if not _push_with_trimmed_adverb(seg_s, seg_e):
                return spans, True
        elif not has_conn:
            sub_segments.append((start, end))
            m_adv0 = LEADING_CLAUSE_ADVERB_RE.match(clause)
            if m_adv0 and end - (start + m_adv0.end()) >= 2:
                adv_s0 = start + m_adv0.end()
                sub_segments.append((adv_s0, end))
                if not push(adv_s0, min(end, adv_s0 + 40)):
                    return spans, True

    # Priority 3: supplement n-gram sliding windows across sub-segments (longest windows first across clauses)
    for seg_s, seg_e in sub_segments:
        if seg_e - seg_s > 12:
            if not push(seg_s, min(seg_e, seg_s + 24), is_ngram=True):
                return spans, True

    for length in (12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2):
        for seg_s, seg_e in sub_segments:
            seg_len = seg_e - seg_s
            if length > seg_len:
                continue
            if seg_len > 12 and length == 11:
                continue
            for offset in range(seg_s, seg_e - length + 1):
                left, right = offset, offset + length
                if any(cs < right and left < ce and not (left <= cs and ce <= right) for cs, ce in comp_ranges):
                    continue
                if not push(left, right, is_ngram=True):
                    return spans, True
    return spans, truncated


def _requested_types(value, enabled):
    if value is None or value == '' or value in ('auto', 'all', '全部', ['auto'], ['all'], ['全部']):
        return list(enabled.keys())
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.lower() in ('auto', 'all') or stripped == '全部':
            return list(enabled.keys())
        value = [part.strip() for part in value.split(',') if part.strip()]
    if not isinstance(value, list) or not 1 <= len(value) <= len(TYPE_LABELS):
        raise ContractError('MATCH_TYPES_INVALID')
    requested = []
    for item in value:
        if not isinstance(item, str):
            raise ContractError('MATCH_TYPE_INVALID')
        name = TYPE_INPUT.get(item.strip()) or TYPE_INPUT.get(item.strip().lower())
        if name is None:
            raise ContractError('MATCH_TYPE_INVALID')
        if name not in enabled:
            raise ContractError('ENTITY_TYPE_NOT_ENABLED')
        if name not in requested:
            requested.append(name)
    return requested


def _csv(value, mapping, error):
    names = []
    for part in value.split(','):
        item = part.strip()
        if not item:
            continue
        name = mapping.get(item)
        if name is None or name in names:
            raise ContractError(error)
        names.append(name)
    if not names:
        raise ContractError(error)
    return names


def _type_filter(entity_type):
    return {'term': {'entity_type': entity_type}}


def _exact_query(text, entity_type, kinds, size):
    should = []
    nfkc = unicodedata.normalize('NFKC', text)
    raw_variants = [text, nfkc]
    if entity_type == 'institution':
        exp_t = expand_institution_query_text(text)
        if exp_t and exp_t != text:
            raw_variants.append(exp_t)
            exp_nodash = DASH_CONNECTOR_RE.sub('', re.sub(r'\s+', '', exp_t))
            if exp_nodash:
                raw_variants.append(exp_nodash)
    name_variants = list(dict.fromkeys(v for v in raw_variants if v))
    if 'name' in kinds:
        for nv in name_variants:
            should.append({'term': {'name.keyword': nv}})
    if 'alias' in kinds:
        for nv in name_variants:
            should.append({'term': {'aliases.keyword': nv}})
            should.append({'term': {'short_name': nv}})
    if 'code' in kinds:
        for cv in dict.fromkeys([text, text.upper(), text.lower(), nfkc, nfkc.upper(), nfkc.lower()]):
            should.append({'term': {'code': cv}})
            should.append({'term': {'codes': cv}})
            should.extend({'term': {f'metadata.{key}': cv}} for key in CODE_KEYS[entity_type])
    if not should:
        return None
    return _search_body(size, {'filter': [_type_filter(entity_type)], 'should': should, 'minimum_should_match': 1})


def _code_contains_query(text, entity_type, kinds, size):
    """Stored code LIKE '%text%'. The text itself must appear unchanged and contiguous."""
    if 'code' not in kinds:
        return None
    needle = normalize_entity_code(text)
    if len(needle) < 4:
        return None
    pattern = '*' + _wildcard_literal(needle) + '*'
    clause = {'value': pattern, 'case_insensitive': True}
    should = [{'wildcard': {'code': clause}}, {'wildcard': {'codes': clause}}]
    should.extend({'wildcard': {f'metadata.{key}': clause}} for key in CODE_KEYS[entity_type])
    return _search_body(size, {'filter': [_type_filter(entity_type)], 'should': should, 'minimum_should_match': 1})


def es_key_from_env():
    value = os.environ.get('ES_API_KEY', '').strip(' ')
    if not value:
        return None
    scheme, separator, token = value.partition(' ')
    if separator and scheme.lower() not in ('apikey', 'bearer', 'basic'):
        raise ContractError('ES_API_KEY_INVALID')
    api_token('ES_API_KEY', token if separator else value)
    return value


def es_authorization(key):
    """Elasticsearch 7.17 API keys use the ApiKey scheme. A value that already names a scheme is sent unchanged."""
    value = key.strip()
    if value.lower().startswith(('apikey ', 'bearer ', 'basic ')):
        return value
    return 'ApiKey ' + value


def _wildcard_literal(text):
    return ''.join('\\' + char if char in '*?\\' else char for char in text)


def _ocr_wildcards(text):
    """One substituted character, expressed with Elasticsearch 7.17 wildcard '?'. Leading regexp '.*' can exceed the 7.17 automaton limit."""
    if not 4 <= len(text) <= 16:
        return []
    chars = [_wildcard_literal(char) for char in text]
    patterns = []
    for index in range(len(chars)):
        patterns.append('*' + ''.join(chars[:index]) + '?' + ''.join(chars[index + 1:]) + '*')
    return patterns


def _fuzzy_query(text, entity_type, kinds, size):
    is_inst_expanded = False
    exp_text = ''
    if entity_type == 'institution':
        exp_text = expand_institution_query_text(text)
        is_inst_expanded = bool(exp_text and normalize_entity_name(exp_text) != normalize_entity_name(text))
    if not is_inst_expanded and (
        text.strip() in GENERIC_STOP_SPANS
        or normalize_entity_name(text) in GENERIC_STOP_SPANS
        or _is_boilerplate_for_entity_type(text, entity_type)
    ):
        return None
    fields = []
    should = []
    patterns = []
    nfkc = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', text))
    clean_nfkc = DECORATIVE_SYMBOL_RE.sub('', nfkc).strip()
    comp = re.sub(r'\s+', '', clean_nfkc or nfkc)
    no_dash = DASH_CONNECTOR_RE.sub('', comp)
    for cand in dict.fromkeys([text, nfkc, comp, no_dash]):
        if 2 <= len(cand) <= 32:
            sub_pat = '*' + _wildcard_literal(cand) + '*'
            if sub_pat not in patterns:
                patterns.append(sub_pat)
        for ocr_pat in _ocr_wildcards(cand):
            if ocr_pat not in patterns:
                patterns.append(ocr_pat)

    def _add_pat(p):
        if p and p not in patterns:
            patterns.append(p)

    if entity_type == 'institution':
        if is_inst_expanded:
            exp_comp = re.sub(r'\s+', '', exp_text)
            exp_nodash = DASH_CONNECTOR_RE.sub('', exp_comp)
            for ep_cand in dict.fromkeys([exp_comp, exp_nodash]):
                if 2 <= len(ep_cand) <= 48:
                    _add_pat(_wildcard_literal(ep_cand) + '*')
                    _add_pat('*' + _wildcard_literal(ep_cand) + '*')
        g_key = no_dash.casefold()
        if g_key in INSTITUTION_GENEALOGY_ALIASES:
            _, _, es_prefs = INSTITUTION_GENEALOGY_ALIASES[g_key]
            for ep in es_prefs:
                _add_pat(_wildcard_literal(ep) + '*')
                _add_pat('*' + _wildcard_literal(ep) + '*')
        else:
            qi = decompose_institution_name(exp_text or text)
            if qi['stem'] and len(qi['stem']) >= 2:
                st_lit = _wildcard_literal(qi['stem'])
                if qi.get('branch_core'):
                    br_lit = _wildcard_literal(qi['branch_core'])
                    _add_pat(f'*{st_lit}*{br_lit}*')
                elif qi['license'] == '资管':
                    _add_pat(f'*{st_lit}*资管*')
                    _add_pat(f'*{st_lit}*资产管理*')
                elif qi['license']:
                    _add_pat(f'*{st_lit}*{_wildcard_literal(qi["license"])}*')

    q_contracted = _contract_org_prefixes(no_dash)
    if q_contracted and q_contracted != no_dash and len(q_contracted) >= 4:
        c_runs = _extract_distinctive_cjk_runs(q_contracted)
        c_head2 = _wildcard_literal(q_contracted[:2])
        for cr in c_runs[-2:]:
            if cr != q_contracted[:2]:
                _add_pat(f'{c_head2}*{_wildcard_literal(cr)}*')
        _add_pat(_wildcard_literal(q_contracted) + '*')

    cn_small = {
        1: '一', 2: '二', 3: '三', 4: '四', 5: '五', 6: '六', 7: '七', 8: '八', 9: '九', 10: '十',
        11: '十一', 12: '十二', 13: '十三', 14: '十四', 15: '十五', 16: '十六', 17: '十七', 18: '十八', 19: '十九', 20: '二十',
    }
    qf = extract_financial_features(text, entity_type)
    cjk = _extract_non_unit_brand_cjk(text, qf)
    if len(cjk) >= 2:
        head2 = _wildcard_literal(''.join(cjk[:2]))
        head_full = _wildcard_literal(''.join(cjk[:4]))
        b_heads = list(dict.fromkeys([head2, head_full]))
        if qf['serials']:
            ser = qf['serials'][0]
            ser_toks = [ser]
            if ser.isdigit():
                iv = int(ser)
                if 1 <= iv <= 9:
                    ser_toks.append(f'{iv:02d}')
                if iv in cn_small:
                    ser_toks.append(cn_small[iv])
            for bh in b_heads:
                for st in dict.fromkeys(ser_toks):
                    st_lit = _wildcard_literal(st)
                    _add_pat(f'{bh}*{st_lit}*')
                    _add_pat(f'*{bh}*{st_lit}*')
            inst_filler = {'信', '托', '理', '财', '资', '管', '证', '券', '基', '金', '银', '行', '公', '司', '有', '限'}
            brand_tail = [ch for ch in cjk[2:] if ch not in inst_filler]
            for bch in brand_tail[:2]:
                for st in dict.fromkeys(ser_toks):
                    _add_pat(f'{head2}*{_wildcard_literal(bch)}*{_wildcard_literal(st)}*')
        if qf['tenors']:
            t_code = qf['tenors'][0]
            t_toks = []
            if '-' in t_code:
                m_rg = re.match(r'^(\d+-\d+)', t_code)
                if m_rg:
                    t_toks.append(m_rg.group(1))
            else:
                m_tn = re.match(r'^(\d+)([DMY])$', t_code)
                if m_tn:
                    iv = int(m_tn.group(1))
                    t_toks.append(str(iv))
                    if iv in cn_small:
                        t_toks.append(cn_small[iv])
                        if iv == 2:
                            t_toks.append('两')
                    if t_code == '6M':
                        t_toks.extend(['半年', '六个月'])
                    elif t_code == '2M':
                        t_toks.extend(['双月', '两个月'])
                    elif t_code == '1Y':
                        t_toks.extend(['一年', '12个月'])
                    elif t_code == '2Y':
                        t_toks.extend(['两年', '24个月'])
                    elif t_code == '14D':
                        t_toks.extend(['十四', '双周'])
                    elif t_code == '18M':
                        t_toks.append('十八')
                    elif t_code == '30D':
                        t_toks.append('三十')
            for bh in b_heads:
                for tn in list(dict.fromkeys(t_toks))[:4]:
                    _add_pat(f'*{bh}*{_wildcard_literal(tn)}*')
        if 3 <= len(cjk) <= 6:
            c_lits = [_wildcard_literal(ch) for ch in cjk]
            for idx_c in range(len(c_lits)):
                _add_pat('*' + ''.join(c_lits[:idx_c]) + '?' + ''.join(c_lits[idx_c + 1:]) + '*')
    if 'name' in kinds:
        fields.append('name^3')
        should.extend({'wildcard': {'name.keyword': {'value': pattern, 'case_insensitive': True}}} for pattern in patterns)
    if 'alias' in kinds:
        fields.append('aliases^2')
        for pattern in patterns:
            should.append({'wildcard': {'aliases.keyword': {'value': pattern, 'case_insensitive': True}}})
            should.append({'wildcard': {'short_name': {'value': pattern, 'case_insensitive': True}}})
    if not fields:
        return None
    should.insert(0, {
        'multi_match': {
            'query': text,
            'fields': fields,
            'type': 'best_fields',
            'fuzziness': 1 if len(text) <= 5 else 2,
            'prefix_length': 0,
            'max_expansions': 50,
            'lenient': True,
            'fuzzy_transpositions': True,
        }
    })
    return _search_body(max(size, 20), {
        'filter': [_type_filter(entity_type)],
        'should': should,
        'minimum_should_match': 1,
    })


def _search_body(size, clauses):
    return {
        'size': size,
        'track_total_hits': False,
        '_source': list(SOURCE_FIELDS),
        'query': {'bool': clauses},
    }


def _hits(span, entity_type, kinds, row, stage):
    if not isinstance(row, dict) or 'error' in row or row.get('timed_out') is True:
        raise EsLookupError('ELASTICSEARCH_RESPONSE_INVALID')
    shards = row.get('_shards')
    if isinstance(shards, dict) and isinstance(shards.get('failed'), int) and shards['failed'] > 0:
        raise EsLookupError('ELASTICSEARCH_PARTIAL_SHARDS')
    hits = row.get('hits')
    if not isinstance(hits, dict) or not isinstance(hits.get('hits'), list):
        raise EsLookupError('ELASTICSEARCH_RESPONSE_INVALID')
    found = []
    for hit in hits['hits']:
        item = _candidate(span, entity_type, kinds, hit, stage)
        if item is not None:
            found.append(item)
    return found


def _candidate(span, entity_type, kinds, hit, stage):
    if not isinstance(hit, dict) or not isinstance(hit.get('_source'), dict):
        return None
    source = hit['_source']
    if source.get('entity_type') != entity_type or not _active(source):
        return None
    entity_id = source.get('entity_id')
    name = source.get('name')
    if not isinstance(entity_id, str) or not entity_id.strip() or len(entity_id) > 128:
        return None
    if not isinstance(name, str) or not name.strip() or len(name) > 512:
        return None
    version = source.get('version', 0)
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        return None
    best = None
    for kind, label in _labels(source, entity_type, kinds):
        if stage == 'contains' and kind != 'code':
            continue
        if stage == 'fuzzy' and kind == 'code':
            continue
        score = _align(span['text'], label, kind, entity_type)
        if score is None:
            continue
        if stage == 'exact' and score < 1:
            continue
        if best is None or score > best[0]:
            best = (score, kind, label)
    if best is None:
        return None
    short_name = source.get('short_name') if isinstance(source.get('short_name'), str) else ''
    if not short_name and isinstance(source.get('aliases'), list) and source['aliases']:
        short_name = str(source['aliases'][0] or '').strip()
    if not short_name and isinstance(source.get('metadata'), dict):
        short_name = str(source['metadata'].get('short_name') or '').strip()

    primary_code = source.get('code') if isinstance(source.get('code'), str) else ''
    if not primary_code and isinstance(source.get('codes'), list) and source['codes']:
        primary_code = str(source['codes'][0] or '').strip()
    if not primary_code and isinstance(source.get('metadata'), dict):
        meta = source['metadata']
        for ck in CODE_KEYS[entity_type]:
            if isinstance(meta.get(ck), str) and meta[ck].strip():
                primary_code = meta[ck].strip()
                break

    eff_stage = 'exact' if best[0] >= 1.0 else stage
    item = {
        'entity_type': entity_type,
        'entity_type_label': TYPE_LABELS[entity_type],
        'matched_category': TYPE_LABELS[entity_type],
        'text': span['text'],
        'start': span['start'],
        'end': span['end'],
        'entity_id': entity_id,
        'full_name': name,
        'short_name': short_name,
        'code': primary_code,
        'standard_name': name,
        'entity_version': version,
        'matched_on': best[1],
        'matched_field_label': MATCHED_FIELD_LABELS[best[1]],
        'matched_value': best[2],
        'match_stage': eff_stage,
        'score': best[0],
    }
    es_score = hit.get('_score')
    if (isinstance(es_score, (int, float)) and not isinstance(es_score, bool) and math.isfinite(es_score)
            and 0 <= es_score <= 1_000_000):
        item['es_score'] = round(float(es_score), 6)
    return item


def _active(source):
    metadata = source.get('metadata', {})
    if not isinstance(metadata, dict) or source.get('reviewed') is not True:
        return False
    if source.get('active', True) is not True or metadata.get('active', True) is not True:
        return False
    return source.get('status', 'active') not in INACTIVE


def _labels(source, entity_type, kinds):
    labels = []
    if 'name' in kinds:
        labels.append(('name', source.get('name')))
    if 'alias' in kinds:
        if isinstance(source.get('short_name'), str):
            labels.append(('alias', source.get('short_name')))
        if isinstance(source.get('aliases'), list):
            labels.extend(('alias', item) for item in source['aliases'])
    if 'code' in kinds:
        if isinstance(source.get('code'), str):
            labels.append(('code', source.get('code')))
        metadata = source.get('metadata') if isinstance(source.get('metadata'), dict) else {}
        labels.extend(('code', metadata.get(key)) for key in CODE_KEYS[entity_type])
        if isinstance(source.get('codes'), list):
            labels.extend(('code', item) for item in source['codes'])
    return [(kind, label) for kind, label in labels if isinstance(label, str) and label.strip()]


def _align(span, label, kind, entity_type):
    if kind == 'code':
        left = normalize_entity_code(span).casefold()
        right = normalize_entity_code(label).casefold()
        if not left or not right or left not in right:
            return None
        if left == right:
            return 1.0
        return round(_length_diff_closeness(len(left), len(right)), 6)
    return align_span_to_field(span, label, kind, entity_type)


def _typo_distance(left, right):
    """OCR budget: one wrong character up to 5, two after that. Four or more characters may sit inside a longer name."""
    budget = 1 if len(left) <= 5 else 2
    found = _edit_within(left, right, budget)
    if found is not None:
        return found
    if len(left) < 4 or len(right) <= len(left):
        return None
    best = None
    for size in range(max(4, len(left) - budget), len(left) + budget + 1):
        if size > len(right):
            continue
        for start in range(0, len(right) - size + 1):
            found = _edit_within(left, right[start:start + size], budget)
            if found is None:
                continue
            if best is None or found < best:
                best = found
            if best == 0:
                return 0
    return best


def _edit_within(left, right, limit):
    if abs(len(left) - len(right)) > limit:
        return None
    previous = list(range(len(right) + 1))
    two_back = previous
    for index, char in enumerate(left, 1):
        current = [index]
        row_best = index
        for column, other in enumerate(right, 1):
            value = min(current[-1] + 1, previous[column] + 1, previous[column - 1] + (char != other))
            if index > 1 and column > 1 and char == right[column - 2] and left[index - 2] == other:
                value = min(value, two_back[column - 2] + 1)
            current.append(value)
            if value < row_best:
                row_best = value
        if row_best > limit:
            return None
        two_back = previous
        previous = current
    distance = previous[-1]
    return distance if distance <= limit else None


def _compatible(span, label, entity_type):
    return _compatible_entity_tokens(span, label, entity_type)


def _overlap(left, right):
    return left['start'] < right['end'] and right['start'] < left['end']


def _better(new, old):
    new_len = new['end'] - new['start']
    old_len = old['end'] - old['start']
    if new['start'] <= old['start'] and old['end'] <= new['end'] and new_len > old_len and new['score'] >= 0.84 and old['score'] < 1.0:
        return True
    if old['start'] <= new['start'] and new['end'] <= old['end'] and old_len > new_len and old['score'] >= 0.84 and new['score'] < 1.0:
        return False
    return (new['score'], new_len, -new['start']) > (
        old['score'], old_len, -old['start'])


def _collapse(found, requested):
    order = {name: index for index, name in enumerate(requested)}
    kept = []
    for item in sorted(found, key=lambda row: (-row['score'], -(row['end'] - row['start']), row['start'])):
        overlapping_idxs = [
            index
            for index, old in enumerate(kept)
            if old['entity_type'] == item['entity_type'] and old['entity_id'] == item['entity_id'] and _overlap(old, item)
        ]
        if not overlapping_idxs:
            kept.append(item)
        elif all(_better(item, kept[idx]) for idx in overlapping_idxs):
            kept[overlapping_idxs[0]] = item
            for idx in reversed(overlapping_idxs[1:]):
                del kept[idx]
    strong_covers = [item for item in kept if item['score'] >= 0.80]
    best_by_span_and_type = {}
    best_prod_plan_by_span = {}
    for item in kept:
        if item.get('matched_on') == 'code':
            continue
        k_st = (item['start'], item['end'], item['entity_type'])
        if item['score'] > best_by_span_and_type.get(k_st, 0.0):
            best_by_span_and_type[k_st] = item['score']
        if item['entity_type'] in ('plan', 'product'):
            k_sp = (item['start'], item['end'])
            if item['score'] > best_prod_plan_by_span.get(k_sp, 0.0):
                best_prod_plan_by_span[k_sp] = item['score']

    cleaned = []
    for item in kept:
        item_len = item['end'] - item['start']
        is_code_hit = item.get('matched_on') == 'code'
        suppressed = False
        if not is_code_hit:
            top_same = best_by_span_and_type.get((item['start'], item['end'], item['entity_type']), 0.0)
            if top_same >= 0.93 and item['score'] <= top_same - 0.035:
                suppressed = True
            elif top_same >= 0.84 and item['score'] <= 0.83 and item['score'] <= top_same - 0.02:
                suppressed = True
            elif top_same >= 0.86 and item['score'] <= top_same - 0.05:
                suppressed = True

            if not suppressed and item['entity_type'] in ('plan', 'product'):
                top_pp = best_prod_plan_by_span.get((item['start'], item['end']), 0.0)
                if top_pp >= 0.93 and item['score'] <= top_pp - 0.045:
                    suppressed = True
                elif top_pp >= 0.86 and item['score'] <= 0.83:
                    suppressed = True
                elif (
                    item['score'] <= 0.75
                    and best_by_span_and_type.get((item['start'], item['end'], 'institution'), 0.0) >= 0.90
                ):
                    suppressed = True

            if not suppressed:
                for cov in strong_covers:
                    if cov is item:
                        continue
                    cov_len = cov['end'] - cov['start']
                    if cov['start'] <= item['start'] and item['end'] <= cov['end'] and cov_len > item_len:
                        if item['score'] < 1.0:
                            suppressed = True
                            break
                        if cov['score'] >= 0.92 or (
                            cov['entity_type'] in ('institution', 'plan', 'product', 'bond')
                            and item['entity_type'] == 'institution'
                            and cov['score'] >= 0.80
                        ):
                            suppressed = True
                            break
        if not suppressed:
            cleaned.append(item)
    cleaned.sort(
        key=lambda row: (
            row['start'],
            -(row['end'] - row['start']),
            -row['score'],
            order[row['entity_type']],
            row['entity_id'],
        )
    )
    return cleaned
