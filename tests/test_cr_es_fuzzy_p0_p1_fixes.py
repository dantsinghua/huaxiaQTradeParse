"""Code Review C 域（ES 模糊匹配与实体识别）P0（4项）+ P1（7项）+ P2-C3 全覆盖回归测试。

覆盖本地内存索引 + 增强型 Mock 远程 Elasticsearch 7.17（支持 term/wildcard boost、bool must/must_not、
name.gram BM25 字段长度归一化及大集群窗口截断）双模式对照验证。
"""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.parse

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia import es_sync_fuzzy as fz  # noqa: E402
from huaxia.entity_resolution import classify_message_entities  # noqa: E402
from huaxia.es_fuzzy.features import _cn_numeral_to_int_str  # noqa: E402
from huaxia.es_fuzzy.tokenizer import (  # noqa: E402
    _is_boilerplate_for_entity_type,
    is_generic_boilerplate_span,
)
from huaxia.es_sync_fuzzy import (  # noqa: E402
    EsFuzzyService,
    align_span_to_field,
    collapse_fuzzy_hits,
    expand_institution_query_text,
    valid_es_index_name,
)
from huaxia.fuzzy_errors import EsResponseError, MatchDeadline  # noqa: E402
from huaxia.master_db_source import MasterDataDbSource  # noqa: E402
from huaxia.workflow_candidates import _is_bond_short_name, _query_spans  # noqa: E402


def _wildcard_to_regex(pattern: str) -> re.Pattern[str]:
    out = ['^']
    i = 0
    while i < len(pattern):
        ch = pattern[i]
        if ch == '\\' and i + 1 < len(pattern):
            out.append(re.escape(pattern[i + 1]))
            i += 2
            continue
        if ch == '*':
            out.append('.*')
        elif ch == '?':
            out.append('.')
        else:
            out.append(re.escape(ch))
        i += 1
    out.append('$')
    return re.compile(''.join(out), re.IGNORECASE | re.DOTALL)


def _cjk_grams(text: str) -> set[str]:
    s = re.sub(r'\s+', '', text.lower())
    if not s:
        return set()
    grams = set(s)
    for i in range(len(s) - 1):
        grams.add(s[i : i + 2])
    return grams


def _doc_field_values(doc: dict, field: str, *, lowercase: bool = False) -> list[str]:
    base = field.split('.', 1)[0] if '.' in field and not field.startswith('metadata.') else field
    if base.startswith('metadata.'):
        val = (doc.get('metadata') or {}).get(base.split('.', 1)[1])
    else:
        val = doc.get(base)
    vals: list[str] = []
    if isinstance(val, str) and val:
        vals.append(val)
    elif isinstance(val, list):
        vals.extend(v for v in val if isinstance(v, str) and v)
    return [v.lower() for v in vals] if lowercase else vals


def _score_clause(doc: dict, clause: dict, *, has_grams: bool) -> float:
    if 'exists' in clause:
        field = clause['exists'].get('field', '')
        if field == 'name.gram' and has_grams:
            return 1.0
        return 0.0
    if 'term' in clause:
        fk, spec = next(iter(clause['term'].items()))
        if isinstance(spec, dict):
            fv = spec.get('value')
            boost = float(spec.get('boost', 1.0))
        else:
            fv = spec
            boost = 1.0
        if fk in ('entity_type', 'active', 'reviewed'):
            return boost if doc.get(fk) == fv else 0.0
        return boost if fv in _doc_field_values(doc, fk, lowercase=False) else 0.0
    if 'terms' in clause:
        fk, vals = next(iter(clause['terms'].items()))
        return 1.0 if doc.get(fk) in (vals or ()) else 0.0
    if 'wildcard' in clause:
        fk, spec = next(iter(clause['wildcard'].items()))
        if isinstance(spec, dict):
            pat = spec.get('value', '')
            boost = float(spec.get('boost', 1.0))
        else:
            pat = str(spec)
            boost = 1.0
        rx = _wildcard_to_regex(pat)
        for v in _doc_field_values(doc, fk, lowercase=False):
            if rx.match(v):
                return boost
        return 0.0
    if 'match_phrase' in clause:
        fk, val = next(iter(clause['match_phrase'].items()))
        if fk.endswith('.gram') and not has_grams:
            return 0.0
        needle = str(val or '').lower()
        for v in _doc_field_values(doc, fk, lowercase=True):
            if needle and needle in v:
                return 1.0
        return 0.0
    if 'multi_match' in clause:
        mm = clause['multi_match']
        q_str = str(mm.get('query') or '').lower()
        fields = mm.get('fields') or []
        best = 0.0
        is_gram_q = any('.gram' in f for f in fields)
        if is_gram_q:
            if not has_grams:
                return 0.0
            q_grams = _cjk_grams(q_str)
            if not q_grams:
                return 0.0
            op = mm.get('operator')
            msm = str(mm.get('minimum_should_match') or '')
            if op == 'and':
                need = len(q_grams)
            elif msm.endswith('%'):
                pct = float(msm[:-1]) / 100.0
                need = max(1, int(math.floor(len(q_grams) * pct)))
            else:
                need = 1
            for fspec in fields:
                fname = fspec.split('^', 1)[0]
                for v in _doc_field_values(doc, fname, lowercase=True):
                    d_grams = _cjk_grams(v)
                    overlap = len(q_grams & d_grams)
                    if overlap >= need:
                        # 模拟 BM25 字段长度归一化：相同命中数下，更短名称得分严格更高
                        bm25_sc = overlap * (1.0 / (0.5 + 0.08 * max(len(v), 1)))
                        if bm25_sc > best:
                            best = bm25_sc
            return best * float(mm.get('boost', 1.0))
        fuzz = int(mm.get('fuzziness') or 0)
        for fspec in fields:
            parts = fspec.split('^', 1)
            fname = parts[0]
            fboost = float(parts[1]) if len(parts) > 1 else 1.0
            for v in _doc_field_values(doc, fname, lowercase=True):
                dist = fz._edit_within(q_str, v, fuzz)
                if dist is not None:
                    sc = fboost * (1.0 / (1.0 + dist))
                    if sc > best:
                        best = sc
        return best
    if 'bool' in clause:
        bc = clause['bool']
        boost = float(bc.get('boost', 1.0))
        for flt in bc.get('filter') or []:
            if _score_clause(doc, flt, has_grams=has_grams) <= 0.0:
                return 0.0
        for mn in bc.get('must_not') or []:
            if _score_clause(doc, mn, has_grams=has_grams) > 0.0:
                return 0.0
        total = 0.0
        for mst in bc.get('must') or []:
            ms = _score_clause(doc, mst, has_grams=has_grams)
            if ms <= 0.0:
                return 0.0
            total += ms
        shoulds = bc.get('should') or []
        if shoulds:
            min_sm = int(bc.get('minimum_should_match', 0))
            if min_sm == 0 and not (bc.get('must') or bc.get('filter')):
                min_sm = 1
            matched_cnt = 0
            for sh in shoulds:
                ss = _score_clause(doc, sh, has_grams=has_grams)
                if ss > 0.0:
                    matched_cnt += 1
                    total += ss
            if matched_cnt < min_sm:
                return 0.0
        elif total == 0.0:
            total = 1.0
        return total * boost
    return 0.0


class _BoostAwareEs717SimState:
    """支持 boost / BM25 长度归一化 / bool 嵌套 / name.gram 开关 / 窗口截断的模拟 ES 7.17。"""

    def __init__(self, *, has_grams: bool = True) -> None:
        self.lock = threading.Lock()
        self.has_grams = has_grams
        self.indices: dict[str, dict[str, dict]] = {}
        self.msearch_queries: list[tuple[str, dict]] = []
        self.bulk_indices: list[str] = []
        self.bulk_call_count = 0
        self.msearch_call_count = 0
        self.msearch_delay_s = 0.0

    def eval_query(self, index_name: str, qbody: dict) -> list[dict]:
        query = qbody.get('query') or {}
        size = int(qbody.get('size', 10))
        bc = query.get('bool') or {}
        # 处理 hx_gram 探测
        for flt in bc.get('filter') or []:
            ex = flt.get('exists')
            if isinstance(ex, dict) and ex.get('field') == 'name.gram':
                if self.has_grams:
                    return [{'_score': 1.0, 'matched_queries': [ex.get('_name', 'hx_gram')]}]
                return []
        docs = list((self.indices.get(index_name) or {}).values())
        scored: list[tuple[float, int, dict]] = []
        for idx, doc in enumerate(docs):
            sc = _score_clause(doc, query, has_grams=self.has_grams)
            if sc > 0.0:
                scored.append((sc, idx, doc))
        scored.sort(key=lambda item: (-item[0], item[1]))
        return [{'_score': round(sc, 6), '_source': doc} for sc, _, doc in scored[:size]]


def _start_boost_aware_es_server(state: _BoostAwareEs717SimState) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def _reply_json(self, status: int, body: dict) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_HEAD(self):
            idx = urllib.parse.urlsplit(self.path).path.strip('/')
            with state.lock:
                exists = idx in state.indices
            self.send_response(200 if exists else 404)
            self.end_headers()

        def do_GET(self):
            path = urllib.parse.urlsplit(self.path).path
            if path in ('', '/'):
                return self._reply_json(200, {'version': {'number': '7.17.18'}})
            if path.endswith('/_mapping'):
                idx = path.strip('/').split('/', 1)[0]
                with state.lock:
                    if idx in state.indices:
                        return self._reply_json(200, {idx: {'mappings': {'properties': {
                            'name': {'type': 'text', 'fields': {'keyword': {'type': 'keyword'}, 'gram': {'type': 'text'}}},
                            'short_name': {'type': 'keyword'},
                            'aliases': {'type': 'text', 'fields': {'keyword': {'type': 'keyword'}, 'gram': {'type': 'text'}}},
                        }}}})
                return self._reply_json(404, {'error': 'index_not_found'})
            return self._reply_json(404, {'error': 'not_found'})

        def do_PUT(self):
            idx = urllib.parse.urlsplit(self.path).path.strip('/')
            with state.lock:
                state.indices.setdefault(idx, {})
            return self._reply_json(200, {'acknowledged': True, 'index': idx})

        def do_POST(self):
            path = urllib.parse.urlsplit(self.path).path
            length = int(self.headers.get('Content-Length') or '0')
            raw = self.rfile.read(length) if length > 0 else b''
            if path.endswith('/_refresh'):
                return self._reply_json(200, {'_shards': {'total': 1, 'successful': 1, 'failed': 0}})
            if path == '/_bulk':
                lines = raw.decode('utf-8').splitlines()
                items_resp = []
                with state.lock:
                    state.bulk_call_count += 1
                    i = 0
                    while i < len(lines):
                        meta = json.loads(lines[i])
                        if 'index' in meta:
                            info = meta['index']
                            doc = json.loads(lines[i + 1])
                            state.indices.setdefault(info['_index'], {})[info['_id']] = doc
                            state.bulk_indices.append(info['_index'])
                            items_resp.append({'index': {'_id': info['_id'], 'status': 201}})
                            i += 2
                        elif 'delete' in meta:
                            info = meta['delete']
                            state.indices.setdefault(info['_index'], {}).pop(info['_id'], None)
                            items_resp.append({'delete': {'_id': info['_id'], 'status': 200}})
                            i += 1
                        else:
                            i += 1
                return self._reply_json(200, {'took': 1, 'errors': False, 'items': items_resp})
            if path == '/_msearch':
                delay = state.msearch_delay_s
                if delay > 0:
                    time.sleep(delay)
                lines = raw.decode('utf-8').splitlines()
                responses = []
                with state.lock:
                    state.msearch_call_count += 1
                    for idx in range(0, len(lines), 2):
                        hdr = json.loads(lines[idx])
                        qbody = json.loads(lines[idx + 1])
                        target_idx = hdr.get('index', '')
                        state.msearch_queries.append((target_idx, qbody))
                        hits = state.eval_query(target_idx, qbody)
                        responses.append({
                            'took': 1,
                            'timed_out': False,
                            '_shards': {'total': 1, 'successful': 1, 'failed': 0},
                            'hits': {'hits': hits},
                        })
                return self._reply_json(200, {'responses': responses})
            return self._reply_json(404, {'error': 'unknown_endpoint'})

    srv = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    host, port = srv.server_address
    return srv, f'http://{host}:{port}'


class CrEsFuzzyP0P1FixesTests(unittest.TestCase):
    def _make_dual_services(
        self,
        payload: list[dict],
        *,
        es_index: str = 'hx_cr_ut',
        has_grams: bool = True,
    ) -> tuple[EsFuzzyService, EsFuzzyService, _BoostAwareEs717SimState]:
        local_srv = EsFuzzyService(es_index=es_index)
        local_srv.sync_files_payload(payload, push_remote=False)

        sim = _BoostAwareEs717SimState(has_grams=has_grams)
        http_srv, es_url = _start_boost_aware_es_server(sim)
        self.addCleanup(http_srv.server_close)
        self.addCleanup(http_srv.shutdown)

        remote_srv = EsFuzzyService(es_base_url=es_url, es_index=es_index)
        self.addCleanup(remote_srv.close)
        remote_srv.sync_files_payload(payload, push_remote=True)
        return local_srv, remote_srv, sim

    # ------------------------------------------------------------------
    # P0-C1: 不限定 entity_type 远程保留机构展开模糊召回 + 跨类型不互杀
    # ------------------------------------------------------------------
    def test_p0_c1_unrestricted_remote_expands_institution_and_cross_type_dominance(self) -> None:
        # 场景 A：bond 精确命中(1.0) 且 institution 需经展开串模糊召回（约 0.90），不限定 entity_types 时两者均须命中且本地/远程一致
        payload_a = [
            {
                'filename': 'hx_yingmi_bond_es_sync_20261225.txt',
                'content': '2020年中国工商银行股份有限公司无固定期限资本债券(第一期)(债券通),20工行永续01BC,2028011,IB\n',
            },
            {
                'filename': 'hx_yingmi_org_es_sync_20261225.txt',
                'content': '20中国工商银行股份有限公司永续债01BC,20中国工商银行股份有限公司永续债01BC,ORG_20ICBC_FUZZY\n',
            },
        ]
        for has_grams in (True, False):
            with self.subTest(case='bond_exact_inst_fuzzy', has_grams=has_grams):
                local_srv, remote_srv, sim = self._make_dual_services(
                    payload_a,
                    es_index=f'hx_p0c1_a_{int(has_grams)}',
                    has_grams=has_grams,
                )
                sim.msearch_queries.clear()
                loc_res = local_srv.fuzzy_match({'text': '20工行永续01BC'})
                rem_res = remote_srv.fuzzy_match({'text': '20工行永续01BC'})
                loc_pairs = {(m['entity_type'], m['code']) for m in loc_res['matches']}
                rem_pairs = {(m['entity_type'], m['code']) for m in rem_res['matches']}
                expected = {('bond', '2028011.IB'), ('institution', 'ORG_20ICBC_FUZZY')}
                self.assertEqual(loc_pairs, expected)
                self.assertEqual(rem_pairs, expected)
                dumped = json.dumps([q for _, q in sim.msearch_queries], ensure_ascii=False)
                self.assertIn('20中国工商银行股份有限公司永续01BC', dumped)

                # 限定 bond 时绝不触发机构展开
                fz.align_span_to_field.cache_clear()
                sim.msearch_queries.clear()
                with patch('huaxia.es_sync_fuzzy.expand_institution_query_text', wraps=expand_institution_query_text) as spy:
                    bond_only = remote_srv.fuzzy_match({'text': '20工行永续01BC', 'entity_types': ['bond']})
                    self.assertEqual(spy.call_count, 0)
                    self.assertEqual([(m['entity_type'], m['code']) for m in bond_only['matches']], [('bond', '2028011.IB')])

        # 场景 B：反向验证 —— institution 精确命中(1.0) 不得砍掉同区间合法模糊 bond（约 0.90）
        payload_b = [
            {
                'filename': 'hx_yingmi_bond_es_sync_20261225.txt',
                'content': '2020年中国工商银行股份有限公司无固定期限资本债券(第一期)(债券通),20工行永续债01BC,2028011,IB\n',
            },
            {
                'filename': 'hx_yingmi_org_es_sync_20261225.txt',
                'content': '20中国工商银行股份有限公司永续01BC,20中国工商银行股份有限公司永续01BC,ORG_20ICBC_EXACT\n',
            },
        ]
        local_b, remote_b, _ = self._make_dual_services(payload_b, es_index='hx_p0c1_b')
        for label, srv in (('local', local_b), ('remote', remote_b)):
            with self.subTest(case='inst_exact_bond_fuzzy', engine=label):
                res = srv.fuzzy_match({'text': '20工行永续01BC'})
                got = {(m['entity_type'], m['code']) for m in res['matches']}
                self.assertEqual(got, {('institution', 'ORG_20ICBC_EXACT'), ('bond', '2028011.IB')})

        # 场景 C：bond 仅在 Pass 2 模糊命中，Pass 3 仍须为 institution 独立完成展开串模糊召回，且不破坏 Pass 2 路由首选契约
        payload_c = [
            {
                'filename': 'hx_yingmi_bond_es_sync_20261225.txt',
                'content': '2020年中国工商银行股份有限公司无固定期限资本债券(第一期)(债券通),20工行永续债01BC,2028011,IB\n',
            },
            {
                'filename': 'hx_yingmi_org_es_sync_20261225.txt',
                'content': '20中国工商银行股份有限公司永续债01BC,20中国工商银行股份有限公司永续债01BC,ORG_20ICBC_P3\n',
            },
        ]
        local_c, remote_c, _ = self._make_dual_services(payload_c, es_index='hx_p0c1_c')
        for label, srv in (('local', local_c), ('remote', remote_c)):
            with self.subTest(case='bond_pass2_inst_pass3', engine=label):
                res = srv.fuzzy_match({'text': '20工行永续01BC'})
                got = {(m['entity_type'], m['code']) for m in res['matches']}
                self.assertEqual(got, {('institution', 'ORG_20ICBC_P3'), ('bond', '2028011.IB')})

    # ------------------------------------------------------------------
    # P0-C2: 子公司防错插 + 停用词不反向封杀 + 10/10 中行/中金/上海银行/北京银行双模式
    # ------------------------------------------------------------------
    def test_p0_c2_subsidiary_protection_and_boilerplate_and_ten_org_branches(self) -> None:
        # 1) 全简称子公司/品牌词防错插股份有限公司/有限责任公司
        protected_cases = [
            '交银理财施罗德',
            '中银保险',
            '中金基金',
            '国泰君安证券资产管理有限公司',
            '海通证券资产管理有限公司',
            '中信证券投资有限公司',
            '申万宏源承销保荐',
            '建银国际',
            '中金资本',
            '工银亚洲',
            '中金香港',
            '国开基础设施基金',
            '国泰君安国际',
            '兴证全球',
            '中信证券(上海)资产管理有限公司',
        ]
        for raw in protected_cases:
            with self.subTest(protected=raw):
                exp = expand_institution_query_text(raw)
                if raw == '兴证全球':
                    self.assertEqual(exp, '兴证全球基金管理有限公司')
                else:
                    self.assertEqual(exp, raw, f'{raw!r} must not be wrongly expanded to {exp!r}')

        # 2) 停用词逻辑与 + _REAL_ORG_COMPOSITION_RE 放行合法总行+地域/网点组合
        for valid_org in (
            '中行上海',
            '中金上海',
            '上海银行北京',
            '北京银行上海',
            '中国银行股份有限公司上海',
            '中国国际金融股份有限公司上海',
            '国开',
        ):
            with self.subTest(non_boilerplate=valid_org):
                self.assertFalse(_is_boilerplate_for_entity_type(valid_org, 'institution'))
        for valid_comp in (
            '中国银行股份有限公司上海',
            '中国国际金融股份有限公司上海',
            '上海银行北京',
            '北京银行上海',
            '上海银行股份有限公司北京分行',
            '北京银行股份有限公司上海分行',
        ):
            self.assertFalse(is_generic_boilerplate_span(valid_comp))
        # 纯模板噪声仍拦截
        for bad_bp in ('股份有限公司', '中国银行理财产品', '北京证券资产管理计划'):
            self.assertTrue(is_generic_boilerplate_span(bad_bp))

        # 3) 10/10 远程 + 本地双模式全部精准命中
        org_txt = '\n'.join([
            '中国银行股份有限公司上海分行,中国银行股份有限公司上海分行,ORG_BOC_SH',
            '中国银行股份有限公司北京分行,中国银行股份有限公司北京分行,ORG_BOC_BJ',
            '中国银行股份有限公司江苏省分行,中国银行股份有限公司江苏省分行,ORG_BOC_JS',
            '中国银行股份有限公司深圳市分行,中国银行股份有限公司深圳市分行,ORG_BOC_SZ',
            '中国国际金融股份有限公司上海分公司,中国国际金融股份有限公司上海分公司,ORG_CICC_SH',
            '中国国际金融股份有限公司北京分公司,中国国际金融股份有限公司北京分公司,ORG_CICC_BJ',
            '上海银行股份有限公司北京分行,上海银行股份有限公司北京分行,ORG_BOS_BJ',
            '上海银行股份有限公司深圳分行,上海银行股份有限公司深圳分行,ORG_BOS_SZ',
            '北京银行股份有限公司上海分行,北京银行股份有限公司上海分行,ORG_BOB_SH',
            '北京银行股份有限公司深圳分行,北京银行股份有限公司深圳分行,ORG_BOB_SZ',
        ]) + '\n'
        payload = [{'filename': 'hx_yingmi_org_es_sync_20261225.txt', 'content': org_txt}]
        local_srv, remote_srv, _ = self._make_dual_services(payload, es_index='hx_p0c2_10org')

        ten_cases = [
            ('中行上海', 'ORG_BOC_SH'),
            ('中行北京', 'ORG_BOC_BJ'),
            ('中行江苏', 'ORG_BOC_JS'),
            ('中行深圳', 'ORG_BOC_SZ'),
            ('中金上海', 'ORG_CICC_SH'),
            ('中金北京', 'ORG_CICC_BJ'),
            ('上海银行北京', 'ORG_BOS_BJ'),
            ('上海银行深圳', 'ORG_BOS_SZ'),
            ('北京银行上海', 'ORG_BOB_SH'),
            ('北京银行深圳', 'ORG_BOB_SZ'),
        ]
        for query, exp_code in ten_cases:
            for label, srv in (('local', local_srv), ('remote', remote_srv)):
                with self.subTest(engine=label, query=query):
                    res = srv.fuzzy_match({'text': query, 'entity_types': ['institution']})
                    self.assertGreaterEqual(len(res['matches']), 1, f'[{label}] {query!r} returned empty')
                    self.assertEqual(res['matches'][0]['code'], exp_code)

    # ------------------------------------------------------------------
    # P0-C3: 不含“股份有限公司”主数据下字数差排序不倒挂
    # ------------------------------------------------------------------
    def test_p0_c3_branch_ranking_without_corp_suffix_no_inversion(self) -> None:
        org_no_suffix = '\n'.join([
            '中国工商银行南京分行,中国工商银行南京分行,ORG_ICBC_NJ_NOSUF',
            '中国工商银行南京分行建邺支行,中国工商银行南京分行建邺支行,ORG_ICBC_NJ_JY_NOSUF',
            '中国农业银行上海分行,中国农业银行上海分行,ORG_ABC_SH_NOSUF',
            '中国农业银行上海分行浦东支行,中国农业银行上海分行浦东支行,ORG_ABC_SH_PD_NOSUF',
            '交通银行南京分行,交通银行南京分行,ORG_BOCOM_NJ_NOSUF',
            '交通银行南京分行鼓楼支行,交通银行南京分行鼓楼支行,ORG_BOCOM_NJ_GL_NOSUF',
        ]) + '\n'
        payload = [{'filename': 'hx_yingmi_org_es_sync_20261225.txt', 'content': org_no_suffix}]
        local_srv, remote_srv, _ = self._make_dual_services(payload, es_index='hx_p0c3_nosuf')

        for query, exp_pair in (
            ('工行南京', ['ORG_ICBC_NJ_NOSUF', 'ORG_ICBC_NJ_JY_NOSUF']),
            ('工银南京', ['ORG_ICBC_NJ_NOSUF', 'ORG_ICBC_NJ_JY_NOSUF']),
            ('农行上海', ['ORG_ABC_SH_NOSUF', 'ORG_ABC_SH_PD_NOSUF']),
            ('交行南京', ['ORG_BOCOM_NJ_NOSUF', 'ORG_BOCOM_NJ_GL_NOSUF']),
        ):
            for label, srv in (('local', local_srv), ('remote', remote_srv)):
                with self.subTest(engine=label, query=query):
                    res = srv.fuzzy_match({'text': query, 'entity_types': ['institution']})
                    codes = [m['code'] for m in res['matches']]
                    self.assertEqual(codes, exp_pair)
                    self.assertGreater(res['matches'][0]['score'], res['matches'][1]['score'])

    # ------------------------------------------------------------------
    # P0-C4: 远程 ES 大集群分支召回（120 支行 + 120 异地分行前置）+ 窗口放宽 + gram must
    # ------------------------------------------------------------------
    def test_p0_c4_remote_large_cluster_branch_recall_and_gram_must(self) -> None:
        lines: list[str] = []
        # 先写入 120 家南京下级支行/分理处/储蓄所（在文档顺序中全部排在南京分行之前！）
        for i in range(1, 91):
            nm = f'中国工商银行股份有限公司南京分行第{i:03d}支行'
            lines.append(f'{nm},{nm},ORG_NJ_SUB_{i:03d}')
        for i in range(91, 106):
            nm = f'中国工商银行股份有限公司南京第{i:03d}分理处'
            lines.append(f'{nm},{nm},ORG_NJ_FLC_{i:03d}')
        for i in range(106, 121):
            nm = f'中国工商银行股份有限公司南京第{i:03d}储蓄所'
            lines.append(f'{nm},{nm},ORG_NJ_CXS_{i:03d}')
        # 再写入 120 家非南京异地工行分行（测试 Pass 3 name.gram 不会被 12 字公共母行名冲爆）
        for i in range(1, 121):
            nm = f'中国工商银行股份有限公司广州第{i:03d}分行'
            lines.append(f'{nm},{nm},ORG_GZ_{i:03d}')
        # 最后（第 241 位！）写入真正的南京分行
        lines.append('中国工商银行股份有限公司南京分行,中国工商银行股份有限公司南京分行,ORG_ICBC_NJ_MAIN')
        payload = [{'filename': 'hx_yingmi_org_es_sync_20261225.txt', 'content': '\n'.join(lines) + '\n'}]

        for has_grams in (True, False):
            with self.subTest(has_grams=has_grams):
                _, remote_srv, sim = self._make_dual_services(
                    payload,
                    es_index=f'hx_p0c4_{int(has_grams)}',
                    has_grams=has_grams,
                )
                sim.msearch_queries.clear()
                res = remote_srv.fuzzy_match({'text': '工行南京', 'entity_types': ['institution'], 'size': 10})
                self.assertGreaterEqual(len(res['matches']), 1)
                self.assertEqual(
                    res['matches'][0]['code'],
                    'ORG_ICBC_NJ_MAIN',
                    f'has_grams={has_grams} top hits={[(m["code"], m["score"]) for m in res["matches"][:5]]}',
                )
                # 核验窗口上限放宽 (>= 80) 与高权重子句存在
                expanded_bodies = [
                    q for _, q in sim.msearch_queries
                    if any(
                        'wildcard' in c or ('bool' in c and c['bool'].get('boost', 0) >= 3.0)
                        for c in (q.get('query', {}).get('bool', {}).get('should') or [])
                    )
                ]
                self.assertTrue(expanded_bodies)
                self.assertGreaterEqual(max(q['size'] for q in expanded_bodies), 80)

        # 验证 Pass 3 对机构展开串的 name.gram 查询把高区分度尾词 '南京' 放入 must 约束
        empty_sim = _BoostAwareEs717SimState(has_grams=True)
        http_srv, es_url = _start_boost_aware_es_server(empty_sim)
        self.addCleanup(http_srv.server_close)
        self.addCleanup(http_srv.shutdown)
        srv_probe = EsFuzzyService(es_base_url=es_url, es_index='hx_p0c4_must')
        self.addCleanup(srv_probe.close)
        empty_sim.indices['hx_p0c4_must'] = {}
        srv_probe.fuzzy_match({'text': '工行南京', 'entity_types': ['institution'], 'size': 80})
        must_found = False
        max_seen_size = 0
        for _, q in empty_sim.msearch_queries:
            max_seen_size = max(max_seen_size, int(q.get('size', 0)))
            for sh in (q.get('query', {}).get('bool', {}).get('should') or []):
                if 'bool' in sh and 'must' in sh['bool']:
                    must_list = sh['bool']['must']
                    has_exp_gram = any(
                        'name.gram' in (m.get('multi_match', {}).get('fields') or [])
                        and '中国工商银行股份有限公司南京' in str(m.get('multi_match', {}).get('query') or '')
                        for m in must_list
                    )
                    has_tail_must = any(
                        'name.gram' in (m.get('multi_match', {}).get('fields') or [])
                        and m.get('multi_match', {}).get('query') == '南京'
                        and m.get('multi_match', {}).get('operator') == 'and'
                        for m in must_list
                    )
                    if has_exp_gram and has_tail_must:
                        must_found = True
        self.assertTrue(must_found, 'Pass 3 name.gram query must constrain discriminative tail "南京" in bool.must')
        # 验证 service_search.py 不再把 top_k=80 硬截断为 20
        self.assertGreaterEqual(max_seen_size, 80)

    # ------------------------------------------------------------------
    # P1-C1: 批量预热使用 _is_boilerplate_for_entity_type 避免毒化缓存
    # ------------------------------------------------------------------
    def test_p1_c1_prefetch_uses_entity_type_boilerplate_no_cache_poison(self) -> None:
        org_txt = '\n'.join([
            '国家开发银行江苏省分行,国家开发银行江苏省分行,ORG_CDB_JS',
            '中国建设银行股份有限公司,建设银行,ORG_CCB_HQ',
        ]) + '\n'
        payload = [{'filename': 'hx_yingmi_org_es_sync_20261225.txt', 'content': org_txt}]
        _, remote_srv, _ = self._make_dual_services(payload, es_index='hx_p1c1_prefetch')

        # 批量预热含“国开”（Pass 1 精确无命中，但对 institution 展开为“国家开发银行”后不是停用词）
        remote_srv._prefetch_mentions_msearch([
            ('国开', ('institution',), 20),
            ('中国建设银行股份有限公司', ('institution',), 20),
        ])
        # 严禁把“国开”误标为 Pass 1 完成写入空缓存！后续模糊查询须正常召回
        res = remote_srv.fuzzy_match_cached({'text': '国开', 'entity_types': ['institution'], 'size': 20})
        self.assertFalse(res.get('cache_hit', False))
        self.assertEqual([m['code'] for m in res['matches']], ['ORG_CDB_JS'])

    # ------------------------------------------------------------------
    # P1-C2: Tier 3 反向包含护栏（len>=4 + 缺首部残片降权）与 collapse_fuzzy_hits 排序键
    # ------------------------------------------------------------------
    def test_p1_c2_reverse_containment_and_collapse_sort_order(self) -> None:
        # 1) 2 字短债别名 '中信' 严禁反向包含吞并 '中信证券股份有限公司'
        self.assertIsNone(align_span_to_field('中信证券股份有限公司', '中信', 'alias', 'bond'))

        payload = [
            {
                'filename': 'hx_yingmi_bond_es_sync_20261225.txt',
                'content': '中信银行股份有限公司可转换公司债券,中信,113021,SH\n',
            },
            {
                'filename': 'hx_yingmi_org_es_sync_20261225.txt',
                'content': '中信证券股份有限公司,中信证券,ORG_CITICS\n',
            },
            {
                'filename': 'hx_yingmi_prod_es_sync_20261225.txt',
                'content': '\n'.join([
                    '交银理财施罗德,交银理财施罗德,PROD_JY_LC_SLD',
                    '交银施罗德,交银施罗德,PROD_JY_SLD',
                    '理财施罗德,理财施罗德,PROD_LC_SLD_HEADLESS',
                ]) + '\n',
            },
        ]
        local_srv, remote_srv, _ = self._make_dual_services(payload, es_index='hx_p1c2_tier3')

        for label, srv in (('local', local_srv), ('remote', remote_srv)):
            with self.subTest(case='no_short_bond_swallow', engine=label):
                res = srv.fuzzy_match({'text': '中信证券股份有限公司'})
                self.assertEqual([(m['entity_type'], m['code']) for m in res['matches']], [('institution', 'ORG_CITICS')])

            with self.subTest(case='headless_reverse_below_tier4b', engine=label):
                res = srv.fuzzy_match({'text': '交通银行理财施罗德基金', 'entity_types': ['product']})
                codes = [m['code'] for m in res['matches']]
                self.assertEqual(codes[:2], ['PROD_JY_LC_SLD', 'PROD_JY_SLD'])
                self.assertGreater(res['matches'][0]['score'], res['matches'][1]['score'])
                if 'PROD_LC_SLD_HEADLESS' in codes:
                    self.assertGreater(codes.index('PROD_LC_SLD_HEADLESS'), 1)

        # 直接验证评分层级：交银理财施罗德 (Tier 4b) > 交银施罗德 (Tier 4b) > 0.845 > 理财施罗德 (缺首部残片)
        sc_full = align_span_to_field('交通银行理财施罗德基金', '交银理财施罗德', 'name', 'product')
        sc_mid = align_span_to_field('交通银行理财施罗德基金', '交银施罗德', 'name', 'product')
        sc_headless = align_span_to_field('交通银行理财施罗德基金', '理财施罗德', 'name', 'product')
        self.assertIsNotNone(sc_full)
        self.assertIsNotNone(sc_mid)
        self.assertIsNotNone(sc_headless)
        self.assertGreater(sc_full, sc_mid)
        self.assertGreater(sc_mid, 0.845)
        self.assertLess(sc_headless, 0.845)

        # 2) collapse_fuzzy_hits 同起点精确 1.0 优先于低分长跨度 0.893
        hits = [
            {
                'entity_type': 'product', 'entity_id': 'p_long', 'text': '交银理财施罗德测试长',
                'start': 0, 'end': 10, 'score': 0.893, 'matched_on': 'name', 'matched_value': '交银理财施罗德测试长',
                'full_name': '交银理财施罗德测试长', 'short_name': '', 'aliases': [],
            },
            {
                'entity_type': 'plan', 'entity_id': 'p_exact', 'text': '交银理财',
                'start': 0, 'end': 4, 'score': 1.0, 'matched_on': 'name', 'matched_value': '交银理财',
                'full_name': '交银理财', 'short_name': '', 'aliases': [],
            },
        ]
        collapsed = collapse_fuzzy_hits(hits, ['institution', 'bond', 'plan', 'product'])
        self.assertEqual(collapsed[0]['entity_id'], 'p_exact')
        self.assertEqual(collapsed[0]['score'], 1.0)

    # ------------------------------------------------------------------
    # P1-C3: db_direct 热态 SWR 切索引/改别名不跳过远端同步
    # ------------------------------------------------------------------
    def test_p1_c3_db_direct_swr_digest_and_update_config_invalidation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / 'master.sqlite3'
            conn = sqlite3.connect(db_path)
            conn.executescript("""
                CREATE TABLE orgs (pk TEXT PRIMARY KEY, full_name TEXT, short_name TEXT, code TEXT, active INT);
                CREATE TABLE bonds (pk TEXT PRIMARY KEY, full_name TEXT, short_name TEXT, code TEXT, market TEXT, active INT);
                CREATE TABLE plans (pk TEXT PRIMARY KEY, full_name TEXT, short_name TEXT, code TEXT, active INT);
                CREATE TABLE prods (pk TEXT PRIMARY KEY, full_name TEXT, short_name TEXT, code TEXT, active INT);
                INSERT INTO orgs VALUES ('PK1', '测试银行股份有限公司', '测试银行', 'ORG_T1', 1);
            """)
            conn.commit()
            conn.close()

            db_src = MasterDataDbSource(
                dialect='sqlite',
                sqlite_path=str(db_path),
                cache_ttl_seconds=60,
                table_mappings={
                    'institution': {'table': 'orgs', 'pk_column': 'pk', 'name_column': 'full_name', 'short_name_column': 'short_name', 'code_column': 'code', 'status_column': 'active'},
                    'bond': {'table': 'bonds', 'pk_column': 'pk', 'name_column': 'full_name', 'short_name_column': 'short_name', 'code_column': 'code', 'market_column': 'market', 'status_column': 'active'},
                    'plan': {'table': 'plans', 'pk_column': 'pk', 'name_column': 'full_name', 'short_name_column': 'short_name', 'code_column': 'code', 'status_column': 'active'},
                    'product': {'table': 'prods', 'pk_column': 'pk', 'name_column': 'full_name', 'short_name_column': 'short_name', 'code_column': 'code', 'status_column': 'active'},
                },
            )
            sim = _BoostAwareEs717SimState(has_grams=True)
            http_srv, es_url = _start_boost_aware_es_server(sim)
            self.addCleanup(http_srv.server_close)
            self.addCleanup(http_srv.shutdown)

            srv = EsFuzzyService(
                es_base_url=es_url,
                es_index='idx_alpha',
                source_mode='db_direct',
                db_source=db_src,
            )
            self.addCleanup(srv.close)
            initial_bulks = sim.bulk_call_count
            self.assertGreaterEqual(initial_bulks, 1)
            self.assertIn('idx_alpha', sim.indices)

            # 1) 数据与索引均未变，热态 SWR 跳过重复 _bulk
            r_skip = srv.sync_from_database(push_remote=True, force_refresh=False, _for_match=True)
            self.assertEqual(r_skip['remote_sync']['mode'], 'es_http_bulk_unchanged')
            self.assertEqual(sim.bulk_call_count, initial_bulks)

            # 2) update_config 切换 es_index -> 必须清空 digest/status/refresh_ts，且新索引必须推送 _bulk！
            srv.update_config(es_index='idx_beta')
            self.assertIsNone(srv._last_db_remote_digest)
            self.assertEqual(srv._last_remote_sync_status, {})
            self.assertEqual(srv._last_db_direct_refresh_ts, 0.0)
            r_beta = srv.sync_from_database(push_remote=True, force_refresh=False, _for_match=True)
            self.assertEqual(r_beta['remote_sync']['mode'], 'es_http_bulk')
            self.assertEqual(sim.bulk_call_count, initial_bulks + 1)
            self.assertIn('idx_beta', sim.indices)

            # 3) 仅修改文档的 aliases/codes/metadata（name/short_name/code 不变）-> db_digest 变化，必然触发重推！
            orig_fetch = db_src.fetch_all_documents

            def _fetch_with_new_alias(*, force_refresh: bool = True):
                data = orig_fetch(force_refresh=force_refresh)
                for doc in data['institution'].values():
                    doc['aliases'] = ['测试银行', '测行新别名']
                    doc['metadata'] = {**(doc.get('metadata') or {}), 'tag': 'v2'}
                return data

            with patch.object(db_src, 'fetch_all_documents', side_effect=_fetch_with_new_alias):
                r_alias = srv.sync_from_database(push_remote=True, force_refresh=False, _for_match=True)
                self.assertEqual(r_alias['remote_sync']['mode'], 'es_http_bulk')
                self.assertEqual(sim.bulk_call_count, initial_bulks + 2)

    # ------------------------------------------------------------------
    # P1-C4: resolve_entity_batch 预算穿透 + 预热超时短路 + Step 2.5 对齐 + bond_hit_matches
    # ------------------------------------------------------------------
    def test_p1_c4_batch_budget_tls_prefetch_shortcircuit_step25_and_bond_hit_check(self) -> None:
        payload = [
            {
                'filename': 'hx_yingmi_bond_es_sync_20261225.txt',
                'content': '\n'.join([
                    '2025年国开债01,25国开01,256250,SH',
                    '2025年农发债02,25农发02,256251,IB',
                ]) + '\n',
            },
            {
                'filename': 'hx_yingmi_org_es_sync_20261225.txt',
                'content': '中国工商银行股份有限公司,工商银行,ORG_ICBC\n招商银行股份有限公司,招商银行,ORG_CMB\n',
            },
        ]
        _, remote_srv, sim = self._make_dual_services(payload, es_index='hx_p1c4_ut')

        # 1) resolve_entity_batch 必须设置并在 finally 恢复 _local_tls.turn_deadline 与 prefetch_timed_out
        remote_srv._local_tls.turn_deadline = 12345.0
        remote_srv._local_tls.prefetch_timed_out = False
        seen_deadlines: list[float | None] = []
        orig_lookup = remote_srv.lookup_best_entity

        def _spy_lookup(*args, **kwargs):
            seen_deadlines.append(getattr(remote_srv._local_tls, 'turn_deadline', None))
            return orig_lookup(*args, **kwargs)

        with patch.object(remote_srv, 'lookup_best_entity', side_effect=_spy_lookup):
            batch_res = remote_srv.resolve_entity_batch(
                [{'ref': 'r1', 'role': 'counterparty_institution', 'raw_text': '中国工商银行股份有限公司'}],
                turn_budget_s=2.0,
            )
        self.assertTrue(seen_deadlines and seen_deadlines[0] is not None and seen_deadlines[0] != 12345.0)
        self.assertEqual(remote_srv._local_tls.turn_deadline, 12345.0)
        self.assertFalse(remote_srv._local_tls.prefetch_timed_out)
        self.assertIsNotNone(batch_res['results']['r1'])

        # turn_budget_s=0.0 也必须生效（不得被 falsy 跳过）
        zero_res = remote_srv.resolve_entity_batch(
            [{'ref': 'r0', 'role': 'counterparty_institution', 'raw_text': '中国工商银行股份有限公司'}],
            turn_budget_s=0.0,
        )
        self.assertIsNone(zero_res['results']['r0'])
        self.assertTrue(any(w['code'] == 'TURN_BUDGET_EXCEEDED' for w in zero_res['warnings']))

        # 2) 预热遇 ES_SEARCH_TIMEOUT / MATCH_DEADLINE / ES_HTTP_TIMEOUT / ES_CONNECTION_FAILED 均触发短路
        for err_obj in (
            MatchDeadline('MATCH_DEADLINE'),
            EsResponseError('ES_SEARCH_TIMEOUT'),
            EsResponseError('ES_HTTP_TIMEOUT'),
            EsResponseError('ES_CONNECTION_FAILED'),
        ):
            with self.subTest(prefetch_err=getattr(err_obj, 'reason', str(err_obj))):
                remote_srv._query_cache.clear()
                remote_srv.circuit_breaker.reset()
                remote_srv._local_tls.prefetch_timed_out = False
                with patch.object(remote_srv, '_es_request', side_effect=err_obj):
                    remote_srv._prefetch_mentions_msearch([
                        ('中国工商银行股份有限公司', ('institution',), 20),
                        ('招商银行股份有限公司', ('institution',), 20),
                    ])
                self.assertTrue(getattr(remote_srv._local_tls, 'prefetch_timed_out', False))

        # 预热短路时 resolve_entity_batch 直接短路后续请求，不逐条再打远端 ES
        remote_srv._query_cache.clear()
        remote_srv.circuit_breaker.reset()
        with patch.object(remote_srv, '_es_request', side_effect=EsResponseError('ES_SEARCH_TIMEOUT')) as mock_req:
            out_short = remote_srv.resolve_entity_batch(
                [
                    {'ref': 'a', 'role': 'counterparty_institution', 'raw_text': '中国工商银行股份有限公司'},
                    {'ref': 'b', 'role': 'counterparty_institution', 'raw_text': '招商银行股份有限公司'},
                ],
                turn_budget_s=5.0,
            )
            self.assertEqual(mock_req.call_count, 1)
            self.assertEqual(len(out_short['warnings']), 2)
            self.assertTrue(all(w['code'] == 'TURN_BUDGET_EXCEEDED' for w in out_short['warnings']))

        # 3) explicit_reqs 仅传 raw_text='256250.sh'（小写后缀），预热与 Step 2.5 缓存键 100% 对齐，
        #    且现券 inqs_pre 的 counterparty_institution 不产生未消费预热
        remote_srv._query_cache.clear()
        remote_srv.circuit_breaker.reset()
        sim.msearch_queries.clear()
        sim.msearch_call_count = 0
        corpus_out = remote_srv.resolve_corpus_entities(
            'spot_bond',
            {'message_id': 'm1', 'raw_text': '256250.sh 256251.IB'},
            {
                'current_results': [{
                    'inquiry_id': 'inq-1',
                    'fields': {
                        'bond_code': '256251',
                        'market': 'IB',
                        'counterparty_institution_raw': '绝不该被预热的无关银行',
                    },
                }],
            },
            entity_lookup_requests=[
                {'ref': 'req-1', 'role': 'mentioned_bond', 'raw_text': '256250.sh'},
            ],
        )
        self.assertIn('256250.SH', corpus_out['bond_lookup'])
        self.assertIn('256251.IB', corpus_out['bond_lookup'])
        dumped_q = json.dumps([q for _, q in sim.msearch_queries], ensure_ascii=False)
        self.assertNotIn('绝不该被预热的无关银行', dumped_q)
        # 仅 1 次批量预热 _msearch 即命中全部两只债券，无二次 Step 2.5 miss
        self.assertEqual(sim.msearch_call_count, 1)

        # 4) _register_bond 复用历史 es_entity 时必须校验 bond_hit_matches，拒绝错绑实体
        wrong_es_entity = {
            'entity_id': 'bond-wrong',
            'entity_type': 'bond',
            'code': '256251.IB',
            'short_name': '25农发02',
            'full_name': '2025年农发债02',
            'match_status': 'matched',
        }
        res_col = remote_srv.resolve_corpus_entities(
            'money_market',
            {'message_id': 'm_cur', 'raw_text': '确认'},
            {
                'collateral_results': [{
                    'record_id': 'col-1',
                    'source_message_id': 'm_old',
                    'bond_items': [{
                        'bond_code': '256250',
                        'market': 'SH',
                        'bond_name': '25国开01',
                        'es_entity': wrong_es_entity,
                    }],
                }],
            },
        )
        bound = res_col['bond_lookup'].get('256250.SH@25国开01') or res_col['bond_lookup'].get('256250.SH')
        self.assertIsNotNone(bound)
        self.assertEqual(bound['code'], '256250.SH')
        self.assertNotEqual(bound['entity_id'], 'bond-wrong')

    # ------------------------------------------------------------------
    # P1-C5: _is_bond_short_name 排除短债/纯债策略词、不误杀发展银行永续债 + mixed_tokens 提取外部 org
    # ------------------------------------------------------------------
    def test_p1_c5_workflow_candidates_bond_short_name_and_mixed_tokens(self) -> None:
        for fund_prod in (
            '优得利短债',
            '优得利短债A',
            '君得利中短债C',
            '兴全纯债',
            '稳健纯债A类',
            '月月鑫定开债',
            '添利债基',
            '信用债基A类',
            '利率债基C份额',
            '发海通证券的优得利短债',
            '发给工行永续债',
        ):
            with self.subTest(not_bond=fund_prod):
                self.assertFalse(_is_bond_short_name(fund_prod))

        for real_bond in (
            '发展银行永续债',
            '发改委企业债',
            '兴业银行二级资本债',
            '20工行永续债01BC',
            '25农行二级资本债01A',
        ):
            with self.subTest(is_bond=real_bond):
                self.assertTrue(_is_bond_short_name(real_bond))

        # mixed_tokens 对 '发海通证券的福临广盈7号' 提取前段外部机构 '海通证券' 送入 org，不误送 plan
        msg = {'message_direction': 'sent', 'raw_text': '发海通证券的福临广盈7号'}
        spans = _query_spans('发海通证券的福临广盈7号', 'spot_bond', msg)
        kinds_texts = [(k, t.strip()) for k, _, t in spans]
        self.assertIn(('org', '海通证券'), kinds_texts)
        self.assertFalse(any(k == 'plan' for k, _ in kinds_texts))

        # 对照：本方产品 '华夏理财的华夏合盈46号' 仍正确送入 plan
        msg_own = {'message_direction': 'sent', 'raw_text': '华夏理财的华夏合盈46号'}
        spans_own = _query_spans('华夏理财的华夏合盈46号', 'spot_bond', msg_own)
        self.assertTrue(any(k == 'plan' for k, _, _ in spans_own))

    # ------------------------------------------------------------------
    # P1-C6: valid_es_index_name 禁止 _ / - / . 开头
    # ------------------------------------------------------------------
    def test_p1_c6_valid_es_index_name_strict_head(self) -> None:
        for bad in ('_search', '_all', '_bulk', '_aliases', '-index', '.kibana', '.', '..', '', 'Upper', 'a/b', 'a?b'):
            with self.subTest(bad_index=bad):
                self.assertFalse(valid_es_index_name(bad))
        for good in ('huaxia_entity_master', '01_idx-a.b', 'a'):
            with self.subTest(good_index=good):
                self.assertTrue(valid_es_index_name(good))
        with self.assertRaisesRegex(ValueError, 'ES_INDEX_INVALID'):
            EsFuzzyService(es_index='_aliases')
        srv = EsFuzzyService(es_index='huaxia_valid')
        with self.assertRaisesRegex(ValueError, 'ES_INDEX_INVALID'):
            srv.update_config(es_index='-bad_idx')

    # ------------------------------------------------------------------
    # P1-C7: classify_message_entities 不吞并紧邻金额
    # ------------------------------------------------------------------
    def test_p1_c7_classify_message_entities_does_not_swallow_amount(self) -> None:
        snap = {
            'version': 'v1',
            'records': [
                {
                    'entity_id': 'inst-hx',
                    'entity_type': 'institution',
                    'name': '华夏理财',
                    'aliases': [],
                    'version': 1,
                    'reviewed': True,
                    'metadata': {'active': True},
                },
                {
                    'entity_id': 'prod-hy46',
                    'entity_type': 'product',
                    'name': '华夏合盈46号',
                    'aliases': ['华夏合盈'],
                    'version': 1,
                    'reviewed': True,
                    'metadata': {'active': True},
                },
                {
                    'entity_id': 'plan-wx3',
                    'entity_type': 'account',
                    'name': '稳享第3期',
                    'aliases': ['稳享'],
                    'version': 1,
                    'reviewed': True,
                    'metadata': {'active': True},
                },
            ],
        }
        for txt in ('华夏理财2000万', '华夏理财1.5亿', '华夏理财5000元', '华夏理财20bp', '华夏理财3%'):
            with self.subTest(text=txt):
                mentions = classify_message_entities(txt, snap)
                self.assertEqual(len(mentions), 1)
                self.assertEqual(mentions[0]['raw_text'], '华夏理财')
                self.assertEqual(mentions[0]['span'], {'start': 0, 'end': 4})
                self.assertEqual(mentions[0]['match_status'], 'matched')
                self.assertEqual(mentions[0]['entity_id'], 'inst-hx')

        # 带明确单位（号/期）的后缀仍正常合并
        m_hao = classify_message_entities('华夏合盈46号', snap)
        self.assertEqual(m_hao[0]['raw_text'], '华夏合盈46号')
        self.assertEqual(m_hao[0]['entity_id'], 'prod-hy46')
        m_qi = classify_message_entities('稳享第3期 2000万', snap)
        self.assertEqual(m_qi[0]['raw_text'], '稳享第3期')
        self.assertEqual(m_qi[0]['entity_id'], 'plan-wx3')

    # ------------------------------------------------------------------
    # P2-C3: _cn_numeral_to_int_str 括号 Bug（'十万' == '100000'）
    # ------------------------------------------------------------------
    def test_p2_c3_cn_numeral_to_int_str_wan_parentheses(self) -> None:
        cases = [
            ('万', '10000'),
            ('一万', '10000'),
            ('三万', '30000'),
            ('十万', '100000'),
            ('十二万', '120000'),
            ('二十万', '200000'),
            ('一百二十万', '1200000'),
            ('十万五千', '105000'),
        ]
        for raw, exp in cases:
            with self.subTest(raw=raw):
                self.assertEqual(_cn_numeral_to_int_str(raw), exp)


if __name__ == '__main__':
    unittest.main()
