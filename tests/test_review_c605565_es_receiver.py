"""c605565 审查修复回归测试：用户新规#2、P0-1/P0-4/P0-5、P1-3/12/13/14/15/25/27、P2-2/P2-3。

仅使用内存服务、合成数据与可控传输，不访问外部服务。
"""
from __future__ import annotations

import base64
import contextlib
import http.client
import io
import json
import logging
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from huaxia import es_sync_fuzzy as es_mod
from huaxia.bond_identity import resolve_bond_identity
from huaxia.context_client import DifyContextClient
from huaxia.es_sync_fuzzy import EsFuzzyService, is_generic_boilerplate_span
from huaxia.integrations import SourceAuthRegistry
from huaxia.msg_parser.rules.engine import RuleEngine
from huaxia.parser_router import ParserMasterRouter
from huaxia.msg_receiver_service import (
    MsgReceiverHTTPServer,
    SessionEngineHub,
    build_money_ui_view,
    make_receiver_handler,
    _build_grounded_money_dsl_events,
)
from huaxia.parser_images import encode_images
from huaxia.session_dispatcher import (
    SessionParallelDispatcher,
    make_money_market_step_handler,
    make_spot_bond_step_handler,
)
from huaxia.workflow_candidates import _query_spans, workflow_candidates
from huaxia.workflow_wire import (
    pack_workflow_object,
    workflow_side_json,
)
from scripts import batch_test

ROOT = Path(__file__).resolve().parents[1]

_PNG_1X1 = base64.b64decode(
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=='
)


def _make_local_bond_es() -> EsFuzzyService:
    svc = EsFuzzyService(use_env_credentials=False)
    svc.sync_files_payload(
        [
            {
                'filename': 'hx_yingmi_bond_es_sync_20261222.txt',
                'content': (
                    '湖南发展集团股份有限公司2021年度第二期中期票据,21湖南发展MTN002,102101540,IB\n'
                    '国家开发银行2024年第十期金融债券,24国开10,240210,IB\n'
                    '中国农业发展银行2024年第二期金融债券,24农发02,240402,IB\n'
                ),
            },
            {
                'filename': 'hx_yingmi_org_es_sync_20261222.txt',
                'content': (
                    '上海国际信托有限公司,上海信托,ORG_SHIT\n'
                    '北京国际信托有限公司,北京信托,ORG_BJIT\n'
                    '中国证券金融股份有限公司,中证金融,ORG_CSF\n'
                    '中国投资有限责任公司,中投公司,ORG_CIC\n'
                    '中国银行理财有限责任公司,中国银行理财,ORG_BOCWM\n'
                    '国泰综合金融服务集团有限公司,国泰金服,ORG_GT\n'
                ),
            },
        ],
        push_remote=False,
    )
    return svc


class _RemoteBondTransport:
    """可控远端 ES 传输：记录所有 _msearch 请求体并按精确/包含返回文档。"""

    def __init__(self, docs: list[dict]):
        self.docs = docs
        self.calls: list[list[dict]] = []

    def open(self, request, timeout):
        bodies = [json.loads(line) for line in (request.data or b'').splitlines()[1::2]]
        self.calls.append(bodies)
        rows = []
        for body in bodies:
            hits = []
            q = body.get('query', {}).get('bool', {})
            allowed_types = set()
            for flt in q.get('filter') or []:
                if 'term' in flt and 'entity_type' in flt['term']:
                    allowed_types.add(flt['term']['entity_type'])
                elif 'terms' in flt and 'entity_type' in flt['terms']:
                    allowed_types.update(flt['terms']['entity_type'])
                elif 'exists' in flt and flt['exists'].get('field') == 'name.gram':
                    hits.append({'matched_queries': [flt['exists']['_name']]})
            for doc in self.docs:
                if allowed_types and doc['entity_type'] not in allowed_types:
                    continue
                matched = False
                for sh in q.get('should') or []:
                    term = sh.get('term') or {}
                    wc = sh.get('wildcard') or {}
                    mm = sh.get('multi_match') or {}
                    if term:
                        k, v = next(iter(term.items()))
                        if k == 'code' and v == doc.get('code'):
                            matched = True
                        elif k == 'codes' and v in (doc.get('codes') or [doc.get('code')]):
                            matched = True
                        elif k == 'name.keyword' and v == doc.get('name'):
                            matched = True
                        elif k == 'short_name' and v == doc.get('short_name'):
                            matched = True
                        elif k == 'aliases.keyword' and v in (doc.get('aliases') or []):
                            matched = True
                    elif wc:
                        k, spec = next(iter(wc.items()))
                        needle = spec.get('value', '').strip('*').upper()
                        if k in ('code', 'codes') and needle and needle in str(doc.get('code') or '').upper():
                            matched = True
                    elif mm:
                        qv = str(mm.get('query') or '')
                        if qv and (qv in str(doc.get('name') or '') or qv in str(doc.get('short_name') or '')):
                            matched = True
                if matched:
                    hits.append({'_source': doc, '_score': 10.0})
            rows.append({'hits': {'hits': hits[: body.get('size', 20)]}})
        return io.BytesIO(json.dumps({'responses': rows}).encode('utf-8'))


# ===========================================================================
# 1. 用户新规 #2：ES 代码优先配对去重 + UI 视图去重与折扣透出
# ===========================================================================


def test_user_rule2_workflow_candidates_code_first_and_fallback():
    svc = _make_local_bond_es()
    try:
        # 1) 同行有代码+简称：代码命中，仅查询代码一次，不重复输出
        calls: list[dict] = []
        orig_cached = svc.fuzzy_match_cached

        def spy(payload, **kw):
            calls.append(dict(payload))
            return orig_cached(payload, **kw)

        with patch.object(svc, 'fuzzy_match_cached', side_effect=spy):
            text = '102101540   21湖南发展MTN002 打折-5'
            res = workflow_candidates(svc, 'money_market', {'message_id': 'm1', 'raw_text': text}, [])
        assert len(calls) == 1
        assert '102101540' in calls[0]['text']
        assert '21湖南发展MTN002' not in calls[0]['text']
        bond_hits = [m for m in res['fuzzy_matches'] if m['entity_type'] == 'bond']
        assert len(bond_hits) == 1
        assert bond_hits[0]['code'] == '102101540.IB'
        assert bond_hits[0]['text'] == text[bond_hits[0]['start'] : bond_hits[0]['end']] == '102101540'

        # 2) 多行混合：一行有代码+简称，一行只有简称 -> 1 次 ES 查询，每只券各出 1 条，坐标精准
        calls.clear()
        with patch.object(svc, 'fuzzy_match_cached', side_effect=spy):
            multi = '102101540   21湖南发展MTN002 打折-5\n24农发02 95%'
            res2 = workflow_candidates(svc, 'money_market', {'message_id': 'm2', 'raw_text': multi}, [])
        assert len(calls) == 1
        bond_hits2 = [m for m in res2['fuzzy_matches'] if m['entity_type'] == 'bond']
        assert [h['code'] for h in bond_hits2] == ['102101540.IB', '240402.IB']
        for h in bond_hits2:
            assert multi[h['start'] : h['end']] == h['text']

        # 3) 代码未命中时回退按简称查询，且保留原文精确坐标
        calls.clear()
        with patch.object(svc, 'fuzzy_match_cached', side_effect=spy):
            miss_text = '999999999   21湖南发展MTN002 打折-5'
            res3 = workflow_candidates(svc, 'money_market', {'message_id': 'm3', 'raw_text': miss_text}, [])
        assert len(calls) == 2
        bond_hits3 = [m for m in res3['fuzzy_matches'] if m['entity_type'] == 'bond']
        assert len(bond_hits3) == 1
        assert bond_hits3[0]['code'] == '102101540.IB'
        assert miss_text[bond_hits3[0]['start'] : bond_hits3[0]['end']] == '21湖南发展MTN002'

        # 4) 显式码名冲突：代码命中但与同行简称指向不同券时回退补查简称，保留冲突检测
        calls.clear()
        with patch.object(svc, 'fuzzy_match_cached', side_effect=spy):
            conflict_text = '102101540   24国开10 打折-5'
            res4 = workflow_candidates(svc, 'money_market', {'message_id': 'm4', 'raw_text': conflict_text}, [])
        assert len(calls) == 2
        bond_hits4 = [m for m in res4['fuzzy_matches'] if m['entity_type'] == 'bond']
        assert {h['code'] for h in bond_hits4} == {'102101540.IB', '240210.IB'}

        hit, risk = resolve_bond_identity(svc, code='102101540', market='IB', name='24国开10')
        assert hit is None and risk is not None and risk['code'] == 'BOND_IDENTITY_CONFLICT'
    finally:
        svc.close()


def test_user_rule2_es_fuzzy_match_local_and_remote_dedup_paired_bond():
    # Local index: bond-only AND all-types queries must not emit 2-3 duplicates
    local = _make_local_bond_es()
    try:
        line = '102101540   21湖南发展MTN002 打折-5'
        for types in (['bond'], ['institution', 'bond', 'plan', 'product']):
            ans = local.fuzzy_match({'text': line, 'entity_types': types})
            bonds = [m for m in ans['matches'] if m['entity_type'] == 'bond']
            assert len(bonds) == 1, (types, bonds)
            assert bonds[0]['matched_on'] == 'code'
            assert bonds[0]['text'] == '102101540'

        # Local fallback when code misses
        miss = local.fuzzy_match({'text': '999999999   21湖南发展MTN002 打折-5', 'entity_types': ['bond']})
        assert len(miss['matches']) == 1
        assert miss['matches'][0]['code'] == '102101540.IB'
        assert miss['matches'][0]['text'] == '21湖南发展MTN002'
    finally:
        local.close()

    # Remote ES: code-first avoids querying paired name when code hits, falls back when code misses
    docs = [
        {
            'entity_type': 'bond',
            'entity_id': 'bond-102101540',
            'code': '102101540.IB',
            'codes': ['102101540.IB', '102101540'],
            'name': '湖南发展集团股份有限公司2021年度第二期中期票据',
            'short_name': '21湖南发展MTN002',
            'aliases': ['21湖南发展MTN002'],
            'active': True,
            'reviewed': True,
        }
    ]
    transport = _RemoteBondTransport(docs)
    remote = EsFuzzyService(es_base_url='http://example.invalid', es_timeout=5, use_env_credentials=False)
    remote._opener = lambda: transport
    try:
        ans = remote.fuzzy_match({'text': '102101540   21湖南发展MTN002 打折-5', 'entity_types': ['bond']})
        assert len(ans['matches']) == 1
        assert ans['matches'][0]['matched_on'] == 'code'
        all_bodies = json.dumps(transport.calls, ensure_ascii=False)
        assert '21湖南发展MTN002' not in all_bodies

        transport.calls.clear()
        ans_fb = remote.fuzzy_match({'text': '999999999   21湖南发展MTN002 打折-5', 'entity_types': ['bond']})
        assert len(ans_fb['matches']) == 1
        assert ans_fb['matches'][0]['code'] == '102101540.IB'
        assert ans_fb['matches'][0]['text'] == '21湖南发展MTN002'
    finally:
        remote.close()


def test_user_rule2_resolve_corpus_entities_dedups_collateral_and_msg_items():
    svc = _make_local_bond_es()
    try:
        col = {
            'record_id': 'col-1',
            'kind': 'COLLATERAL_RESULT',
            'source_message_id': 'm1',
            'source_message_ids': ['m1'],
            'bond_items': [{'bond_code': '102101540', 'market': 'IB', 'bond_name_raw': '24国开10'}],
        }
        dup_item = {
            'kind': 'COLLATERAL_RESULT',
            'source_message_id': 'm1',
            'bond_items': [{'bond_code': '102101540', 'market': 'IB', 'bond_name_raw': '24国开10'}],
        }
        engine_out = {'collateral_results': [col], 'message_items': [dup_item], 'state': {}}
        resolved = svc.resolve_corpus_entities(
            'money_market', {'message_id': 'm1', 'raw_text': '102101540 24国开10'}, engine_out
        )
        # 冲突风险只记录一次（不因 collateral_results + message_items 重复遍历产生双份）
        assert len(resolved['risk_flags']) == 1
    finally:
        svc.close()


def test_user_rule2_money_ui_view_dedups_collaterals_bonds_and_shows_reported_discount():
    msg = {
        'message_id': 'm1',
        'message_direction': 'received',
        'raw_text': '102101540   21湖南发展MTN002 打折-5',
        'conversation_id': 's1',
    }
    col_rec = {
        'record_id': 'col-1',
        'kind': 'COLLATERAL_RESULT',
        'source_message_ids': ['m1'],
        'bond_items': [
            {
                'bond_code': '102101540',
                'market': 'IB',
                'bond_name_raw': '21湖南发展MTN002',
                'discount_raw': None,
                'discount_ratio': None,
                'reported_discount_raw': '打折-5',
                'reported_discount_ratio': 0.95,
            },
            # 同记录内重复项应去重
            {
                'bond_code': '102101540',
                'market': 'IB',
                'bond_name_raw': '21湖南发展MTN002',
                'discount_raw': '打折-5',
                'discount_ratio': 0.95,
            },
        ],
    }
    dup_msg_item = {
        'kind': 'COLLATERAL_RESULT',
        'source_message_id': 'm1',
        'bond_items': [
            {
                'bond_code': '102101540',
                'market': 'IB',
                'bond_name_raw': '21湖南发展MTN002',
                'reported_discount_raw': '打折-5',
                'reported_discount_ratio': 0.95,
            }
        ],
    }
    result = {
        'collateral_results': [col_rec],
        'message_items': [dup_msg_item],
        'state': {'collateral_records': [col_rec]},
    }
    view = build_money_ui_view(msg, result, 5.0)
    assert len(view['money_collaterals']) == 1
    bonds = view['money_collaterals'][0]['bond_items']
    assert len(bonds) == 1
    assert bonds[0]['discount_raw'] == '打折-5'
    assert bonds[0]['discount_ratio'] == 0.95


# ===========================================================================
# 2. P0-4：内网生产运行时注入 OWN_* 本方身份与 REPO_DEAL_CONDITION_RULE
# ===========================================================================


def test_p0_4_intranet_runtime_injects_identity_and_deal_rule_and_ocr_args():
    with patch.object(sys, 'path', [str(ROOT / 'deploy/intranet'), *sys.path]):
        from runtime import service as intranet_service

    client = Mock()
    result_obj = {
        'processing_status': 'ok',
        'state': {},
        'deal_results': [],
        'message_analysis': {'ocr_text_normalized': '补发 240210.IB'},
    }
    client.parse.return_value = (result_obj, {'workflow_run_id': 'run-1', 'elapsed_seconds': 0.1})
    prev_deals = [{'deal_id': 'rd-1', 'fields': {}}]
    claim = {
        'message': {
            'message_id': 'm1',
            'raw_text': '说明 [/pic/a.png]',
            'message_direction': 'sent',
            'conversation_id': 'c1',
            'source_account_id': 's1',
        },
        'history': [],
        'state': {'deals': prev_deals, 'deal_seq': 7, 'collateral_records': []},
    }
    env = {
        'OWN_TRADER_UINS': '88001,88002',
        'REPO_DEAL_CONDITION_RULE': 'oral_required',
        'BUSINESS_ES_MODE': 'remote',
        'BUSINESS_ES_BASE_URL': 'http://127.0.0.1:1',
        'BUSINESS_ES_INDEX': 'hx_test',
    }
    with patch.dict(os.environ, env, clear=True):
        reader = intranet_service.load_master()
        try:
            with patch(
                'huaxia.repo_parser.fuzzy_enrichment.enrich_authoritative_ocr_result',
                return_value=(result_obj, {}),
            ) as enrich:
                intranet_service._parse_workflow(client, claim, reader)
        finally:
            reader.close()

    sent_msg = client.parse.call_args.args[0]
    assert sent_msg['deal_condition_rule'] == 'oral_required'
    assert sent_msg['identity_profile']['enable_test_mask_aliases'] is False
    assert sent_msg['identity_profile']['own_trader_uins'] == ['88001', '88002']
    assert enrich.call_args.kwargs['deal_condition_rule'] == 'oral_required'
    assert enrich.call_args.kwargs['prev_deals'] == prev_deals
    assert enrich.call_args.kwargs['prev_deal_seq'] == 7

    # 不覆盖消息自带值
    client.reset_mock()
    custom_claim = {
        'message': {
            **claim['message'],
            'raw_text': '你好',
            'deal_condition_rule': 'confirmed_or_oral',
            'identity_profile': {'canonical_name': '自定义机构', 'enable_test_mask_aliases': True},
        },
        'history': [],
        'state': {},
    }
    with patch.dict(os.environ, {'REPO_DEAL_CONDITION_RULE': 'oral_required'}, clear=True):
        intranet_service._parse_workflow(client, custom_claim, None)
    sent_custom = client.parse.call_args.args[0]
    assert sent_custom['deal_condition_rule'] == 'confirmed_or_oral'
    assert sent_custom['identity_profile']['canonical_name'] == '自定义机构'


# ===========================================================================
# 3. P0-5：EsFuzzyService.__init__ 拒绝非法 es_index
# ===========================================================================


@pytest.mark.parametrize('bad', ['../_cluster/settings?pretty#', '.', '..', 'a/b', 'idx?x', 'idx#', 'UPPER', '   '])
def test_p0_5_es_fuzzy_init_rejects_unsafe_index(bad):
    with pytest.raises(ValueError, match='ES_INDEX_INVALID'):
        EsFuzzyService(es_base_url='http://127.0.0.1:9200', es_index=bad, use_env_credentials=False)


# ===========================================================================
# 4. P0-1：tester_private 下 POST /v1/identity/config 与 POST /v1/workflows/config 返回回放头
# ===========================================================================


def test_p0_1_post_config_endpoints_include_tester_replay_header():
    hub = SimpleNamespace(
        require_tester_dify=True,
        source_auth=SourceAuthRegistry(),
        parser_router=ParserMasterRouter(),
        upstream_webhook_secret=None,
        logger=logging.getLogger('test.p0_1'),
        db_store=None,
        own_identity_snapshot=lambda: {'canonical_name': '华夏理财'},
        update_own_identity=lambda body: {'canonical_name': '华夏理财'},
        workflows_config_snapshot=lambda: {'engine_mode': 'dify', 'workflows': {}},
        update_workflows_config=lambda body: {'engine_mode': 'dify', 'workflows': {}},
        _hold_existing_session_ref=lambda *_a, **_k: contextlib.nullcontext(None),
    )
    server = MsgReceiverHTTPServer(
        ('127.0.0.1', 0),
        make_receiver_handler(hub, tester_private=True),
    )
    th = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
    th.start()
    try:
        for method, path, body in (
            ('GET', '/v1/identity/config', None),
            ('POST', '/v1/identity/config', {'own_trader_uins': ['10001']}),
            ('GET', '/v1/workflows/config', None),
            ('POST', '/v1/workflows/config', {'engine_mode': 'dify'}),
        ):
            conn = http.client.HTTPConnection('127.0.0.1', server.server_address[1], timeout=10)
            try:
                raw = json.dumps(body).encode() if body is not None else None
                conn.request(method, path, body=raw, headers={'Content-Type': 'application/json'})
                resp = conn.getresponse()
                resp.read()
                assert resp.status == 200, (method, path, resp.status)
                assert resp.getheader('X-Huaxia-Tester-Replay') == '1', (method, path)
            finally:
                conn.close()
    finally:
        server.shutdown()
        server.server_close()
        th.join(timeout=3)


# ===========================================================================
# 5. P1-3 + P2-2 + P2-3：批解析容错收敛、scope 回写、tester:: 淘汰、step handler 原图透传
# ===========================================================================


def test_p1_3_run_batch_cancels_same_session_tail_and_waits_inflight():
    executed: list[str] = []
    other_started = threading.Event()
    other_finished = threading.Event()

    def step(msg: dict, prev: str):
        mid = msg['message_id']
        executed.append(mid)
        if mid == 's1-m1':
            other_started.wait(timeout=2.0)
            raise RuntimeError('BOOM_S1')
        if mid == 's2-m1':
            other_started.set()
            time.sleep(0.08)
            other_finished.set()
        return {'mid': mid}, prev

    msgs = [
        {'message_id': 's1-m1', 'session_id': 's1', 'source_account_id': 'a', 'conversation_id': 's1'},
        {'message_id': 's2-m1', 'session_id': 's2', 'source_account_id': 'a', 'conversation_id': 's2'},
        {'message_id': 's1-m2', 'session_id': 's1', 'source_account_id': 'a', 'conversation_id': 's1'},
        {'message_id': 's1-m3', 'session_id': 's1', 'source_account_id': 'a', 'conversation_id': 's1'},
    ]
    with SessionParallelDispatcher(step, max_workers=2) as disp:
        with pytest.raises(RuntimeError, match='BOOM_S1'):
            disp.run_batch(msgs)
        # 返回时在途 s2-m1 必须已收敛，且失败会话 s1 的后续 m2/m3 绝未执行
        assert other_finished.is_set()
        assert 's1-m2' not in executed and 's1-m3' not in executed


def test_p1_3_parse_batch_writes_back_normalized_scope_no_422():
    hub = SessionEngineHub(
        tester_sandbox=True,
        tester_settings_snapshot={'BUSINESS_ES_MODE': 'raw'},
        engine_mode='dsl',
        llm_enabled=False,
        es_service=EsFuzzyService(use_env_credentials=False),
        kafka_bootstrap_servers='',
        start_background_workers=False,
    )
    try:
        out = hub.parse_batch(
            [
                {'domain': 'spot_bond', 'session_id': 'same-s', 'raw_text': '你好', 'role': 'sent'},
                {
                    'domain': 'spot_bond',
                    'session_id': 'same-s',
                    'conversation_id': 'same-s',
                    'raw_text': '收到',
                    'role': 'received',
                },
            ]
        )
        assert out['total_messages'] == 2
    finally:
        hub.close()


def test_p2_2_evict_dispatcher_session_clears_both_namespaces():
    evicted: list[str] = []
    hub = SimpleNamespace(_dispatcher=SimpleNamespace(evict_session=lambda k: evicted.append(k) or True))
    ok = SessionEngineHub._evict_dispatcher_session(hub, 'spot_bond', 's-99')
    assert ok is True
    assert evicted == ['spot_bond::s-99', 'tester::spot_bond::s-99']


def test_p2_3_step_handlers_pass_images_and_strip_original_images():
    encoded = encode_images([{'bytes': _PNG_1X1}])

    for factory, label in (
        (make_spot_bond_step_handler, 'spot'),
        (make_money_market_step_handler, 'money'),
    ):
        captured: list[tuple] = []

        class FakeClient:
            def parse(self, wire_msg, prev_state, history, image_paths, *, master_data=None):
                json.dumps(wire_msg, ensure_ascii=False)
                captured.append((wire_msg, image_paths))
                return (
                    {
                        'message_id': wire_msg['message_id'],
                        'conversation_id': wire_msg['conversation_id'],
                        'processing_status': 'ok',
                        'state': {'conversation_id': wire_msg['conversation_id']},
                    },
                    {'workflow_run_id': 'r1'},
                )

        handler = factory(dify_client=FakeClient())
        msg = {
            'message_id': f'm-{label}',
            'session_id': f's-{label}',
            'conversation_id': f's-{label}',
            'source_account_id': 'a1',
            'raw_text': '见图 [/pic/a.png]',
            'original_images': encoded,
        }
        handler(msg, '{}')
        assert len(captured) == 1
        wire_msg, img_paths = captured[0]
        assert 'original_images' not in wire_msg
        assert len(img_paths) == 1 and img_paths[0]['bytes'] == _PNG_1X1

        # 内存 bytes 形态也应被剥离而不触发 JSON TypeError
        raw_msg = {**msg, 'message_id': f'm-{label}-raw', 'original_images': [{'status': 'available', 'bytes': _PNG_1X1}]}
        handler(raw_msg, '{}')
        wire_msg2, img_paths2 = captured[1]
        assert 'original_images' not in wire_msg2
        assert len(img_paths2) == 1 and img_paths2[0]['bytes'] == _PNG_1X1


# ===========================================================================
# 6. P1-12 + P1-14：workflow_candidates 路由、转发模板与图文换行/附件
# ===========================================================================


def test_p1_12_spot_bond_party_segment_and_no_useless_org_calls():
    # 1) 含机构词的债券（24兴业银行CD001）必须判 bond，不误判 org
    spans = _query_spans('24兴业银行CD001 卖给 华夏合盈46号', 'spot_bond', {'message_direction': 'sent'})
    assert spans == [('bond', 0, '24兴业银行CD001'), ('plan', 15, '华夏合盈46号')]

    # 2) keep 拆连续子区间，不回吞中间券码（卖给右侧与买入方标签段）
    spans_mid = _query_spans('华夏合盈46号 卖给 中信证券 240210.IB 招商银行', 'spot_bond', {'message_direction': 'received'})
    org_texts = [t for k, _, t in spans_mid if k == 'org']
    bond_texts = [t for k, _, t in spans_mid if k == 'bond']
    assert bond_texts == ['240210.IB']
    assert org_texts and all('240210.IB' not in ot for ot in org_texts)
    assert all('中信证券' in ot and '招商银行' in ot for ot in org_texts)

    # 3) _SIDE_LABEL 复用 party_segment
    spans_side = _query_spans('买入方：华夏合盈46号 24兴业银行CD001', 'spot_bond', {'message_direction': 'sent'})
    assert ('bond', 12, '24兴业银行CD001') in spans_side
    assert ('plan', 4, '华夏合盈46号') in spans_side

    # 4) spot_bond 双侧标签含 Tier-2 本方证据时锁定转发视角，不把裸对手户送 plan
    spans_relay = _query_spans(
        '本方产品：华夏合盈46号，对手产品：稳利1号', 'spot_bond', {'message_direction': 'received'}
    )
    assert [(k, t) for k, _, t in spans_relay] == [('plan', '华夏合盈46号')]

    # 5) spot_bond workflow_candidates 不发无用 org 查询（避免伪 MASTER_LOOKUP_UNAVAILABLE）
    calls: list[dict] = []

    class Probe:
        def fuzzy_match_cached(self, query, *, respect_circuit_breaker=False):
            calls.append(query)
            if query['entity_types'] == ['org']:
                raise RuntimeError('ORG_SHOULD_NOT_BE_CALLED')
            return {'matches': []}

    out = workflow_candidates(
        Probe(),
        'spot_bond',
        {'message_id': 'm1', 'message_direction': 'received', 'raw_text': '中信证券 卖给华夏合盈46号 240210.IB'},
        [],
    )
    assert out is None
    assert all(c['entity_types'] != ['org'] for c in calls)


def test_p1_12_money_external_guard_own_org_exclusion_and_relay():
    # 1) 资金 sent 拦截 Tier-0 外部户进 plan
    s1 = _query_spans('招银理财招睿1号 借 7D 5000万 1.85', 'money_market', {'message_direction': 'sent'})
    assert all(k != 'plan' for k, _, _ in s1)

    # 2) 排除本方机构查 org
    s2 = _query_spans('华夏理财 借 7D 5000万 1.85', 'money_market', {'message_direction': 'sent'})
    assert all(k != 'org' for k, _, _ in s2)

    # 3) 无标点同时含机构+券时进入切分
    s3 = _query_spans('招商银行 验券 240210', 'money_market', {'message_direction': 'received'})
    assert {k for k, _, _ in s3} == {'org', 'bond'}

    # 4) 转发模板 本方户 + 对手机构 保留对手机构
    s4 = _query_spans(
        '本方账户：华夏合盈1号\n对手机构：招商银行', 'money_market', {'message_direction': 'received'}
    )
    assert [(k, t) for k, _, t in s4] == [('plan', '华夏合盈1号'), ('org', '招商银行')]


def test_p1_14_media_query_mixed_with_images_and_crlf_transcript():
    svc = _make_local_bond_es()
    try:
        # 1) mixed 带有效 images_present=True 替换占位符后放行查询
        m1 = {
            'message_id': 'm1',
            'content_type': 'mixed',
            'images_present': True,
            'message_direction': 'sent',
            'raw_text': '[/pic/a.png] 240210.IB 2.15',
        }
        r1 = workflow_candidates(svc, 'spot_bond', m1, [])
        assert r1 and r1['records']
        assert r1['records'][0]['bond_code'] == '240210.IB'
        assert m1['raw_text'][r1['records'][0]['start'] : r1['records'][0]['end']] == '240210.IB'

        # 2) mixed 带有效 original_images 同样放行查询
        m2 = {
            'message_id': 'm2',
            'content_type': 'mixed',
            'original_images': [{'status': 'available', 'data_base64': base64.b64encode(_PNG_1X1).decode()}],
            'message_direction': 'sent',
            'raw_text': '240210.IB 见图',
        }
        r2 = workflow_candidates(svc, 'spot_bond', m2, [])
        assert r2 and r2['records']

        # 3) \r\n 换行 + 转录含 \n 时 endswith(transcript) 正常识别且坐标精确
        m3 = {
            'message_id': 'm3',
            'content_type': 'mixed',
            'ocr_status': 'ok',
            'ocr_text_normalized': '240210.IB\n240402.IB',
            'message_direction': 'sent',
            'raw_text': '[/pic/a.png] 说明\r\n240210.IB\r\n240402.IB',
        }
        r3 = workflow_candidates(svc, 'spot_bond', m3, [])
        assert r3 and len(r3['records']) == 2
        for rec in r3['records']:
            assert m3['raw_text'][rec['start'] : rec['end']] == rec['text']
    finally:
        svc.close()


# ===========================================================================
# 7. P1-13：is_generic_boilerplate_span 与 Pass 1 精确匹配
# ===========================================================================


@pytest.mark.parametrize(
    'name',
    [
        '上海国际信托有限公司',
        '北京国际信托有限公司',
        '中国证券金融股份有限公司',
        '中国投资有限责任公司',
        '中国银行理财',
    ],
)
def test_p1_13_real_large_orgs_not_boilerplate(name):
    assert is_generic_boilerplate_span(name) is False


def test_p1_13_pass1_exact_match_never_blocked_by_boilerplate():
    # 构造一个甚至会命中纯通用词拼接规则的真实机构全称（如「资产管理有限公司」以外的「金融投资控股集团有限公司」）
    custom_org = '国际金融投资控股有限公司'
    assert is_generic_boilerplate_span(custom_org) is True  # 模糊阶段仍视作泛词

    docs = [
        {
            'entity_type': 'institution',
            'entity_id': 'org-sh',
            'code': 'ORG_SHIT',
            'name': '上海国际信托有限公司',
            'short_name': '上海信托',
            'aliases': ['上海信托'],
            'active': True,
            'reviewed': True,
        },
        {
            'entity_type': 'institution',
            'entity_id': 'org-custom',
            'code': 'ORG_CUSTOM',
            'name': custom_org,
            'short_name': custom_org,
            'aliases': [],
            'active': True,
            'reviewed': True,
        },
    ]
    transport = _RemoteBondTransport(docs)
    remote = EsFuzzyService(es_base_url='http://example.invalid', es_timeout=5, use_env_credentials=False)
    remote._opener = lambda: transport
    try:
        # 1) 上海国际信托有限公司 远端精确命中
        hit1 = remote.lookup_best_entity('上海国际信托有限公司', ('org',))
        assert hit1 is not None and hit1['entity_id'] == 'org-sh'

        # 2) 即便被 is_generic_boilerplate_span 判为 True 的全称，Pass 1 精确匹配仍能命中
        hit2 = remote.lookup_best_entity(custom_org, ('org',))
        assert hit2 is not None and hit2['entity_id'] == 'org-custom'

        # 3) _prefetch_mentions_msearch 不得把精确全称预写入空缓存
        remote._query_cache.clear()
        warmed = remote._prefetch_mentions_msearch(
            [('上海国际信托有限公司', ('org',), 20), (custom_org, ('org',), 20)]
        )
        assert warmed == 2
        res_cached = remote.fuzzy_match_cached({'text': custom_org, 'entity_types': ['org'], 'size': 20})
        assert any(m['entity_id'] == 'org-custom' for m in res_cached['matches'])
    finally:
        remote.close()


# ===========================================================================
# 8. P1-15：旁路 _hx_archive_v1 与 _side_truncated 统一解码
# ===========================================================================


def test_p1_15_wire_side_decode_and_truncated_marker_filter():
    from huaxia.workflow_wire import (
        load_workflow_side_list,
        load_workflow_side_output,
        restore_message_analysis_side,
        restore_workflow_side_outputs,
    )

    big_analysis = {
        'ocr_text_normalized': '图中 240210.IB 2.15',
        'ignored_reason': 'MEDIA_CAPTION',
        **{f'k{i}': 'v' * 30 for i in range(4000)},
    }
    archived_ma = workflow_side_json(big_analysis)
    assert '_hx_archive_v1' in archived_ma
    assert load_workflow_side_output(archived_ma) == big_analysis

    # 列表含 _side_truncated 哨兵标记应被过滤，但合法业务项保留
    trunc_list_json = json.dumps(
        [
            {'role': 'quote_bond', 'raw_text': '240210.IB'},
            {'_side_truncated': True, 'total_items': 50, 'kept_items': 1, 'omitted_items': 49},
        ],
        ensure_ascii=False,
    )
    cleaned = load_workflow_side_list(trunc_list_json)
    assert cleaned == [{'role': 'quote_bond', 'raw_text': '240210.IB'}]

    res_obj: dict = {}
    restore_workflow_side_outputs(
        res_obj,
        {
            'message_analysis_json': archived_ma,
            'entity_lookup_requests_json': trunc_list_json,
            'deal_results_json': json.dumps(
                [{'deal_id': 'd1'}, {'_side_truncated': True, 'omitted_items': 10}], ensure_ascii=False
            ),
        },
    )
    assert res_obj['message_analysis'] == big_analysis
    assert res_obj['entity_lookup_requests'] == [{'role': 'quote_bond', 'raw_text': '240210.IB'}]
    assert res_obj['deal_results'] == [{'deal_id': 'd1'}]
    assert restore_message_analysis_side({}, {'message_analysis_json': archived_ma})['message_analysis'] == big_analysis


def test_p1_15_dify_context_client_and_rule_engine_and_batch_test():
    # 1) DifyContextClient.parse 解码旁路归档与过滤 _side_truncated
    big_analysis = {
        'ocr_text_normalized': '图中成交 240210.IB',
        **{f'f{i}': 'x' * 30 for i in range(4000)},
    }
    archived_ma = workflow_side_json(big_analysis)
    client = DifyContextClient(base_url='http://example.invalid', api_key='k')
    fake_body = {
        'workflow_run_id': 'run-side-1',
        'data': {
            'id': 'run-side-1',
            'status': 'succeeded',
            'elapsed_time': 0.2,
            'outputs': {
                'result_json': json.dumps({'message_id': 'm1', 'processing_status': 'ok'}),
                'state_json': json.dumps({'conversation_id': 'c1', 'source_account_id': 'a1'}),
                'message_analysis_json': archived_ma,
                'entity_lookup_requests_json': json.dumps(
                    [{'role': 'quote_bond', 'raw_text': '240210.IB'}, {'_side_truncated': True, 'omitted_items': 5}]
                ),
                'deal_results_json': json.dumps(
                    [{'deal_id': 'd-1'}, {'_side_truncated': True, 'total_items': 9, 'kept_items': 1, 'omitted_items': 8}]
                ),
            },
        },
    }
    with patch.object(client, '_request', return_value=fake_body):
        parsed, _ = client.parse({'message_id': 'm1', 'conversation_id': 'c1', 'source_account_id': 'a1'})
    assert parsed['message_analysis']['ocr_text_normalized'] == '图中成交 240210.IB'
    assert parsed['entity_lookup_requests'] == [{'role': 'quote_bond', 'raw_text': '240210.IB'}]
    assert parsed['deal_results'] == [{'deal_id': 'd-1'}]

    # 2) RuleEngine 接入 restore_workflow_side_outputs（含 _side_truncated 过滤）
    engine = RuleEngine()
    fake_packed = {
        'result_json': json.dumps({'message_id': 'm1', 'processing_status': 'ok', 'changes': []}),
        'state_json': json.dumps({'conversation_id': 'c1', 'source_account_id': 'a1'}),
        'entity_lookup_requests_json': json.dumps(
            [{'role': 'quote_bond', 'raw_text': '240210.IB'}, {'_side_truncated': True, 'omitted_items': 3}]
        ),
        'deal_results_json': json.dumps([{'deal_id': 'd-2'}, {'_side_truncated': True, 'omitted_items': 2}]),
        'message_analysis_json': archived_ma,
    }
    with patch('huaxia.msg_parser.rules.engine._spot_output_pack', return_value=fake_packed):
        outcome = engine.run(
            {
                'message_id': 'm1',
                'conversation_id': 'c1',
                'source_account_id': 'a1',
                'message_direction': 'sent',
                'message_time': '2026-12-22T09:00:00+08:00',
                'raw_text': '240210.IB bid 2.15 3000',
            }
        )
    assert outcome.result['entity_lookup_requests'] == [{'role': 'quote_bond', 'raw_text': '240210.IB'}]
    assert outcome.result['deal_results'] == [{'deal_id': 'd-2'}]
    assert outcome.result['message_analysis']['ocr_text_normalized'] == '图中成交 240210.IB'

    # 3) scripts/batch_test.py 解码超长归档 result_json
    full_result = {
        'message_id': 'm-big',
        'processing_status': 'ok',
        'current_results': [{'inquiry_id': f'i-{i}', 'fields': {'memo': 'z' * 80}} for i in range(1000)],
    }
    packed_res = pack_workflow_object(full_result, 'result', 74999)
    assert '_hx_archive_v1' in packed_res

    class FakeOpener:
        def open(self, request, timeout):
            payload = {
                'workflow_run_id': 'run-big',
                'data': {
                    'id': 'run-big',
                    'status': 'succeeded',
                    'elapsed_time': 0.1,
                    'outputs': {'result_json': packed_res},
                },
            }
            return io.BytesIO(json.dumps(payload).encode('utf-8'))

    row = batch_test.call_workflow(
        {
            'case_id': 'c-big',
            'input': {'message_id': 'm-big', 'raw_text': 'test', 'content_type': 'text'},
            'expected': {'processing_status': 'ok'},
        },
        'http://example.invalid',
        'k',
        10,
        time.perf_counter(),
        opener=FakeOpener(),
    )
    assert row['error'] is None
    assert len(row['actual']['current_results']) == 1000


# ===========================================================================
# 9. P1-25 + P1-27：repo_deals_view 不伪造 T+0；ACCT_PAT 完整期号 + 换成
# ===========================================================================


def test_p1_25_repo_deals_view_does_not_fabricate_t0():
    msg = {'message_id': 'm1', 'message_direction': 'sent', 'raw_text': '成交', 'conversation_id': 's1'}
    deal = {
        'deal_id': 'rd-1',
        'inquiry_id': 'i1',
        'status': 'confirmed',
        'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.85, 'amount_wan': 5000.0},
    }
    view = build_money_ui_view(msg, {'deal_results': [deal], 'state': {'deals': [deal]}}, 2.0)
    assert len(view['repo_deals']) == 1
    assert view['repo_deals'][0]['settlement_speed'] == ''


def test_p1_27_local_fast_acct_pat_keeps_full_serial_and_supports_huancheng():
    state = {
        'inquiries': [
            {
                'inquiry_id': 'i1',
                'status': 'draft',
                'fields': {
                    'funding_direction': '借',
                    'tenor': '7D',
                    'amount_wan': 5000.0,
                    'rate_pct': 1.85,
                    'our_account_raw': '华夏合盈46号',
                },
            }
        ],
        'quotes': [],
        'sources': {},
        'seen_message_ids': [],
        'focus_id': 'i1',
    }
    for text, expected_field, expected_acct in (
        ('本方户改为华夏理财固收1号', 'our_account_raw', '华夏理财固收1号'),
        ('本方户换成华夏理财固收1号', 'our_account_raw', '华夏理财固收1号'),
        ('这笔换成华夏理财固收1号', 'our_account_raw', '华夏理财固收1号'),
        ('发华夏理财固收1号', 'counterparty_account_raw', '华夏理财固收1号'),
        ('本方户改成华夏理财1号这个产品', 'our_account_raw', '华夏理财1号'),
        ('本方户改成华夏理财固收1号对手户用招商银行理财2号', 'our_account_raw', '华夏理财固收1号'),
        ('本方户改成华夏信用债1号', 'our_account_raw', '华夏信用债1号'),
        ('本方户改成华夏理财这个产品', 'our_account_raw', '华夏理财'),
    ):
        msg = {
            'message_id': 'm2',
            'message_direction': 'sent',
            'message_time': '2026-12-22T09:10:00+08:00',
            'raw_text': text,
            'conversation_id': 's1',
            'source_account_id': 'a1',
        }
        payload = _build_grounded_money_dsl_events(msg, state)
        events = payload.get('events') or []
        assert events, text
        assert events[0]['fields'].get(expected_field) == expected_acct, (text, events)


# ===========================================================================
# 10. 收口回归：P1-6 债券配对与 money 域过滤 + P2 内网/旁路/ES批预取/多图校验
# ===========================================================================


def test_closeout_p1_6_bond_pairing_and_money_cue_filtering():
    from huaxia.workflow_candidates import _BOND_SPAN, _SPOT_BOND_CLUE_RE, find_paired_bond_spans

    real_bonds = [
        ('102480001', '24万科MTN001'),
        ('102480002', '24万华化学MTN001'),
        ('240001', '24天风01'),
        ('102480003', '24天津城投MTN001'),
        ('102480004', '24上汽MTN001'),
        ('102480005', '24上海国资MTN001'),
        ('102480006', '24上海机场MTN001'),
        ('102480007', '24日照港MTN001'),
        ('102480008', '24内蒙高路MTN001'),
        ('240009', '24亿纬01'),
        ('102480010', '24元禾MTN001'),
        ('032400011', '24周口城投PPN001'),
    ]
    for code, name in real_bonds:
        line = f'{code} {name} 打折-5'
        pairs = find_paired_bond_spans(line)
        assert len(pairs) == 1, (line, pairs)
        (cs, ce), (ns, ne) = pairs[0]
        assert line[cs:ce] == code and line[ns:ne] == name
        assert _BOND_SPAN.search(name), name
        assert _SPOT_BOND_CLUE_RE.search(name), name
        money_spans = _query_spans(name, 'money_market', {'message_direction': 'received'})
        assert any(k == 'bond' for k, _, _ in money_spans), (name, money_spans)

    # 真正的数量/期限/时间组合不被误识别为债券简称，也不触发 money 域无用 bond 查询
    for noise in ('借24万', '借24万元', '出24万左右', '借24天', '借24个月', '24日到期', '24元', '出24亿'):
        assert not _BOND_SPAN.search(noise), noise
        assert _query_spans(noise, 'money_market', {'message_direction': 'sent'}) == [], noise
    assert find_paired_bond_spans('240210 24万') == []
    assert find_paired_bond_spans('240210 24天') == []

    # money 域扩展债种线索与 has_org 共现不短路漏 bond 查询
    for cue in ('口行', '二永', '中票', '短融', '超短融', '永续', '二级', '次级', '铁道'):
        spans = _query_spans(f'借7D 5000万 押{cue}', 'money_market', {'message_direction': 'sent'})
        assert any(k == 'bond' for k, _, _ in spans), (cue, spans)
    for org_bond in ('兴业银行二级资本债', '工商银行永续债', '中国银行存单'):
        spans = _query_spans(org_bond, 'money_market', {'message_direction': 'received'})
        assert any(k == 'bond' for k, _, _ in spans), (org_bond, spans)


def test_closeout_intranet_dirty_deal_seq_and_deepcopy_prev_deals():
    with patch.object(sys, 'path', [str(ROOT / 'deploy/intranet'), *sys.path]):
        from runtime import service as intranet_service

    client = Mock()
    result_obj = {
        'processing_status': 'ok',
        'state': {},
        'deal_results': [],
        'message_analysis': {'ocr_text_normalized': '补发 240210.IB'},
    }
    client.parse.return_value = (result_obj, {'workflow_run_id': 'run-dirty', 'elapsed_seconds': 0.1})
    orig_deals = [{'deal_id': 'rd-1', 'fields': {'tenor': '7D'}}]

    def mutating_enrich(res, **kw):
        kw['prev_deals'][0]['fields']['tenor'] = 'MUTATED'
        return res, {}

    env = {
        'BUSINESS_ES_MODE': 'remote',
        'BUSINESS_ES_BASE_URL': 'http://127.0.0.1:1',
        'BUSINESS_ES_INDEX': 'hx_test',
    }
    for dirty_seq in ('bad', True, {'x': 1}):
        claim = {
            'message': {
                'message_id': 'm1',
                'raw_text': '说明 [/pic/a.png]',
                'message_direction': 'sent',
                'conversation_id': 'c1',
                'source_account_id': 's1',
            },
            'history': [],
            'state': {'deals': orig_deals, 'deal_seq': dirty_seq, 'collateral_records': []},
        }
        with patch.dict(os.environ, env, clear=True):
            reader = intranet_service.load_master()
            try:
                with patch(
                    'huaxia.repo_parser.fuzzy_enrichment.enrich_authoritative_ocr_result',
                    side_effect=mutating_enrich,
                ) as enrich:
                    intranet_service._parse_workflow(client, claim, reader)
            finally:
                reader.close()
        assert enrich.call_args.kwargs['prev_deal_seq'] == 0
        assert orig_deals[0]['fields']['tenor'] == '7D'


def test_closeout_restore_message_analysis_side_fills_empty_and_none():
    from huaxia.workflow_wire import restore_message_analysis_side

    side = json.dumps({'ocr_text_normalized': '图内正文', 'ignored_reason': 'MEDIA_CAPTION'}, ensure_ascii=False)
    res_empty = {'message_analysis': {'ocr_text_normalized': '', 'ignored_reason': None}}
    restore_message_analysis_side(res_empty, {'message_analysis_json': side})
    assert res_empty['message_analysis']['ocr_text_normalized'] == '图内正文'
    assert res_empty['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'

    # 已有非空值不被覆盖
    res_existing = {'message_analysis': {'ocr_text_normalized': '原值', 'ignored_reason': ''}}
    restore_message_analysis_side(res_existing, {'message_analysis_json': side})
    assert res_existing['message_analysis']['ocr_text_normalized'] == '原值'
    assert res_existing['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'


def test_closeout_resolve_entity_batch_prefetch_uses_non_entity_noise_filter():
    svc = EsFuzzyService(es_base_url='http://example.invalid', es_timeout=5, use_env_credentials=False)
    prefetched: list = []
    svc._can_use_remote_prefetch = lambda: True
    svc._prefetch_mentions_msearch = lambda items, deadline=None: prefetched.extend(items)
    svc.lookup_best_entity = lambda text, types, warnings=None: None
    try:
        # 含通用词但非纯噪声的计划名（会被 is_generic_boilerplate_span 拦截，但不属于 _is_non_entity_noise_span）
        assert is_generic_boilerplate_span('债券投资管理计划') is True
        reqs = [
            {'ref': 'r1', 'role': 'our_account', 'entity_types': ['plan'], 'raw_text': '债券投资管理计划'},
            {'ref': 'r2', 'role': 'counterparty_institution', 'entity_types': ['org'], 'raw_text': '中国银行股份有限公司'},
            {'ref': 'r3', 'role': 'counterparty_institution', 'entity_types': ['org'], 'raw_text': '好的'},
        ]
        svc.resolve_entity_batch(reqs)
        queries = [q for q, _, _ in prefetched]
        assert '债券投资管理计划' in queries
        assert '中国银行股份有限公司' in queries
        assert '好的' not in queries
    finally:
        svc.close()


def test_closeout_extract_step_images_mixed_size_and_max_attachments():
    from huaxia.im_protocol import MAX_ATTACHMENTS
    from huaxia.session_dispatcher import _extract_step_images

    b1 = _PNG_1X1
    b2 = _PNG_1X1 + b'\x00'
    import hashlib
    d1 = hashlib.sha256(b1).hexdigest()
    d2 = hashlib.sha256(b2).hexdigest()

    # 1) 混合 bytes + data_base64 逐项分流
    mixed = _extract_step_images({
        'original_images': [
            {'bytes': b1, 'sha256': d1, 'size_bytes': len(b1)},
            {'status': 'available', 'data_base64': base64.b64encode(b2).decode('ascii'), 'sha256': d2, 'size_bytes': len(b2)},
        ]
    })
    assert mixed == [{'bytes': b1, 'sha256': d1}, {'bytes': b2, 'sha256': d2}]

    # 2) bytes 项 size_bytes 校验
    with pytest.raises(ValueError, match='IMAGE_IDENTITY_MISMATCH'):
        _extract_step_images({'original_images': [{'bytes': b1, 'size_bytes': len(b1) + 1}]})
    with pytest.raises(ValueError, match='IMAGE_IDENTITY_MISMATCH'):
        _extract_step_images({'original_images': [{'bytes': b1, 'size_bytes': True}]})

    # 3) bytes 项超 MAX_ATTACHMENTS 拒收
    with pytest.raises(ValueError, match='IMAGE_LIST_INVALID'):
        _extract_step_images({'original_images': [{'bytes': b1} for _ in range(MAX_ATTACHMENTS + 1)]})

    # 4) 混合缺件返回空列表，不采用子集
    assert _extract_step_images({
        'original_images': [
            {'bytes': b1},
            {'status': 'missing', 'data_base64': base64.b64encode(b2).decode('ascii')},
        ]
    }) == []
