import http.server
import json
import os
from pathlib import Path
import re
import socketserver
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.msg_receiver_service import (
    MsgReceiverHTTPServer,
    SessionEngineHub,
    ThreeRouteDownstreamPusher,
    build_hub_from_env,
    get_or_compile_dsl_executor,
    load_env_file,
    make_receiver_handler,
)
from huaxia.msg_tester_web import (
    MockDownstreamStore,
    ReceiverGatewayClient,
    TesterWebHTTPServer,
    build_preset_catalog,
    build_presets,
    make_tester_handler,
)

ROOT = Path(__file__).resolve().parents[1]


class _LocalDify118StubServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def _start_real_dsl_backed_dify118_server(domain: str, expected_key: str, app_name: str, dsl_rel_path: str):
    """启动一个内嵌真实 Dify 1.18 DSL 节点的本地 Dify 1.18 HTTP API 桩服务（验证 /v1/info 与 /v1/workflows/run）。"""
    dsl_exec = get_or_compile_dsl_executor(ROOT / dsl_rel_path, domain=domain)
    calls: list[dict] = []

    class DifyHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def _reply(self, code: int, body: dict):
            raw = json.dumps(body, ensure_ascii=False).encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.headers.get('Authorization') != f'Bearer {expected_key}':
                return self._reply(401, {'code': 'unauthorized', 'message': 'Invalid API key'})
            if self.path == '/v1/info':
                calls.append({'method': 'GET', 'path': self.path})
                return self._reply(200, {'name': app_name, 'mode': 'workflow', 'tags': [domain]})
            return self._reply(404, {'error': 'not_found'})

        def do_POST(self):
            if self.headers.get('Authorization') != f'Bearer {expected_key}':
                return self._reply(401, {'code': 'unauthorized', 'message': 'Invalid API key'})
            if self.path == '/v1/workflows/run':
                length = int(self.headers.get('Content-Length') or '0')
                body = json.loads(self.rfile.read(length).decode('utf-8'))
                inputs = body.get('inputs') or {}
                msg = json.loads(inputs['message_json'])
                prev_state = json.loads(inputs.get('state_json') or '{}')
                hist = json.loads(inputs.get('history_json') or '[]')
                calls.append({'method': 'POST', 'path': self.path, 'message_id': msg['message_id']})
                if domain == 'spot_bond':
                    res, _ = dsl_exec.execute_spot_bond(msg, prev_state, hist)
                else:
                    res, _ = dsl_exec.execute_money_market(msg, prev_state, hist)
                st_obj = res.pop('state', {})
                run_id = f'wfr-{domain}-{len(calls):04d}'
                return self._reply(200, {
                    'workflow_run_id': run_id,
                    'task_id': f'tsk-{len(calls):04d}',
                    'data': {
                        'id': run_id,
                        'status': 'succeeded',
                        'elapsed_time': 0.012,
                        'outputs': {
                            'result_json': json.dumps(res, ensure_ascii=False),
                            'state_json': json.dumps(st_obj, ensure_ascii=False),
                            'processing_status': res.get('processing_status', 'ok'),
                        },
                    },
                })
            return self._reply(404, {'error': 'not_found'})

    srv = _LocalDify118StubServer(('127.0.0.1', 0), DifyHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    host, port = srv.server_address
    return srv, f'http://{host}:{port}/v1', calls


class MsgReceiverAndTesterWebIntegrationTests(unittest.TestCase):
    def setUp(self):
        # 本类仍验证旧管理/查询路由的业务结果：按测试方案显式声明非公开模式（不把断言改成 404）。
        _env_patch = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'})
        _env_patch.start()
        self.addCleanup(_env_patch.stop)
        self._tmp = tempfile.TemporaryDirectory(prefix='hx-dual-svc-')
        self.tmp_path = Path(self._tmp.name)
        self.env_file = self.tmp_path / 'msg_receiver.env'
        self.env_file.write_text('ENGINE_MODE=auto\n', encoding='utf-8')

        # 1. 启动独立纯后端 msg_receiver 服务（实时编译执行 Dify 1.18 YAML DSL 节点）
        self.pusher = ThreeRouteDownstreamPusher(timeout=5)
        self.hub = SessionEngineHub(
            engine_mode='auto',
            env_file_path=self.env_file,
            max_workers=6,
            pusher=self.pusher,
            journal_path=self.tmp_path / 'journal.jsonl',
        )
        self.rec_server = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(self.hub))
        rec_host, rec_port = self.rec_server.server_address
        self.rec_url = f'http://{rec_host}:{rec_port}'
        self.rec_thread = threading.Thread(target=self.rec_server.serve_forever, daemon=True)
        self.rec_thread.start()

        # 2. 启动独立前后端手工验证服务 msg_tester_web，并将 msg_receiver 现券三路下游 URL 绑定到测试台回调端点
        self.gateway = ReceiverGatewayClient(self.rec_url, timeout=20)
        self.mock_ds = MockDownstreamStore()
        self.catalog = build_preset_catalog()
        self.presets = build_presets()
        self.web_server = TesterWebHTTPServer(
            ('127.0.0.1', 0),
            make_tester_handler(
                self.gateway,
                self.mock_ds,
                self.presets,
                preset_catalog=self.catalog,
                web_config={'default_domain': 'spot_bond', 'demo_step_delay_ms': 0, 'env_file': str(self.tmp_path / 'web.env')},
            ),
        )
        web_host, web_port = self.web_server.server_address
        self.web_url = f'http://{web_host}:{web_port}'
        self.web_thread = threading.Thread(target=self.web_server.serve_forever, daemon=True)
        self.web_thread.start()

        cb = f'{self.web_url}/mock-downstream/v1'
        code, _ = self.gateway.call('POST', '/v1/downstream/config', {
            'inquiry_url': f'{cb}/inquiry',
            'deal_url': f'{cb}/deal',
            'batch_quote_url': f'{cb}/batch-quote',
        })
        self.assertEqual(code, 200)
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def tearDown(self):
        self.web_server.shutdown()
        self.web_server.server_close()
        self.rec_server.shutdown()
        self.rec_server.server_close()
        self._tmp.cleanup()

    def _web_get(self, path: str) -> tuple[int, bytes, str]:
        with self._opener.open(self.web_url + path, timeout=15) as resp:
            return resp.status, resp.read(), resp.headers.get('Content-Type', '')

    def _web_post_json(self, path: str, payload: dict) -> tuple[int, dict]:
        req = urllib.request.Request(
            self.web_url + path,
            data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
            headers={'Content-Type': 'application/json; charset=utf-8'},
            method='POST',
        )
        with self._opener.open(req, timeout=25) as resp:
            return resp.status, json.loads(resp.read().decode('utf-8'))

    def test_ui_aurora_glass_domain_isolation_and_spot_bid_ofr_deal_five_elements(self):
        """验证 2026 Aurora Glass 页面结构、现券/资金三路接口隔离、收券 Bid2.55 询 Ofr2.60 目标高亮与成交五要素。"""
        st, html_bytes, ctype = self._web_get('/')
        self.assertEqual(st, 200)
        self.assertIn('text/html', ctype)
        html = html_bytes.decode('utf-8')
        self.assertIn('aurora-bg', html)
        self.assertIn('glass-panel', html)
        self.assertIn('spot-inspector-group', html)
        self.assertIn('money-inspector-group', html)
        # 现券三路推送卡片必须严格位于 spot-inspector-group 内，不在 money-inspector-group 内
        spot_grp_idx = html.index('id="spot-inspector-group"')
        money_grp_idx = html.index('id="money-inspector-group"')
        ds_card_idx = html.index('id="spot-downstream-card"')
        self.assertGreater(ds_card_idx, spot_grp_idx)
        self.assertLess(ds_card_idx, money_grp_idx)
        self.assertNotIn('询价接口', html[money_grp_idx:html.index('<!-- ==================== 弹窗')])

        # Turn 1: 对手方发私域盘口 -> 实时编译执行现券 Dify DSL 并触发【批量报价接口】
        code1, t1 = self._web_post_json('/api/messages/parse', {
            'domain': 'spot_bond',
            'session_id': '我方交易员-平安信用债',
            'our_party': '我方交易员',
            'counterparty': '平安信用债',
            'message_direction': 'received',
            'raw_text': '4.44Y+N 242580011.IB 25工行永续债01BC AAA --/2.60* --/2000 中债估值:2.5600 【平安】',
        })
        self.assertEqual(code1, 200)
        self.assertTrue(t1['execution_engine'].startswith('dify-dsl:huaxia-spot-bond-context.yml#'))
        self.assertEqual(len(t1['ui_view']['batch_quotes']), 1)
        self.assertEqual(t1['downstream_deliveries'][0]['route'], 'batch_quote')
        self.assertEqual(t1['downstream_deliveries'][0]['status'], 'delivered')

        # Turn 2: 我方收券，实际 bid 2.55，询 ofr 2.60 -> 必须把 Ofr 2.60 高亮标识出来，并推送【实时询价接口】
        code2, t2 = self._web_post_json('/api/messages/parse', {
            'domain': 'spot_bond',
            'session_id': '我方交易员-平安信用债',
            'our_party': '我方交易员',
            'counterparty': '平安信用债',
            'message_direction': 'sent',
            'raw_text': '25工行永续债01BC 我要收券，实际bid 2.55，询ofr 2.60 2000万',
        })
        self.assertEqual(code2, 200)
        v2 = t2['ui_view']
        self.assertEqual(v2['our_direction'], 'bid')
        self.assertEqual(v2['bid_yield_pct'], 2.55)
        self.assertEqual(v2['ofr_yield_pct'], 2.60)
        self.assertEqual(v2['highlighted_target_side'], 'ofr')
        self.assertEqual(v2['highlighted_target_yield_pct'], 2.60)
        self.assertEqual(t2['downstream_deliveries'][0]['route'], 'inquiry')

        # Turn 3: 对手方发正式成交回执单 -> 完整提取额外五要素，并推送【成交接口】
        code3, t3 = self._web_post_json('/api/messages/parse', {
            'domain': 'spot_bond',
            'session_id': '我方交易员-平安信用债',
            'our_party': '我方交易员',
            'counterparty': '平安信用债',
            'message_direction': 'received',
            'raw_text': '【平安】1) 4.44Y + N  242580011  25工行永续债01BC  2.26行权  2000  12.04+0 信银理财 出给 中国理财',
        })
        self.assertEqual(code3, 200)
        v3 = t3['ui_view']
        self.assertTrue(v3['is_deal'])
        d3 = v3['deal_info']
        self.assertEqual(d3['remaining_tenor'], '4.44Y + N')
        self.assertEqual(d3['exercise_flag'], '行权')
        self.assertTrue(d3['is_exercise'])
        self.assertEqual(d3['our_direction'], 'bid')
        self.assertEqual(d3['counterparty'], '信银理财')
        self.assertEqual(d3['clearing_time'], '12.04+0')
        deal_dlvs = [d for d in t3['downstream_deliveries'] if d['route'] == 'deal']
        self.assertEqual(len(deal_dlvs), 1)
        self.assertEqual(deal_dlvs[0]['status'], 'delivered')

    def test_domain_specific_presets_sequential_live_dify_dsl_execution_and_zero_money_downstream(self):
        """验证现券(>=3个)与资金(>=3个)分场景案例均为零预置Mock原始语料，并模拟前端逐条发送实时调用 Dify DSL 解析。"""
        st_sp, sp_raw, _ = self._web_get('/api/presets?domain=spot_bond')
        st_mm, mm_raw, _ = self._web_get('/api/presets?domain=money_market')
        self.assertEqual(st_sp, 200)
        self.assertEqual(st_mm, 200)
        spot_presets = json.loads(sp_raw.decode('utf-8'))['presets']
        money_presets = json.loads(mm_raw.decode('utf-8'))['presets']

        self.assertEqual(len(spot_presets), 3)
        self.assertEqual(len(money_presets), 3)
        self.assertTrue(all(p['domain'] == 'spot_bond' for p in spot_presets))
        self.assertTrue(all(p['domain'] == 'money_market' for p in money_presets))

        # 确认下发的案例列表中绝无任何预置 parsed 结果字段
        for p in [*spot_presets, *money_presets]:
            for m in p['messages']:
                self.assertNotIn('parsed', m)
                self.assertNotIn('ui_view', m)
                self.assertTrue(m['raw_text'].strip())

        # 先记录当前现券下游推送计数，随后逐条跑完所有 4 个资金案例，确认现券三路接口推送计数【零增长】！
        _, ds_before_raw, _ = self._web_get('/api/mock-downstream/records')
        counts_before_money = json.loads(ds_before_raw.decode('utf-8'))['counts']

        money_results_by_id: dict[str, list[dict]] = {}
        for p in money_presets:
            sid = f"{p['our_party']}-{p['counterparty']}"
            self._web_post_json('/api/sessions/reset', {'domain': 'money_market', 'session_id': sid})
            turns = []
            for m in p['messages']:
                code, turn = self._web_post_json('/api/messages/parse', {
                    'domain': 'money_market',
                    'session_id': m.get('session_id') or sid,
                    'our_party': m['our_party'],
                    'counterparty': m['counterparty'],
                    'role': m['role'],
                    'raw_text': m['raw_text'],
                })
                self.assertEqual(code, 200)
                self.assertTrue(turn['execution_engine'].startswith('dify-dsl:huaxia-context.yml#'))
                self.assertEqual(turn['downstream_deliveries'], [])
                turns.append(turn)
            money_results_by_id[p['preset_id']] = turns

        _, ds_after_raw, _ = self._web_get('/api/mock-downstream/records')
        counts_after_money = json.loads(ds_after_raw.decode('utf-8'))['counts']
        self.assertEqual(counts_before_money, counts_after_money, '资金场景严禁触发任何现券三路下游接口推送')

        # 核验 4 个资金案例各自核心解析准确性
        # 案例1：正回购询价 -> 改利率 1.543 -> 减量 4800 -> 增量 5450 -> 改户 青禾稳健20号
        m1 = money_results_by_id['money_repo_flow']
        self.assertEqual(m1[1]['ui_view']['huaxia_repo_direction'], '正回购')
        self.assertEqual(m1[1]['ui_view']['inquiry_status'], 'confirmed')
        self.assertEqual(m1[2]['ui_view']['rate_pct'], 1.543)
        self.assertEqual(m1[3]['ui_view']['amount_wan'], 4800.0)
        self.assertEqual(m1[4]['ui_view']['amount_wan'], 5450.0)
        self.assertEqual(m1[5]['ui_view']['our_account_raw'], '青禾稳健20号')

        # 案例2：双单并行(隔夜+7D) -> 定向修改 -> 第一笔隔夜撤单，第二笔7D保留
        m2 = money_results_by_id['money_dual_inquiry_cancel']
        self.assertEqual(len(m2[-1]['ui_view']['money_inquiries']), 2)
        inqs_by_tenor = {x['tenor']: x for x in m2[-1]['ui_view']['money_inquiries']}
        self.assertEqual(inqs_by_tenor['1D']['status'], 'cancelled')
        self.assertEqual(inqs_by_tenor['1D']['amount_wan'], 7950.0)
        self.assertNotEqual(inqs_by_tenor['7D']['status'], 'cancelled')
        self.assertEqual(inqs_by_tenor['7D']['rate_pct'], 1.552)

        # 案例3：资金询价 + 押券清单 + 逐券准入折扣核验（绝不把95折/90折当回购利率）
        m3 = money_results_by_id['money_collateral_check']
        self.assertEqual(m3[-1]['ui_view']['rate_pct'], 1.52)
        self.assertEqual(m3[-1]['ui_view']['inquiry_status'], 'confirmed')
        # 同一券单分两次答复，累计卡片保留整单，当前明细只显示本轮点名的券。
        submitted, partial, completed = m3[1:4]

        def bond_key(bond):
            return bond['bond_code'], bond['market']

        def verdict(bond):
            return bond.get('eligibility'), bond.get('discount_raw'), bond.get('discount_ratio')

        self.assertEqual(len(submitted['engine_result']['collateral_results']), 1)
        opening = submitted['engine_result']['collateral_results'][0]
        batch_id = opening.get('record_id')
        self.assertTrue(batch_id)
        original_keys = [bond_key(bond) for bond in opening['bond_items']]
        self.assertEqual(len(set(original_keys)), 3)
        message_ids = []
        for turn, positions, answered, discounts in (
            (submitted, (0, 1, 2), 0, 0),
            (partial, (0, 1), 2, 1),
            (completed, (2,), 3, 2),
        ):
            engine, view = turn['engine_result'], turn['ui_view']
            message_ids.append(view['message_id'])
            self.assertEqual(len(engine['collateral_results']), 1)
            record = engine['collateral_results'][0]
            self.assertEqual(record['record_id'], batch_id)
            self.assertEqual(record['source_message_ids'], message_ids)
            bonds = record['bond_items']
            self.assertEqual([bond_key(bond) for bond in bonds], original_keys)
            self.assertEqual([bool(b.get('eligibility')) for b in bonds], [i < answered for i in range(3)])
            self.assertEqual(sum(bool(b.get('discount_raw')) for b in bonds), discounts)

            self.assertEqual(len(view['money_collaterals']), 1)
            card = view['money_collaterals'][0]
            self.assertEqual(card['record_id'], batch_id)
            self.assertEqual([bond_key(b) for b in card['bond_items']], original_keys)
            for visible, stored in zip(card['bond_items'], bonds, strict=True):
                self.assertEqual(visible['eligibility'], stored.get('eligibility') or '待核验')
                self.assertEqual(visible.get('discount_ratio'), stored.get('discount_ratio'))

            selected = [bonds[i] for i in positions]
            rows = view['money_rows']
            self.assertEqual([row['债券代码'] for row in rows], ['.'.join(bond_key(b)) for b in selected])
            self.assertEqual([row['是否可质押'] for row in rows], [b.get('eligibility') for b in selected])
            self.assertEqual([link['collateral_id'] for link in view['money_row_links']], [batch_id] * len(selected))

        earlier = partial['engine_result']['collateral_results'][0]['bond_items']
        final = completed['engine_result']['collateral_results'][0]['bond_items']
        self.assertEqual([verdict(b) for b in earlier[:2]], [verdict(b) for b in final[:2]])
        self.assertEqual(
            m3[4]['engine_result']['collateral_results'],
            completed['engine_result']['collateral_results'],
        )

        # 逐条跑完所有 3 个现券案例，确认全部实时调用现券 Dify DSL 成功并触发三路推送
        spot_results_by_id: dict[str, list[dict]] = {}
        for p in spot_presets:
            sid = f"{p['our_party']}-{p['counterparty']}"
            self._web_post_json('/api/sessions/reset', {'domain': 'spot_bond', 'session_id': sid})
            turns = []
            for m in p['messages']:
                code, turn = self._web_post_json('/api/messages/parse', {
                    'domain': 'spot_bond',
                    'session_id': m.get('session_id') or sid,
                    'our_party': m['our_party'],
                    'counterparty': m['counterparty'],
                    'role': m['role'],
                    'raw_text': m['raw_text'],
                })
                self.assertEqual(code, 200)
                self.assertTrue(turn['execution_engine'].startswith('dify-dsl:huaxia-spot-bond-context.yml#'))
                turns.append(turn)
            spot_results_by_id[p['preset_id']] = turns

        self.assertEqual(len(spot_results_by_id['batch_quotes_25'][0]['ui_view']['batch_quotes']), 9)
        self.assertEqual(len(spot_results_by_id['batch_quotes_25'][1]['ui_view']['batch_quotes']), 25)

    def test_flexible_env_and_independent_live_dify_118_workflows_for_spot_and_money(self):
        """验证通过 .env 及 /api/workflows/config 为现券与资金独立绑定两个不同远端 Dify 1.18 工作流并实时调用。"""
        spot_srv, spot_url, spot_calls = _start_real_dsl_backed_dify118_server(
            'spot_bond', 'app-spot-live-key-118', '华夏现券多券上下文识别', 'dify/huaxia-spot-bond-context.yml'
        )
        money_srv, money_url, money_calls = _start_real_dsl_backed_dify118_server(
            'money_market', 'app-money-live-key-118', '华夏资金上下文识别', 'dify/huaxia-context.yml'
        )
        self.addCleanup(spot_srv.server_close)
        self.addCleanup(spot_srv.shutdown)
        self.addCleanup(money_srv.server_close)
        self.addCleanup(money_srv.shutdown)

        # 1. 热配置现券与资金指向各自独立的 Dify 1.18 服务与 API Key，并持久化写入 msg_receiver.env
        code_cfg, cfg_resp = self._web_post_json('/api/workflows/config', {
            'engine_mode': 'dify',
            'demo_step_delay_ms': 120,
            'persist_env': True,
            'workflows': {
                'spot_bond': {
                    'mode': 'dify',
                    'base_url': spot_url,
                    'api_key': 'app-spot-live-key-118',
                },
                'money_market': {
                    'mode': 'dify',
                    'base_url': money_url,
                    'api_key': 'app-money-live-key-118',
                },
            },
        })
        self.assertEqual(code_cfg, 200)
        wfs = cfg_resp['receiver_workflows']['workflows']
        self.assertEqual(wfs['spot_bond']['active_driver'], 'dify-http')
        self.assertEqual(wfs['money_market']['active_driver'], 'dify-http')

        # 核验 .env 文件已被持久化更新，且用 load_env_file + build_hub_from_env 可直接加载双 Dify 工作流
        env_txt = self.env_file.read_text(encoding='utf-8')
        self.assertIn(f'DIFY_SPOT_BOND_BASE_URL={spot_url}', env_txt)
        self.assertIn('DIFY_SPOT_BOND_API_KEY=app-spot-live-key-118', env_txt)
        self.assertIn(f'DIFY_MONEY_BASE_URL={money_url}', env_txt)
        self.assertIn('DIFY_MONEY_API_KEY=app-money-live-key-118', env_txt)

        with patch.dict(os.environ, {}, clear=True):
            load_env_file(self.env_file, override=True)
            reloaded_hub = build_hub_from_env(self.hub.logger, env_file_path=self.env_file)
            self.assertIsNotNone(reloaded_hub.spot_dify)
            self.assertIsNotNone(reloaded_hub.money_dify)
            self.assertEqual(reloaded_hub.spot_dify.base_url, spot_url)
            self.assertEqual(reloaded_hub.money_dify.base_url, money_url)

        # 2. 探测两个工作流 /info 连通性
        c_p1, p1 = self._web_post_json('/api/workflows/probe', {'domain': 'spot_bond'})
        c_p2, p2 = self._web_post_json('/api/workflows/probe', {'domain': 'money_market'})
        self.assertEqual(c_p1, 200)
        self.assertEqual(c_p2, 200)
        self.assertTrue(p1['ok'] and p1['name_matched'])
        self.assertTrue(p2['ok'] and p2['name_matched'])

        # 3. 发送现券与资金消息，验证各自真实命中对应的远端 Dify /v1/workflows/run
        c_s, t_s = self._web_post_json('/api/messages/parse', {
            'domain': 'spot_bond',
            'session_id': 'live-dify-spot',
            'our_party': '我方交易员',
            'counterparty': '国利信用债',
            'role': '我方',
            'raw_text': '242580034.IB 25成都银行永续债01 我要收券，实际bid 2.55，询ofr 2.60 2000万',
        })
        self.assertEqual(c_s, 200)
        self.assertTrue(t_s['execution_engine'].startswith('dify-http:wfr-spot_bond-'))
        self.assertEqual(t_s['ui_view']['highlighted_target_side'], 'ofr')

        c_m, t_m = self._web_post_json('/api/messages/parse', {
            'domain': 'money_market',
            'session_id': 'live-dify-money',
            'our_party': '华夏资金交易员',
            'counterparty': '股份行资金台',
            'role': '我方',
            'raw_text': '青禾稳健19号借7D，6200万，1.57%，发海岳信托锦程8号。',
        })
        self.assertEqual(c_m, 200)
        self.assertTrue(t_m['execution_engine'].startswith('dify-http:wfr-money_market-'))
        self.assertEqual(t_m['ui_view']['huaxia_repo_direction'], '正回购')
        self.assertEqual(t_m['downstream_deliveries'], [])
        self.assertEqual(len([x for x in spot_calls if x['method'] == 'POST']), 1)
        self.assertEqual(len([x for x in money_calls if x['method'] == 'POST']), 1)

    def test_scheme_a_fuzzy_inquiry_and_four_column_xlsx_parse_plus_sequential_import(self):
        """验证下载 4 列标准 .xlsx 模板并通过 /api/parse-import-file 拆解逐条发送解析，核验方案A模糊询盘链路。"""
        st, xlsx_bytes, _ = self._web_get('/api/template.xlsx')
        self.assertEqual(st, 200)
        self.assertEqual(xlsx_bytes[:4], b'PK\x03\x04')

        req = urllib.request.Request(
            self.web_url + '/api/parse-import-file?filename=template.xlsx',
            data=xlsx_bytes,
            headers={'Content-Type': 'application/octet-stream'},
            method='POST',
        )
        with self._opener.open(req, timeout=20) as resp:
            parsed_file = json.loads(resp.read().decode('utf-8'))

        raw_msgs = parsed_file['messages']
        self.assertEqual(len(raw_msgs), 11)

        turns = []
        for m in raw_msgs:
            code, turn = self._web_post_json('/api/messages/parse', {
                'domain': 'spot_bond',
                'session_id': m['session_id'],
                'our_party': m['our_party'],
                'counterparty': m['counterparty'],
                'role': m['role'],
                'raw_text': m['raw_text'],
            })
            self.assertEqual(code, 200)
            turns.append(turn)

        t_fuzzy = turns[3]['ui_view']
        self.assertIn('FUZZY_INQUIRY', t_fuzzy['intent_codes'])
        self.assertTrue(t_fuzzy['inquiry_id'].startswith('sfi-'))
        sfi_id = t_fuzzy['inquiry_id']

        self.assertEqual(turns[4]['ui_view']['bond_code'], '232580016')
        self.assertEqual(turns[4]['ui_view']['parent_fuzzy_inquiry_id'], sfi_id)
        self.assertEqual(turns[5]['ui_view']['bond_code'], '242580017')
        self.assertEqual(turns[5]['ui_view']['parent_fuzzy_inquiry_id'], sfi_id)
        self.assertTrue(turns[6]['ui_view']['inquiry_id'].startswith('si-'))
        self.assertEqual(turns[6]['ui_view']['parent_fuzzy_inquiry_id'], sfi_id)
        self.assertTrue(turns[9]['ui_view']['is_deal'])
        self.assertTrue(turns[10]['ui_view']['is_deal'])
        self.assertEqual(turns[10]['ui_view']['deal_info']['counterparty'], '信银理财')

    def test_all_seven_screenshot_batch_blocks_and_gbk_csv_import(self):
        """验证截图 60ecd333...png 全部 7 段原始批量报价识别推送，以及 Windows GBK 编码 4 列 CSV 导入。"""
        all_msgs = [
            json.loads(ln)
            for ln in (ROOT / 'datasets/spot_bond/messages.jsonl').read_text(encoding='utf-8').splitlines()
            if ln.strip()
        ]
        expected_counts = {'C2': 9, 'C3': 5, 'C4': 6, 'C5': 2, 'C6': 3, 'C7': 25, 'C8': 1}
        for cell, exp_n in expected_counts.items():
            sample = next(m for m in all_msgs if m['source_sheet'] == '批量语料' and m['source_cell'] == cell)
            code, res = self._web_post_json('/api/messages/parse', {
                'domain': 'spot_bond',
                'session_id': f'batch-verify-{cell}',
                'our_party': '我方交易员',
                'counterparty': '经纪商行情台',
                'message_direction': 'received',
                'raw_text': sample['raw_text'],
            })
            self.assertEqual(code, 200)
            from tests.spot_market_receipt_checks import is_unsolicited_terminal_block

            # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md §4，message_scope._board_ranges）：
            # 仅对手单券纯终端播报过滤为 MARKET_SCREEN；多只券粘在一行的制式盘口（如 C4 含 6 只券）须逐券拆档为 batch_quote。
            if exp_n == 1 and is_unsolicited_terminal_block(sample['raw_text']):
                from huaxia.spot_bond_parser import parse_market_quotes

                parsed, _ = parse_market_quotes(sample['raw_text'])
                self.assertEqual(len(parsed), exp_n)
                view = res['ui_view']
                self.assertEqual(view['ignored_reason'], 'MARKET_SCREEN')
                self.assertFalse(view['batch_quotes'])
                self.assertFalse(view['deal_list'])
                self.assertFalse(view['active_inquiries'])
                self.assertFalse(res['downstream_deliveries'])
            else:
                self.assertEqual(len(res['ui_view']['batch_quotes']), exp_n, f'{cell} quote count mismatch')
                self.assertEqual(res['downstream_deliveries'][0]['route'], 'batch_quote')

        gbk_csv = (
            '消息角色,我方,对方,消息内容\r\n'
            '我方,交易员A,国利,242580017.IB 25农行永续债01BC bid 2.23 5000\r\n'
            '对方,交易员A,国利,2.24可以给5000\r\n'
            '我方,交易员A,国利,24给我吧\r\n'
            '对方,交易员A,国利,done\r\n'
        ).encode('gb18030')
        req = urllib.request.Request(
            self.web_url + '/api/import-file?domain=spot_bond&filename=windows_gbk.csv&reset=1',
            data=gbk_csv,
            headers={'Content-Type': 'application/octet-stream'},
            method='POST',
        )
        with self._opener.open(req, timeout=15) as resp:
            out = json.loads(resp.read().decode('utf-8'))
        self.assertEqual(out['total_messages'], 4)
        self.assertTrue(out['results'][-1]['ui_view']['is_deal'])
        self.assertEqual(out['results'][-1]['ui_view']['deal_info']['yield_pct'], 2.24)

    def test_ui_click_turn_never_scrolls_chat_list_and_zero_external_cdn(self):
        """回归核验：点击左侧历史对话气泡仅原地切换 .selected 样式，绝不调用 renderChatList 或篡改 scrollTop，且零外链 CDN。"""
        _, html_bytes, _ = self._web_get('/')
        html = html_bytes.decode('utf-8')
        self.assertIn('row.onclick = () => selectTurnInPlace(idx);', html)
        fn_start = html.index('function selectTurnInPlace(idx)')
        fn_end = html.index('function buildTurnRowElement', fn_start)
        fn_body = html[fn_start:fn_end]
        self.assertNotIn('renderChatList', fn_body)
        self.assertNotIn('scrollTop', fn_body)
        self.assertNotIn('scrollHeight', fn_body)
        self.assertNotIn('https://', html)

        # 核验左上角文案、500ms气泡淡入淡出、去掉横向滚动条、距右边界10px、窄屏省略号…、title显示全称及自动演示间隔2s
        self.assertIn('华夏理财|语料解析测试验证', html)
        self.assertIn('transition: opacity 500ms ease-in-out', html)
        self.assertIn('animation: msgFadeIn 500ms ease-in-out both;', html)
        self.assertNotIn('overflow-x: auto', html)
        self.assertIn('padding: 9px 10px 9px 15px;', html)
        self.assertIn('grid-template-columns: minmax(0, 44fr) minmax(0, 56fr);', html)
        self.assertIn('text-overflow: ellipsis;', html)
        self.assertIn('title="${escapeHtml(fullTitle)}"', html)
        self.assertIn('.slice(0, 3)', html)
        self.assertIn('stepDelayMs: 2000', html)

        _, preset_res = self._web_post_json('/api/presets/run', {'preset_id': 'fuzzy_eryong'})
        turn1 = preset_res['batch']['results'][0]['ui_view']
        turn2 = preset_res['batch']['results'][1]['ui_view']
        # 首轮本方转发只展示券信息，下一轮独立询价仍应建单。
        first = preset_res["batch"]["results"][0]
        self.assertEqual(turn1["message_direction"], "sent")
        self.assertEqual(turn1["intent_codes"], ["BOND_INFO"])
        self.assertEqual(turn1["inquiry_status"], "")
        self.assertEqual(turn1["inquiry_id"], "")
        self.assertEqual(turn1["batch_quotes"], [])
        for key in ("bid_yield_pct", "ofr_yield_pct", "bid_volume_wan", "ofr_volume_wan"):
            self.assertIsNone(turn1[key])
        result = first["engine_result"]
        self.assertEqual(result["quote_results"], [])
        self.assertEqual(result["current_results"], [])
        self.assertEqual(result["message_analysis"]["target_quote_ids"], [])
        identity = {k: turn1[k] for k in ("bond_name", "bond_code", "market")}
        self.assertTrue(all(identity.values()))
        self.assertEqual(result["message_analysis"]["bond_mentions"], [identity])
        (row,) = first["business_rows"]
        self.assertEqual(row["intent_category"], "券信息")
        self.assertEqual(row["bond_name"], turn1["bond_name"])
        self.assertEqual(row["bond_code"], f"{turn1['bond_code']}.{turn1['market']}")
        for key in ("our_price", "our_volume_wan", "counter_price", "counter_volume_wan"):
            self.assertIsNone(row[key])
        self.assertEqual(first["mq_deliveries"], [])
        self.assertIn('NEW_INQUIRY', turn2['intent_codes'])
        self.assertEqual(turn2['bid_yield_pct'], 2.26)

        _, hi_res = self._web_post_json('/api/presets/run', {'preset_id': 'bid_ask_ofr_highlight'})
        turn4_hi = hi_res['batch']['results'][3]['ui_view']
        self.assertEqual(len(turn4_hi['amendments']), 1)
        fields_logged = [op['field'] for op in turn4_hi['amendments'][0]['operations']]
        self.assertEqual(fields_logged, ['yield_pct'])

    def test_es_four_file_sync_auto_segmented_fuzzy_match_and_corpus_entity_recognition(self):
        """端到端核验：四类 txt/zip 文件同步、分词自动识别类别与全称/简称/代码、以及资金/现券语料解析联动识别资管计划/理财产品/债券/机构。"""
        import copy
        import io
        import zipfile as _zf

        # 1. 核验测试平台已包含 ES 模糊匹配测试页且默认加载 4 类示例同步数据
        _, html_bytes, _ = self._web_get('/')
        html = html_bytes.decode('utf-8')
        self.assertIsNotNone(re.search(
            r"""<button\b(?=[^>]*\bid="tab-es")(?=[^>]*\bswitchDomain\('es_fuzzy'\))[^>]*>\s*模糊匹配\s*</button>""",
            html,
        ))
        self.assertIn('id="es-workspace"', html)
        self.assertNotIn('https://', html)

        st_code, es_st_raw, _ = self._web_get('/api/es/status?preview=5')
        self.assertEqual(st_code, 200)
        es_st = json.loads(es_st_raw.decode('utf-8'))
        self.assertEqual([x['code'] for x in es_st['enabled_types']], ['institution', 'bond', 'plan', 'product'])
        self.assertGreater(es_st['counts_by_type']['bond'], 10)
        self.assertGreater(es_st['counts_by_type']['institution'], 10)
        self.assertGreater(es_st['counts_by_type']['plan'], 5)
        self.assertGreater(es_st['counts_by_type']['product'], 5)

        # 核验示例 txt 下载端点
        smp_code, smp_raw, _ = self._web_get('/api/es/sample/bond')
        self.assertEqual(smp_code, 200)
        self.assertIn('110066,IB', smp_raw.decode('utf-8'))

        # 2. 对外模糊匹配接口：不传 entity_types 时自动在 4 类（机构/债券/资管计划/产品）间识别匹配字段及全称/简称/代码
        f_code, f_res = self._web_post_json('/api/es/fuzzy-match', {
            'text': '请问中信证券的华泰鸿利3号用华夏纯债30天A买110066.IB能做2000万吗',
        })
        self.assertEqual(f_code, 200)
        self.assertEqual(f_res['protocol'], 'huaxia.entity-fuzzy.v1')
        self.assertEqual(f_res['searched_types'], ['institution', 'bond', 'plan', 'product'])
        by_type = {m['entity_type']: m for m in f_res['matches']}
        self.assertIn('institution', by_type)
        self.assertEqual(by_type['institution']['full_name'], '中信证券股份有限公司')
        self.assertEqual(by_type['institution']['short_name'], '中信证券')
        self.assertEqual(by_type['institution']['code'], 'ORG100002')
        self.assertEqual(by_type['institution']['matched_field_label'], '简称')

        self.assertIn('plan', by_type)
        self.assertEqual(by_type['plan']['entity_type_label'], '资管计划')
        self.assertEqual(by_type['plan']['short_name'], '华泰鸿利3号')
        self.assertEqual(by_type['plan']['code'], 'PLAN202603')

        self.assertIn('product', by_type)
        self.assertEqual(by_type['product']['entity_type_label'], '产品')
        self.assertEqual(by_type['product']['short_name'], '华夏纯债30天A')
        self.assertEqual(by_type['product']['code'], 'PROD800001')

        self.assertIn('bond', by_type)
        self.assertEqual(by_type['bond']['entity_type_label'], '债券')
        self.assertEqual(by_type['bond']['code'], '110066.IB')
        self.assertEqual(by_type['bond']['short_name'], '99上海城建债')
        self.assertEqual(by_type['bond']['matched_field_label'], '代码')

        # 3. 验证纯代码子串包含 (7082 -> 7082.IB)、OCR 错字容错 (中讯证券 -> 中信证券, 金能转责 -> 金能转债) 与简称留空机构全称匹配
        f_code2, f_res2 = self._web_post_json('/api/es/fuzzy-match', {
            'text': '中讯证券与日照经济技术开发区书法家协会看下7082和金能转责',
        })
        self.assertEqual(f_code2, 200)
        codes_hit = {m['code']: m for m in f_res2['matches']}
        self.assertIn('ORG100002', codes_hit)
        self.assertEqual(codes_hit['ORG100002']['match_stage'], 'fuzzy')
        self.assertIn('82456017', codes_hit)
        self.assertEqual(codes_hit['82456017']['short_name'], '')
        self.assertEqual(codes_hit['82456017']['matched_field_label'], '全称')
        self.assertIn('7082.IB', codes_hit)
        self.assertEqual(codes_hit['7082.IB']['match_stage'], 'contains')
        self.assertIn('113549.SH', codes_hit)
        self.assertEqual(codes_hit['113549.SH']['short_name'], '金能转债')

        # 4. 验证上传包含 4 个 .txt + 4 个 .ok 的 .zip 压缩包流式同步接口 (/api/es/sync-upload)
        zbuf = io.BytesIO()
        with _zf.ZipFile(zbuf, 'w', _zf.ZIP_DEFLATED) as zf:
            for kind in ('bond', 'org', 'plan', 'prod'):
                p_txt = ROOT / 'datasets' / 'es_sync_samples' / f'hx_yingmi_{kind}_es_sync_20261208.txt'
                zf.writestr(p_txt.name, p_txt.read_bytes())
                zf.writestr(f'hx_yingmi_{kind}_es_sync_20261208.ok', b'')
        req_up = urllib.request.Request(
            self.web_url + '/api/es/sync-upload?filename=test_sync_20261208.zip&replace_type=1',
            data=zbuf.getvalue(),
            headers={'Content-Type': 'application/octet-stream'},
            method='POST',
        )
        with self._opener.open(req_up, timeout=15) as resp_up:
            up_out = json.loads(resp_up.read().decode('utf-8'))
        self.assertTrue(up_out['ok'])
        self.assertEqual(up_out['files_synced'], 4)
        self.assertEqual(up_out['ok_markers_seen'], 4)

        # 资金预设的债券、本方户和对手户按各自的业务槽位核对。
        _, mm_batch = self._web_post_json('/api/presets/run', {'preset_id': 'money_collateral_check'})
        mm_turns = mm_batch['batch']['results']
        # Turn 2: 纯数字券码 "券清单\n1105001\n1680102\n102400866" 自动通过 ES 代码包含识别出 3 只标准债券 (1105001.IB / 1680102.IB / 102400866.IB)
        t2_es_codes = [it['code'] for it in mm_turns[1]['ui_view']['es_entities']['items'] if it['entity_type'] == 'bond']
        self.assertEqual(t2_es_codes, ['1105001.IB', '1680102.IB', '102400866.IB'])
        # Turn 3 & Turn 4: 验券对券清单每只质押券均挂载完整 ES 债券主数据 (full_name / short_name / code)
        t3_bonds = [b for c in mm_turns[3]['ui_view']['money_collaterals'] for b in c['bond_items']]
        self.assertEqual([b['es_entity']['code'] for b in t3_bonds], ['1105001.IB', '1680102.IB', '102400866.IB'])
        # 同一索引里的手工命中不能越过本方、对手户的类型约束。
        v_last = mm_turns[-1]['ui_view']
        ours, theirs = v_last['our_account_raw'], v_last['counterparty_account_raw']
        self.assertTrue(ours and theirs)
        self.assertNotEqual(ours, theirs)
        plan_code = 'PLAN202600'
        plan_name = '海岳国际信托锦程8号集合资金资产管理计划'
        for text, kind, code, name in (
            (ours, 'product', 'PROD800000', '华夏理财固收纯债汇盈2号理财产品'),
            (theirs, 'plan', plan_code, plan_name),
        ):
            status, matches = self._web_post_json('/api/es/fuzzy-match', {'text': text})
            self.assertEqual(status, 200)
            self.assertIn((kind, code, name), [
                (m['entity_type'], m['code'], m['full_name']) for m in matches['matches']
            ])

        def assert_raw_accounts(view):
            self.assertEqual(view['our_account_raw'], ours)
            self.assertEqual(view['counterparty_account_raw'], theirs)
            self.assertIsNone(view['our_account_entity'])
            self.assertIsNone(view['counterparty_account_entity'])
            slots = view['es_entities']['slots']
            self.assertIsNone(slots.get('our_account'))
            self.assertIsNone(slots.get('counterparty_account'))
            self.assertFalse(any(m['entity_type'] in ('plan', 'product') for m in view['es_entities']['items']))

        assert_raw_accounts(v_last)

        # 只交换消息中的两个户名，再经同一套页面和接收器解析。仅本方的计划允许绑定。
        domain, original = self.presets[mm_batch['preset_id']]
        swapped = copy.deepcopy(original)

        def swap_accounts(text):
            names = {ours: theirs, theirs: ours}
            return re.sub('|'.join(map(re.escape, names)), lambda hit: names[hit[0]], text)

        for msg in swapped:
            msg['raw_text'] = swap_accounts(msg['raw_text'])
        self.presets['account-roles-swapped'] = (domain, swapped)
        status, batch = self._web_post_json('/api/presets/run', {'preset_id': 'account-roles-swapped'})
        self.assertEqual(status, 200)
        view = batch['batch']['results'][-1]['ui_view']

        def assert_plan_binding(view):
            self.assertEqual(view['our_account_raw'], theirs)
            self.assertEqual(view['counterparty_account_raw'], ours)
            self.assertIsNone(view['counterparty_account_entity'])
            plan = view['our_account_entity']
            self.assertEqual(plan['entity_type'], 'plan')
            self.assertEqual(plan['code'], plan_code)
            self.assertEqual(plan['full_name'], plan_name)

        assert_plan_binding(view)

        # 6. 验证独立 msg_receiver 原生兼容 QTrade / 企点 windows_reader POST /v1/qidian/batches (huaxia.qidian.v1) 协议
        batch_id = 'a' * 32
        qidian_payload = {
            'protocol': 'huaxia.qidian.v1',
            'source_id': 'qtrade-seat-01',
            'batch_id': batch_id,
            'status': {
                'client_running': True,
                'logged_in': True,
                'online': True,
                'account_id': '华夏资金交易员',
                'capture_status': 'live',
                'observed_at': '2026-12-08T10:30:00Z',
            },
            'messages': [
                {
                    'message_id': 'qt-msg-001',
                    'source_account_id': '华夏资金交易员',
                    'conversation_id': '券商对手席位',
                    'conversation_type': 'single',
                    'sender_id': '华夏资金交易员',
                    'message_direction': 'sent',
                    'message_time': '2026-12-08T18:30:00+08:00',
                    'content_type': 'text',
                    'raw_text': '汇盈2号借7D 5000万 1.52% 发海岳信托锦程8号',
                    'source_text_complete': True,
                    'source_sequence': 101,
                }
            ],
        }
        q_req = urllib.request.Request(
            self.rec_url + '/v1/qidian/batches',
            data=json.dumps(qidian_payload, ensure_ascii=False).encode('utf-8'),
            headers={'Content-Type': 'application/json'},
            method='POST',
        )
        with self._opener.open(q_req, timeout=15) as q_resp:
            self.assertEqual(q_resp.status, 200)
            self.assertEqual(q_resp.headers.get('X-Huaxia-Batch-ID'), batch_id)
            q_ack = json.loads(q_resp.read().decode('utf-8'))
        self.assertEqual(q_ack, {'protocol': 'huaxia.qidian.v1', 'source_id': 'qtrade-seat-01', 'batch_id': batch_id, 'accepted': True})

        # 相同 batch_id 原样重放幂等返回 200 且不重复入库会话轮次
        with self._opener.open(q_req, timeout=15) as q_resp_dup:
            self.assertEqual(q_resp_dup.status, 200)
        sess_code, sess_raw, _ = self._web_get('/api/sessions/money_market/' + urllib.parse.quote('华夏资金交易员-券商对手席位'))
        self.assertEqual(sess_code, 200)
        sess_detail = json.loads(sess_raw.decode('utf-8'))
        self.assertEqual(sess_detail['turn_count'], 1)
        assert_raw_accounts(sess_detail['turns'][0]['ui_view'])

        # 篡改相同 message_id 内容以新 batch_id 重放必须返回 409 MESSAGE_ID_CONTENT_CONFLICT
        tampered = copy.deepcopy(qidian_payload)
        tampered['batch_id'] = 'b' * 32
        tampered['messages'][0]['raw_text'] = '汇盈2号借7D 9999万 1.52% 发海岳信托锦程8号'
        t_req = urllib.request.Request(
            self.rec_url + '/v1/qidian/batches',
            data=json.dumps(tampered, ensure_ascii=False).encode('utf-8'),
            headers={'Content-Type': 'application/json'},
            method='POST',
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx_409:
            self._opener.open(t_req, timeout=15)
        self.assertEqual(ctx_409.exception.code, 409)

        # 企点入口也要能识别确属本方的计划，且不能把对方产品当成计划。
        swapped_payload = copy.deepcopy(qidian_payload)
        swapped_payload['batch_id'] = ('1' if batch_id[0] != '1' else '2') * len(batch_id)
        swapped_msg = swapped_payload['messages'][0]
        swapped_msg['message_id'] += '-swapped'
        swapped_msg['raw_text'] = swap_accounts(swapped_msg['raw_text'])
        swapped_req = urllib.request.Request(
            q_req.full_url,
            data=json.dumps(swapped_payload, ensure_ascii=False).encode('utf-8'),
            headers={'Content-Type': 'application/json'},
            method='POST',
        )
        with self._opener.open(swapped_req, timeout=15) as resp:
            self.assertEqual(resp.status, 200)
        sess_code, sess_raw, _ = self._web_get('/api/sessions/money_market/' + urllib.parse.quote('华夏资金交易员-券商对手席位'))
        self.assertEqual(sess_code, 200)
        updated = json.loads(sess_raw.decode('utf-8'))
        self.assertEqual(updated['turn_count'], 2)
        assert_plan_binding(updated['turns'][-1]['ui_view'])

    def test_es_ui_layout_cleanup_and_configurable_directory_fetch_scheduler(self):
        """验证 ES 模糊匹配页删除冗余顶部词片标签与四类统计指标、命中标签去“匹配”不换行，以及目录与抓取时间热配置和自动同步。"""
        import time
        from huaxia.es_sync_fuzzy import EsFuzzyService, MATCH_STAGE_LABELS, parse_sync_schedule

        # 1. 验证前端 HTML 已移除 es-tokens-strip 与 es-hit-institution 等顶部冗余统计框，且标签强制不换行
        code, html_bytes, _ = self._web_get('/')
        self.assertEqual(code, 200)
        html = html_bytes.decode('utf-8')
        self.assertNotIn('id="es-tokens-strip"', html)
        self.assertNotIn('id="es-hit-institution"', html)
        self.assertIn('id="es-cfg-schedule"', html)
        self.assertIn('id="es-cfg-require-ok"', html)
        self.assertEqual(MATCH_STAGE_LABELS['exact'], '精确')
        self.assertEqual(MATCH_STAGE_LABELS['contains'], '包含')
        self.assertEqual(MATCH_STAGE_LABELS['fuzzy'], '模糊')

        # 2. 验证统一抓取时间配置解析（支持每日定点 HH:MM、多时点、周期轮询 15m/1h/1s 及关闭，非法格式报错）
        s_daily = parse_sync_schedule('06:30, 18:00')
        self.assertEqual(s_daily['mode'], 'daily')
        self.assertEqual(s_daily['schedule_raw'], '06:30,18:00')
        self.assertEqual(s_daily['times'], [(6, 30), (18, 0)])

        s_iv = parse_sync_schedule('15m')
        self.assertEqual(s_iv['mode'], 'interval')
        self.assertEqual(s_iv['interval_seconds'], 900)

        s_off = parse_sync_schedule('off')
        self.assertFalse(s_off['enabled'])

        with self.assertRaises(ValueError):
            parse_sync_schedule('invalid-cron-xyz')

        # 3. 验证自定义目录 + require_ok_file + 指纹去重 + 后台线程自动轮询抓取
        with tempfile.TemporaryDirectory() as sync_tmp:
            sdir = Path(sync_tmp)
            bond_txt = sdir / 'hx_yingmi_bond_es_sync_20261209.txt'
            bond_txt.write_text('2026年测试新发国开债,26测试国开09,260299,IB\n', encoding='utf-8')

            srv = EsFuzzyService(sync_dir=sdir, sync_schedule='1s', require_ok_file=True, auto_start_scheduler=False)
            try:
                # 尚未落下 .ok 就绪文件时，禁止提前抓取半成品文件
                r_wait = srv.run_scheduled_sync_once()
                self.assertEqual(r_wait['status'], 'no_ready_files')
                self.assertEqual(srv.counts_by_type()['bond'], 0)

                # 上游写完并生成 .ok 文件后，自动抓取入库
                (sdir / 'hx_yingmi_bond_es_sync_20261209.ok').write_text('', encoding='utf-8')
                r_ok = srv.run_scheduled_sync_once()
                self.assertEqual(r_ok['status'], 'synced')
                self.assertEqual(srv.counts_by_type()['bond'], 1)
                hit = srv.fuzzy_match({'text': '询一下260299.IB'})
                self.assertEqual(hit['matches'][0]['code'], '260299.IB')
                self.assertEqual(hit['matches'][0]['match_stage_label'], '精确')

                # 文件未变化时再次触发自动跳过，零重复写库
                r_skip = srv.run_scheduled_sync_once()
                self.assertEqual(r_skip['status'], 'unchanged_skipped')

                # 启动真实后台 1s 轮询线程，验证新到达的机构文件 + .ok 被后台线程自动抓取
                srv.start_auto_sync_scheduler()
                (sdir / 'hx_yingmi_org_es_sync_20261209.txt').write_text('测试定时抓取证券股份有限公司,测试定时证券,ORG999001\n', encoding='utf-8')
                (sdir / 'hx_yingmi_org_es_sync_20261209.ok').write_text('', encoding='utf-8')
                deadline = time.time() + 4.0
                while time.time() < deadline and srv.counts_by_type()['institution'] == 0:
                    time.sleep(0.15)
                self.assertEqual(srv.counts_by_type()['institution'], 1)
            finally:
                srv.stop_auto_sync_scheduler()

            # 4. 验证通过测试平台 Web API (/api/es/config + /api/es/sync) 在线热更新目录与抓取时间
            cfg_code, cfg_res = self._web_post_json('/api/es/config', {
                'sync_dir': str(sdir),
                'sync_schedule': '06:30,18:00',
                'require_ok_file': True,
                'persist_env': False,
            })
            self.assertEqual(cfg_code, 200)
            self.assertEqual(cfg_res['sync_scheduler']['schedule_raw'], '06:30,18:00')
            self.assertTrue(cfg_res['sync_scheduler']['require_ok_file'])

            sync_code, sync_res = self._web_post_json('/api/es/sync', {'mode': 'directory'})
            self.assertEqual(sync_code, 200)
            self.assertEqual(sync_res['files_synced'], 2)


if __name__ == '__main__':
    unittest.main()
