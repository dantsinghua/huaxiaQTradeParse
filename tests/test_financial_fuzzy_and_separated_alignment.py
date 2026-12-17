"""四类金融实体结构化分词模糊匹配（多组合唯一命中、防错字反超、亚50ms远端骨架检索）与前后端分离架构对齐全链路严格测试。"""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / 'deploy' / 'intranet') not in sys.path:
    sys.path.insert(0, str(ROOT / 'deploy' / 'intranet'))

from huaxia.corpus_io import build_preset_catalog  # noqa: E402
from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402
from huaxia.msg_receiver_service import (  # noqa: E402
    MsgReceiverHTTPServer,
    SessionEngineHub,
    make_receiver_handler,
)
from huaxia.persistence import UnifiedRelationalStore  # noqa: E402
from runtime.es_search import EsCatalog  # noqa: E402
from scripts import build_pure_offline_delivery as offline_builder  # noqa: E402
from tests.test_review_batch3_es_sync_fuzzy import (  # noqa: E402
    _StrictEs717SimState,
    _start_es717_sim_server,
)


REALISTIC_ORG_TXT = '\n'.join([
    '中粮信托有限责任公司,中粮信托,ORG_ZL01',
    '华夏理财有限责任公司,华夏理财,ORG_HX01',
    '中信证券股份有限公司,中信证券,ORG_ZX01',
    '中信证券资产管理有限公司,中信证券资管,ORG_ZX02',
    '五矿国际信托有限公司,五矿信托,ORG_WK01',
    '长城财富保险资产管理股份有限公司,长城财富,ORG_CC01',
    '上海国际信托有限公司,上海信托,ORG_SH01',
    '中国农业银行股份有限公司,农业银行,ORG_NH01',
    '国家开发银行,国开行,ORG_GK01',
]) + '\n'

REALISTIC_PLAN_TXT = '\n'.join([
    '中粮信托-福临广盈1号集合资金信托计划【仅直销】,中粮信托-福临广盈1号集合资金信托计划【仅直销】,ZLVP01',
    '中粮信托-福临广盈2号集合资金信托计划【仅直销】,中粮信托-福临广盈2号集合资金信托计划【仅直销】,ZLVP02',
    '中粮信托-福临广盈3号集合资金信托计划【仅直销】,中粮信托-福临广盈3号集合资金信托计划【仅直销】,ZLVP03',
    '中粮信托-福临广盈5号集合资金信托计划【仅直销】,中粮信托-福临广盈5号集合资金信托计划【仅直销】,ZLVP05',
    '中粮信托-福临广盈6号集合资金信托计划【仅直销】,中粮信托-福临广盈6号集合资金信托计划【仅直销】,ZLVP06',
    '中粮信托-福临广盈7号集合资金信托计划【仅直销】,中粮信托-福临广盈7号集合资金信托计划【仅直销】,ZLVP0P',
    '中粮信托-福临广悦1号集合资金信托计划【仅直销】,中粮信托-福临广悦1号集合资金信托计划【仅直销】,ZLVY01',
    '中粮信托-福临广悦2号集合资金信托计划【仅直销】,中粮信托-福临广悦2号集合资金信托计划【仅直销】,ZLVY02',
    '中粮信托-智睿7号固定收益类资产管理计划【仅直销】,中粮信托-智睿7号固定收益类资产管理计划【仅直销】,ZLZR07',
    '中信证券资管贵宾丰元158号QDII集合资产管理计划【T1】,中信证券资管贵宾丰元158号QDII集合资产管理计划【T1】,900328',
    '中信证券资管贵宾丰元159号QDII集合资产管理计划【T1】,中信证券资管贵宾丰元159号QDII集合资产管理计划【T1】,900329',
    '五矿信托磐石系列-安享中嘉18号集合资金信托计划【仅直销】,五矿信托磐石系列-安享中嘉18号集合资金信托计划【仅直销】,WK0018',
    '五矿信托磐石系列-安享中嘉19号集合资金信托计划【仅直销】,五矿信托磐石系列-安享中嘉19号集合资金信托计划【仅直销】,WK0019',
    '长城财富玄武安鑫红利二号产品,长城财富玄武安鑫红利二号产品,CCCF02',
    '长城财富玄武安鑫红利三号产品,长城财富玄武安鑫红利三号产品,CCCF03',
    '上海信托华象稳健19号集合资金信托计划【次日转投】【仅直销】,上海信托华象稳健19号集合资金信托计划【次日转投】【仅直销】,SHTR19',
]) + '\n'

REALISTIC_PROD_TXT = '\n'.join([
    '华夏理财固定收益债权型封闭式理财产品658号,华夏理财固收债权封闭式658号448天,221011340530',
    '华夏理财固定收益债权型封闭式理财产品659号,华夏理财固收债权封闭式659号448天,221011340531',
    '华夏理财合盈固定收益类理财产品45号,华夏理财合盈固收封闭式45号392天(幸福金,231011340668',
    '华夏理财合盈固定收益类理财产品46号,华夏理财合盈固收封闭式46号392天(幸福金,231011340669',
    '华夏理财悦慧最短持有90天理财产品A款,华夏理财悦慧最短持有90天理财产品A款,251011340000',
    '华夏理财悦慧最短持有90天理财产品M款,华夏理财悦慧最短持有90天理财产品M款,251011340001',
    '华夏理财悦慧最短持有30天理财产品M款,华夏理财悦慧最短持有30天理财产品M款,251011340002',
]) + '\n'

REALISTIC_BOND_TXT = '\n'.join([
    '1999年度上海市城市建设债券,99上海城建债,110066,IB',
    '2000年国家开发银行(一期)金融债券,00国开01,000201,IB',
    '2000年国家开发银行(二期)金融债券,00国开02,000202,IB',
    '2000年国家开发银行(十七期)金融债券,00国开17,000217,IB',
    '2024年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通),24农行二级资本债01A(BC),232480016,IB',
    '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通),25农行二级资本债01A(BC),232580016,IB',
    '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种二)(债券通),25农行二级资本债01B(BC),232580017,IB',
    '2025年中国工商银行股份有限公司无固定期限资本债券(第一期)(债券通),25工行永续债01BC,242580011,IB',
]) + '\n'


class FinancialFuzzyAndSeparatedAlignmentTests(unittest.TestCase):
    def setUp(self) -> None:
        # 本类仍在验证旧的模糊匹配 / 管理路由业务结果：按测试方案显式声明非公开模式，不把断言改成 404。
        env_patch = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.sim = _StrictEs717SimState()
        self.es_http_srv, self.es_url = _start_es717_sim_server(self.sim)
        self.addCleanup(self.es_http_srv.server_close)
        self.addCleanup(self.es_http_srv.shutdown)

        self.sync_payload = [
            {'filename': 'hx_yingmi_org_es_sync_20261208.txt', 'content': REALISTIC_ORG_TXT},
            {'filename': 'hx_yingmi_plan_es_sync_20261208.txt', 'content': REALISTIC_PLAN_TXT},
            {'filename': 'hx_yingmi_prod_es_sync_20261208.txt', 'content': REALISTIC_PROD_TXT},
            {'filename': 'hx_yingmi_bond_es_sync_20261208.txt', 'content': REALISTIC_BOND_TXT},
        ]
        self.local_es = EsFuzzyService(es_index='hx_fin_struct')
        self.local_es.sync_files_payload(self.sync_payload)

        self.remote_es = EsFuzzyService(es_base_url=self.es_url, es_index='hx_fin_struct')
        self.remote_es.sync_files_payload(self.sync_payload)

    def test_1_cofco_fulin_guangying_7_all_combinations_unique_match_local_remote_and_separated_http(self) -> None:
        """严格复现并核验用户要求的全部中粮福临广盈7号多形态查询：在本地索引、远端ES 7.17及前后端分离 /v1/es/fuzzy-match 均唯一命中 ZLVP0P 且全长高亮。"""
        with tempfile.TemporaryDirectory(prefix='hx-sep-es-') as td:
            store = UnifiedRelationalStore.from_sqlite(Path(td) / 'sep.sqlite3')
            hub = SessionEngineHub(db_store=store, es_service=self.remote_es, start_background_workers=False)
            self.addCleanup(hub.close)
            api_srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub))
            threading.Thread(target=api_srv.serve_forever, daemon=True).start()
            self.addCleanup(api_srv.server_close)
            self.addCleanup(api_srv.shutdown)
            h, p = api_srv.server_address
            sep_api_base = f'http://{h}:{p}'
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

            catalog = EsCatalog(
                opener,
                self.es_url,
                'hx_fin_struct',
                None,
                10,
                10,
                {t: ('name', 'alias', 'code') for t in ('institution', 'bond', 'plan', 'product')},
            )

            cofco_queries = (
                '中粮信托-福临广盈7号',
                '中粮福临7号',
                '中粮广临7号',
                '中粮 福临 广盈 7号',
                '福临广盈7',
                '中粮信托 福临广盈 7',
                '福临7号',
            )
            expected_full = '中粮信托-福临广盈7号集合资金信托计划【仅直销】'

            for q in cofco_queries:
                with self.subTest(query=q):
                    self.sim.msearch_queries.clear()
                    loc_res = self.local_es.fuzzy_match({'text': q})
                    self.assertEqual(
                        loc_res['match_count'],
                        1,
                        f'Local index expected unique match for {q!r}, got {loc_res["matches"]}',
                    )
                    m_loc = loc_res['matches'][0]
                    self.assertEqual(m_loc['entity_type'], 'plan')
                    self.assertEqual(m_loc['code'], 'ZLVP0P')
                    self.assertEqual(m_loc['full_name'], expected_full)
                    self.assertEqual((m_loc['start'], m_loc['end']), (0, len(q)))
                    self.assertEqual(m_loc['text'], q)

                    # 验证前后端分离纯后端 /v1/entities/fuzzy-match 跨域调用（远端 ES 7.17 驱动）
                    req = urllib.request.Request(
                        sep_api_base + '/v1/entities/fuzzy-match',
                        data=json.dumps({'text': q, 'size': 10}, ensure_ascii=False).encode('utf-8'),
                        headers={
                            'Content-Type': 'application/json; charset=utf-8',
                            'Origin': 'http://127.0.0.1:8080',
                        },
                        method='POST',
                    )
                    with opener.open(req, timeout=10) as resp:
                        self.assertEqual(resp.status, 200)
                        self.assertEqual(resp.headers.get('Access-Control-Allow-Origin'), 'http://127.0.0.1:8080')
                        rem_res = json.loads(resp.read().decode('utf-8'))

                    self.assertEqual(rem_res['driver'], 'es-http')
                    self.assertEqual(
                        rem_res['match_count'],
                        1,
                        f'Remote ES expected unique match for {q!r}, got {rem_res["matches"]}',
                    )
                    m_rem = rem_res['matches'][0]
                    self.assertEqual(m_rem['entity_type'], 'plan')
                    self.assertEqual(m_rem['code'], 'ZLVP0P')
                    self.assertEqual(m_rem['full_name'], expected_full)
                    self.assertEqual((m_rem['start'], m_rem['end']), (0, len(q)))
                    self.assertAlmostEqual(m_rem['score'], m_loc['score'], places=5)

                    # 对具有“中粮”前缀的编号资管计划查询，验证 Pass 1 前缀锚定 _msearch 即直接命中（裁剪后不再发送 bond 全扫，且绝无前导 * 慢查询）
                    if q.startswith('中粮'):
                        if ' ' not in q:
                            self.assertGreaterEqual(len(self.sim.msearch_queries), 2, f'Expected pruned Pass 1 _msearch for {q!r}')
                            self.assertLessEqual(len(self.sim.msearch_queries), 4, f'Expected single Pass 1 _msearch for {q!r}')
                        else:
                            self.assertLessEqual(len(self.sim.msearch_queries), 40, f'Expected single Pass 1 batch for {q!r}')
                        for qb in self.sim.msearch_queries:
                            for sh in qb['query']['bool']['should']:
                                if 'wildcard' in sh:
                                    fld, wspec = next(iter(sh['wildcard'].items()))
                                    if fld.startswith(('name', 'short_name', 'aliases')):
                                        self.assertFalse(
                                            wspec['value'].startswith('*'),
                                            f'Pass 1 name wildcard must be prefix-anchored: {wspec}',
                                        )

                    # 同步验证 deploy/intranet/runtime/es_search.py (EsCatalog) 同样唯一命中 ZLVP0P
                    cat_res = catalog.match({'text': q})
                    self.assertEqual(len(cat_res['matches']), 1, f'EsCatalog expected unique match for {q!r}, got {cat_res["matches"]}')
                    self.assertEqual(cat_res['matches'][0]['code'], 'ZLVP0P')
                    self.assertEqual((cat_res['matches'][0]['start'], cat_res['matches'][0]['end']), (0, len(q)))

    def test_2_four_financial_categories_structural_combinations_and_mixed_chat(self) -> None:
        """覆盖资管计划（【T1】/系列/中文三号）、理财产品（号+封闭天数+未闭合营销括号+期限M款）、债券（年份+期次+品种）与多实体混合语句。"""
        cases = (
            # (query_text, expected_type, expected_code)
            ('中信贵宾丰元158号', 'plan', '900328'),
            ('中信 贵宾 丰元 158', 'plan', '900328'),
            ('贵宾丰元158', 'plan', '900328'),
            ('五矿安享中嘉19号', 'plan', 'WK0019'),
            ('五矿 安享 中嘉 19', 'plan', 'WK0019'),
            ('安享中嘉19', 'plan', 'WK0019'),
            ('长城玄武红利3号', 'plan', 'CCCF03'),
            ('长城 财富 玄武 三号', 'plan', 'CCCF03'),
            ('玄武安鑫红利3', 'plan', 'CCCF03'),
            ('上海信托华象稳健19', 'plan', 'SHTR19'),
            ('华夏理财固收封闭658号', 'product', '221011340530'),
            ('华夏 固收 658', 'product', '221011340530'),
            ('固收债权封闭式658', 'product', '221011340530'),
            ('华夏理财合盈46号', 'product', '231011340669'),
            ('华夏合盈46号', 'product', '231011340669'),
            ('华夏 合盈 46', 'product', '231011340669'),
            ('合盈46', 'product', '231011340669'),
            ('华夏悦慧90天M款', 'product', '251011340001'),
            ('华夏 悦慧 90天 M', 'product', '251011340001'),
            ('2000国开一期', 'bond', '000201.IB'),
            ('2000 国开 1期', 'bond', '000201.IB'),
            ('25农行二级01A', 'bond', '232580016.IB'),
            ('25 农行 二级 01A', 'bond', '232580016.IB'),
            ('2025农行二级资本债第一期品种一', 'bond', '232580016.IB'),
        )

        for q, exp_type, exp_code in cases:
            for label, srv in (('local', self.local_es), ('remote', self.remote_es)):
                with self.subTest(driver=label, query=q):
                    res = srv.fuzzy_match({'text': q})
                    self.assertEqual(
                        res['match_count'],
                        1,
                        f'[{label}] {q!r} expected unique {exp_code}, got {res["matches"]}',
                    )
                    m = res['matches'][0]
                    self.assertEqual(m['entity_type'], exp_type)
                    self.assertEqual(m['code'], exp_code)
                    self.assertEqual((m['start'], m['end']), (0, len(q)))

        # 多实体人工空格分词 + 交易金额/期限/利率混合语句：精准识别 3 个实体，绝不误把 7D / 5000万 / 1.55% 切入实体
        chat = '中粮 福临 广盈 7号 借7D 5000万 1.55% 发 华夏 合盈 46号 押 25农行二级01A'
        for label, srv in (('local', self.local_es), ('remote', self.remote_es)):
            res_chat = srv.fuzzy_match({'text': chat})
            got_codes = [m['code'] for m in res_chat['matches']]
            self.assertEqual(got_codes, ['ZLVP0P', '231011340669', '232580016.IB'], f'[{label}] got {res_chat["matches"]}')

    def test_3_low_memory_streaming_sync_http_opener_and_daily_force_resync(self) -> None:
        """验证超大文件流式分块同步（跨 UTF-8 多字节边界切块、零全量内存驻留、快照计数与抽样恢复）、HTTP/HTTPS Opener 隔离及每日定点强制全量同步。"""
        stream_sim = _StrictEs717SimState()
        stream_http, stream_url = _start_es717_sim_server(stream_sim)
        self.addCleanup(stream_http.server_close)
        self.addCleanup(stream_http.shutdown)

        with tempfile.TemporaryDirectory(prefix='hx-stream-sync-') as td:
            tpath = Path(td)
            sdir = tpath / 'sync_data'
            sdir.mkdir()
            snap_file = tpath / 'es_meta_snap.json'

            (sdir / 'hx_yingmi_org_es_sync_20261209.txt').write_text('机构全称,机构简称,机构代码\n' + REALISTIC_ORG_TXT, encoding='utf-8')
            (sdir / 'hx_yingmi_plan_es_sync_20261209.txt').write_text(REALISTIC_PLAN_TXT, encoding='utf-8')
            (sdir / 'hx_yingmi_prod_es_sync_20261209.txt').write_text(REALISTIC_PROD_TXT, encoding='utf-8')
            (sdir / 'hx_yingmi_bond_es_sync_20261209.txt').write_text(REALISTIC_BOND_TXT, encoding='utf-8')
            for p in list(sdir.glob('*.txt')):
                p.with_suffix('.ok').write_text('', encoding='utf-8')

            srv = EsFuzzyService(
                es_base_url=stream_url,
                es_index='hx_stream_idx',
                storage_path=snap_file,
                require_ok_file=True,
            )

            # 1) 验证 http:// 地址绝不触发 ssl.create_default_context（杜绝离线精简环境无系统 CA 证书报错），切换到 https:// 时正常初始化 SSL
            with patch('huaxia.es_sync_fuzzy.ssl.create_default_context', side_effect=AssertionError('http:// must not init SSL CA context')):
                srv._local_tls = threading.local()
                _ = srv._opener()
            srv.update_config(es_base_url='https://127.0.0.1:9200')
            with patch('huaxia.es_sync_fuzzy.ssl.create_default_context', wraps=__import__('ssl').create_default_context) as mock_ssl:
                _ = srv._opener()
                self.assertEqual(mock_ssl.call_count, 1)
            srv.update_config(es_base_url=stream_url)

            # 2) 强制以 256 字节微小流式分块同步（跨多字节汉字切块），验证零本地 _docs 内存占用且远端 ES / 快照计数完整
            res = srv.sync_from_directory(sdir, push_remote=True, require_ok_file=True, stream_chunk_bytes=256)
            self.assertTrue(res['ok'])
            self.assertEqual(res['remote_es']['mode'], 'es_http_stream_bulk')
            expected_counts = {'institution': 9, 'plan': 16, 'product': 7, 'bond': 8}
            self.assertEqual(res['counts_by_type'], expected_counts)
            self.assertEqual(sum(len(v) for v in srv._docs.values()), 0, 'Streaming mode must not hold full _docs in RAM')

            snap = srv.status_snapshot(preview_per_type=3)
            self.assertEqual(snap['counts_by_type'], expected_counts)
            self.assertEqual(snap['total_documents'], sum(expected_counts.values()))
            self.assertEqual(len(snap['previews']['plan']), 3)

            # 重启新实例从轻量快照恢复，计数与预览保持完整，且远端检索精准命中
            srv_reloaded = EsFuzzyService(es_base_url=stream_url, es_index='hx_stream_idx', storage_path=snap_file)
            self.assertEqual(srv_reloaded.counts_by_type(), expected_counts)
            fz = srv_reloaded.fuzzy_match({'text': '中粮广临7号'})
            self.assertEqual(fz['match_count'], 1)
            self.assertEqual(fz['matches'][0]['code'], 'ZLVP0P')

            # 3) 验证每日定点槽位即使指纹未变化也强制执行全量同步 (force=True)
            from datetime import datetime

            srv.update_config(sync_dir=sdir, sync_schedule='06:30', require_ok_file=True)
            bulk_before = stream_sim.bulk_call_count
            triggered = srv._poll_daily_schedule_once(datetime(2026, 12, 10, 6, 31, 0))
            self.assertTrue(triggered)
            self.assertGreater(stream_sim.bulk_call_count, bulk_before)

    def test_4_separated_frontend_vdi_smooth_css_no_alert_preset_override_and_offline_packaging(self) -> None:
        """核验前后端分离静态前端 VDI 去模糊动画、并发检索防连环弹窗、PRESET_FILE 热覆盖，以及离线打包脚本完整收录分离前端与自定义日志目录。"""
        aurora_css = (ROOT / 'frontend/css/aurora.css').read_text(encoding='utf-8')
        app_js = (ROOT / 'frontend/js/app.js').read_text(encoding='utf-8')
        tester_html = (ROOT / 'huaxia/tester_ui.html').read_text(encoding='utf-8')

        for name, css_txt in (('frontend/css/aurora.css', aurora_css), ('huaxia/tester_ui.html', tester_html)):
            self.assertNotIn('backdrop-filter', css_txt, name)
            self.assertNotIn('filter: blur(', css_txt, name)
            self.assertNotIn('infinite', css_txt, name)
            self.assertIn('rgba(15, 23, 42, 0.92)', css_txt, name)
            self.assertIn('flex-wrap: wrap;', css_txt, name)

        for name, js_txt in (('frontend/js/app.js', app_js), ('huaxia/tester_ui.html', tester_html)):
            self.assertIn('if (btn && btn.disabled) return;', js_txt, name)
            self.assertNotIn("alert('模糊匹配", js_txt, name)

        # 验证 PRESET_FILE 环境变量可热替换 /v1/presets 示例目录
        with tempfile.TemporaryDirectory(prefix='hx-preset-') as td:
            custom_json = Path(td) / 'custom_presets.json'
            custom_data = [
                {
                    'preset_id': 'custom_spot_1',
                    'domain': 'spot_bond',
                    'label': '自定义机房现券案例',
                    'description': '自定义测试',
                    'our_party': '华夏交易台',
                    'counterparty': '对手台',
                    'messages': [{'role': '我方', 'our_party': '华夏交易台', 'counterparty': '对手台', 'session_id': '华夏交易台-对手台', 'raw_text': '242580011.IB bid 2.25 2000万'}],
                }
            ]
            custom_json.write_text(json.dumps(custom_data, ensure_ascii=False), encoding='utf-8')
            with patch.dict(os.environ, {'PRESET_FILE': str(custom_json)}, clear=False):
                loaded_cat = build_preset_catalog()
            self.assertEqual(len(loaded_cat), 1)
            self.assertEqual(loaded_cat[0]['preset_id'], 'custom_spot_1')

        # 验证离线打包脚本：01 纯后端零前端泄漏 + MSG_RECEIVER_LOG_DIR 生效；02 收录 separated frontend/ + nginx 配置 + 静态启动器且通过零外链/全ASCII审计
        with tempfile.TemporaryDirectory(prefix='hx-sep-pack-') as td:
            bundle_root = Path(td) / 'bundle'
            fake_py = Path(td) / 'fake_py'
            (fake_py / 'bin').mkdir(parents=True)
            (fake_py / 'lib').mkdir(parents=True)
            (fake_py / 'bin' / 'python3.12').symlink_to(Path(sys.executable))

            m1 = offline_builder.build_module_01_backend(bundle_root, fake_py)
            m2 = offline_builder.build_module_02_tester_web(bundle_root, fake_py)
            checked = offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle_root)
            self.assertGreater(checked, 40)

            self.assertFalse((m1['dir'] / 'frontend').exists())
            self.assertIn('MSG_RECEIVER_LOG_DIR', (m1['dir'] / 'service-ctl.sh').read_text(encoding='utf-8'))

            self.assertTrue((m2['dir'] / 'frontend/index.html').is_file())
            self.assertTrue((m2['dir'] / 'frontend/js/app.js').is_file())
            self.assertTrue((m2['dir'] / 'frontend/css/aurora.css').is_file())
            self.assertTrue((m2['dir'] / 'deploy/nginx/huaxia-separated.conf').is_file())
            self.assertTrue((m2['dir'] / 'serve-frontend-static.sh').is_file())
            self.assertIn('MSG_TESTER_LOG_DIR', (m2['dir'] / 'service-ctl.sh').read_text(encoding='utf-8'))

            # 验证自定义 MSG_RECEIVER_LOG_DIR / MSG_RECEIVER_RUN_DIR 挂载到独立外部大容量目录（如 /data）可执行 check-config
            ext_data = Path(td) / 'data_disk'
            env_sub = {
                **os.environ,
                'MSG_RECEIVER_LOG_DIR': str(ext_data / 'logs'),
                'MSG_RECEIVER_RUN_DIR': str(ext_data / 'run'),
            }
            chk_proc = subprocess.run(
                [str(m1['dir'] / 'service-ctl.sh'), 'check-config'],
                cwd=str(m1['dir']),
                env=env_sub,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(chk_proc.returncode, 0, chk_proc.stderr)
            self.assertTrue((ext_data / 'logs').is_dir())
            self.assertTrue((ext_data / 'run').is_dir())


USER_COFCO_QUERIES = (
    '中粮信托-福临广盈７号',
    '中粮福临7号',
    '中粮广临7号',
    '中粮 福临 广盈７号',
    '福临广盈-７',
)

SPARSE_GUANGYING7_NAME = '中粮信托-福临广盈7号集合资金信托计划【仅直销】'
SPARSE_GUANGYING7_CODE = 'ZLVP0P'


def _sync_payload(org: str, plan: str, prod: str, bond: str) -> list[dict]:
    return [
        {'filename': 'hx_yingmi_org_es_sync_20261208.txt', 'content': org},
        {'filename': 'hx_yingmi_plan_es_sync_20261208.txt', 'content': plan},
        {'filename': 'hx_yingmi_prod_es_sync_20261208.txt', 'content': prod},
        {'filename': 'hx_yingmi_bond_es_sync_20261208.txt', 'content': bond},
    ]


def _local_service(payload: list[dict]) -> EsFuzzyService:
    """只建本地倒排，不配置 es_base_url，因此不会访问任何 Elasticsearch。"""
    service = EsFuzzyService(es_index='hx_fin_rich_local')
    service.sync_files_payload(payload, push_remote=False)
    return service


def _dense_plan_txt() -> str:
    rows = []
    for number in range(1, 8):
        for brand, prefix in (('福临广盈', 'ZLGY'), ('福临广悦', 'ZLGC')):
            full = f'中粮信托-{brand}{number}号集合资金信托计划【仅直销】'
            rows.append(f'{full},{full},{prefix}{number:02d}')
    rows.append('中粮信托-智睿7号固定收益类资产管理计划【仅直销】,中粮信托-智睿7号固定收益类资产管理计划【仅直销】,ZLZR07')
    for number in (45, 46, 47):
        full = f'华夏理财-合盈增强{number}号集合资产管理计划'
        rows.append(f'{full},华夏合盈增强{number}号,HXHY{number}')
    return '\n'.join(rows) + '\n'


def _hit_digest(result: dict) -> str:
    parts = []
    for match in result['matches']:
        parts.append(
            f"{match['entity_type']}:{match['code']}:score={match['score']:.4f}:"
            f"{match['start']}-{match['end']}:{match['text']!r}:{match['full_name']}"
        )
    body = ' | '.join(parts) if parts else '(无命中)'
    return f"n={result['match_count']} elapsed_ms={result['elapsed_ms']} spans={result['candidate_span_count']} {body}"


class FinancialFuzzyRichLocalCorpusTests(unittest.TestCase):
    """更密主数据上的本地引擎审查用例。断言写的是需求，不是当前实现；未满足的需求会以失败原文留下来。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.sparse = _local_service(_sync_payload(
            REALISTIC_ORG_TXT, REALISTIC_PLAN_TXT, REALISTIC_PROD_TXT, REALISTIC_BOND_TXT,
        ))
        cls.dense = _local_service(_sync_payload(
            REALISTIC_ORG_TXT, _dense_plan_txt(), REALISTIC_PROD_TXT, REALISTIC_BOND_TXT,
        ))

    def _unique(self, service: EsFuzzyService, query: str, entity_type: str, code: str, full_name: str) -> dict:
        result = service.fuzzy_match({'text': query})
        detail = _hit_digest(result)
        self.assertEqual(result['driver'], 'es-local-index', detail)
        self.assertEqual(result['match_count'], 1, detail)
        match = result['matches'][0]
        self.assertEqual(match['entity_type'], entity_type, detail)
        self.assertEqual(match['code'], code, detail)
        self.assertEqual(match['full_name'], full_name, detail)
        self.assertEqual(match['text'], query, detail)
        self.assertEqual((match['start'], match['end']), (0, len(query)), detail)
        return result

    def _ambiguous_siblings(self, service: EsFuzzyService, query: str, codes: set[str]) -> dict:
        """查询里没有任何能区分这几个同号近邻品牌的字时，正确行为是：全部且只有这几个品牌、整段命中、同分
        （谁也不排在谁前面的依据），槽位解析 lookup_best_entity 不得静默挑一个，必须标 ambiguous 并列出全部候选。"""
        result = service.fuzzy_match({'text': query})
        detail = _hit_digest(result)
        self.assertEqual(result['driver'], 'es-local-index', detail)
        self.assertEqual({m['code'] for m in result['matches']}, codes, detail)
        self.assertEqual(result['match_count'], len(codes), detail)
        for match in result['matches']:
            self.assertEqual(match['text'], query, detail)
            self.assertEqual((match['start'], match['end']), (0, len(query)), detail)
        self.assertEqual(len({m['score'] for m in result['matches']}), 1, detail)
        best = service.lookup_best_entity(query)
        self.assertIsNotNone(best, detail)
        self.assertEqual(best['match_status'], 'ambiguous', best)
        self.assertTrue(best['review_required'], best)
        self.assertEqual({c['code'] for c in best['ambiguous_candidates']}, codes, best)
        return result

    def test_user_examples_unique_on_sparse_catalog(self) -> None:
        """现有样例库没有福临广悦7号。五条用户原文（含全角７、空格、连字符）应唯一命中广盈7号。"""
        for query in USER_COFCO_QUERIES:
            with self.subTest(query=query):
                result = self._unique(
                    self.sparse, query, 'plan', SPARSE_GUANGYING7_CODE, SPARSE_GUANGYING7_NAME,
                )
                self.assertLess(result['elapsed_ms'], 500.0, _hit_digest(result))

    def test_user_examples_stay_unique_when_sibling_brand_has_same_serial(self) -> None:
        """广盈/广悦各有 1–7 号，另有智睿7号。带「盈」的全角编号、空格、连字符写法必须唯一命中广盈7号，不能把广悦并列或排到前面。

        「中粮福临7号」「中粮广临7号」丢掉的恰好是区分盈/悦的那个字：两只 7 号的名称在「中粮」「福临」「广」「7号」
        上完全对称，任何打分都无法从查询本身得出「是盈不是悦」，唯一命中广盈在原理上不可满足（只能靠偶然的
        entity_id 序）。这两条改为原则性要求：两只都返回、同分、谁也不压过谁，且槽位解析必须标 ambiguous，
        不得像审查报告里那样静默选出 ZLGC07。
        """
        expected = '中粮信托-福临广盈7号集合资金信托计划【仅直销】'
        indistinguishable = {'中粮福临7号', '中粮广临7号'}
        for query in USER_COFCO_QUERIES:
            with self.subTest(query=query):
                if query in indistinguishable:
                    self._ambiguous_siblings(self.dense, query, {'ZLGY07', 'ZLGC07'})
                else:
                    self._unique(self.dense, query, 'plan', 'ZLGY07', expected)

    def test_brand_omission_typo_and_partial_forms_against_siblings(self) -> None:
        expected = '中粮信托-福临广盈7号集合资金信托计划【仅直销】'
        unique_cases = (
            ('中粮广盈7号', 'plan', 'ZLGY07', expected),
            ('福临广盈7号', 'plan', 'ZLGY07', expected),
            ('福临广盈7', 'plan', 'ZLGY07', expected),
            ('中粮福临广盈1号', 'plan', 'ZLGY01', '中粮信托-福临广盈1号集合资金信托计划【仅直销】'),
            ('中粮-福临-广盈-7', 'plan', 'ZLGY07', expected),
            ('华夏合盈增强46号', 'plan', 'HXHY46', '华夏理财-合盈增强46号集合资产管理计划'),
            ('华夏合盈46号', 'product', '231011340669', '华夏理财合盈固定收益类理财产品46号'),
        )
        for query, entity_type, code, full_name in unique_cases:
            with self.subTest(query=query):
                self._unique(self.dense, query, entity_type, code, full_name)

        # 「中粮福云7号」缺「临广」且把品牌字写成了库里不存在的「云」。「云」既不是「盈」也不是「悦」的字形部件，
        # 读音 yun 反而更接近 yue；密库里广盈7号与广悦7号对它完全对称，原断言“唯一命中 ZLGY07”在原理上不可满足。
        # 改为：密库两只都召回且标 ambiguous；「找得到广盈7号」这一条需求移到可判定的稀疏库（无广悦7号）上唯一断言。
        with self.subTest(query='中粮福云7号', catalog='dense'):
            self._ambiguous_siblings(self.dense, '中粮福云7号', {'ZLGY07', 'ZLGC07'})
        with self.subTest(query='中粮福云7号', catalog='sparse'):
            self._unique(self.sparse, '中粮福云7号', 'plan', SPARSE_GUANGYING7_CODE, SPARSE_GUANGYING7_NAME)

        with self.subTest(query='中粮7号'):
            result = self.dense.fuzzy_match({'text': '中粮7号'})
            self.assertGreater(result['match_count'], 1, _hit_digest(result))
            codes = {match['code'] for match in result['matches']}
            self.assertIn('ZLGY07', codes, _hit_digest(result))
            self.assertIn('ZLGC07', codes, _hit_digest(result))
            self.assertIn('ZLZR07', codes, _hit_digest(result))

        with self.subTest(query='中粮信托7号'):
            result = self.dense.fuzzy_match({'text': '中粮信托7号'})
            self.assertGreater(result['match_count'], 1, _hit_digest(result))

        with self.subTest(query='广临7号'):
            # 同上：「广」「临」「7号」在广盈7号与广悦7号中完全对称，唯一命中 ZLGY07 在原理上不可满足；
            # 原则性要求是两只同分并列、不得把广悦排到广盈前面当作结论，槽位解析标 ambiguous。
            self._ambiguous_siblings(self.dense, '广临7号', {'ZLGY07', 'ZLGC07'})

    def test_similar_brand_typo_must_not_resolve_to_the_other_brand(self) -> None:
        """稀疏库里没有广悦7号。查询本身带「悦」时，不得唯一落到广盈7号。"""
        for query in ('福临广悦7号', '中粮福临广悦7号', '中粮 福临 广悦 7号'):
            with self.subTest(query=query):
                result = self.sparse.fuzzy_match({'text': query})
                detail = _hit_digest(result)
                gy = [match for match in result['matches'] if match['code'] == SPARSE_GUANGYING7_CODE]
                self.assertEqual(gy, [], detail)
                best = self.sparse.lookup_best_entity(query)
                self.assertTrue(best is None or best['code'] != SPARSE_GUANGYING7_CODE, best)

    def test_absent_serial_must_not_hit_neighbor_or_sliced_institution(self) -> None:
        for query in ('中粮福临广盈4号', '中粮福临广盈8号', '中粮广临8号', '00国开03', '25农行二级03A'):
            with self.subTest(query=query):
                result = self.sparse.fuzzy_match({'text': query})
                self.assertEqual(result['match_count'], 0, _hit_digest(result))
                self.assertIsNone(self.sparse.lookup_best_entity(query))

    def test_bond_code_short_name_year_and_variety(self) -> None:
        cases = (
            ('25农行二级01A', '232580016.IB', '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通)'),
            ('25 农行 二级 01A', '232580016.IB', '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通)'),
            ('24农行二级01A', '232480016.IB', '2024年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通)'),
            ('25农行二级01B', '232580017.IB', '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种二)(债券通)'),
            ('99上海城建', '110066.IB', '1999年度上海市城市建设债券'),
            ('99上海城建债', '110066.IB', '1999年度上海市城市建设债券'),
            ('00国开01', '000201.IB', '2000年国家开发银行(一期)金融债券'),
            ('232580016.IB', '232580016.IB', '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通)'),
            ('232580016', '232580016.IB', '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通)'),
            ('110066', '110066.IB', '1999年度上海市城市建设债券'),
        )
        for query, code, full_name in cases:
            with self.subTest(query=query):
                self._unique(self.sparse, query, 'bond', code, full_name)

        with self.subTest(query='25农行二级01'):
            result = self.sparse.fuzzy_match({'text': '25农行二级01'})
            codes = [match['code'] for match in result['matches']]
            self.assertEqual(codes, ['232580016.IB', '232580017.IB'], _hit_digest(result))

        with self.subTest(query='农行二级01A'):
            result = self.sparse.fuzzy_match({'text': '农行二级01A'})
            codes = {match['code'] for match in result['matches']}
            self.assertEqual(codes, {'232480016.IB', '232580016.IB'}, _hit_digest(result))

        with self.subTest(query='232580016.SH'):
            result = self.sparse.fuzzy_match({'text': '232580016.SH'})
            self.assertEqual(result['match_count'], 0, _hit_digest(result))

        with self.subTest(query='25农行二级资本债'):
            result = self.sparse.fuzzy_match({'text': '25农行二级资本债'})
            codes = {match['code'] for match in result['matches']}
            self.assertEqual(codes, {'232580016.IB', '232580017.IB'}, _hit_digest(result))

    def test_products_plans_institutions_and_cross_type(self) -> None:
        product_cases = (
            ('华夏理财合盈46号', '231011340669', '华夏理财合盈固定收益类理财产品46号'),
            ('华夏合盈45号', '231011340668', '华夏理财合盈固定收益类理财产品45号'),
            ('华夏理财固收封闭658号', '221011340530', '华夏理财固定收益债权型封闭式理财产品658号'),
            ('华夏 固收 658', '221011340530', '华夏理财固定收益债权型封闭式理财产品658号'),
            ('华夏悦慧90天M款', '251011340001', '华夏理财悦慧最短持有90天理财产品M款'),
        )
        for query, code, full_name in product_cases:
            with self.subTest(catalog='sparse', query=query):
                self._unique(self.sparse, query, 'product', code, full_name)

        with self.subTest(query='华夏合赢46号'):
            self._unique(
                self.sparse,
                '华夏合赢46号',
                'product',
                '231011340669',
                '华夏理财合盈固定收益类理财产品46号',
            )

        with self.subTest(query='华夏 合盈 46'):
            result = self.dense.fuzzy_match({'text': '华夏 合盈 46'})
            detail = _hit_digest(result)
            self.assertEqual(result['match_count'], 1, detail)
            self.assertEqual(result['matches'][0]['entity_type'], 'product', detail)
            self.assertEqual(result['matches'][0]['code'], '231011340669', detail)

        institution_cases = (
            ('中粮信托有限责任公司', 'ORG_ZL01', '中粮信托有限责任公司'),
            ('中粮信托', 'ORG_ZL01', '中粮信托有限责任公司'),
            ('中粮 信托', 'ORG_ZL01', '中粮信托有限责任公司'),
            ('华夏理财有限责任公司', 'ORG_HX01', '华夏理财有限责任公司'),
            ('农业银行', 'ORG_NH01', '中国农业银行股份有限公司'),
            ('国开行', 'ORG_GK01', '国家开发银行'),
        )
        for query, code, full_name in institution_cases:
            with self.subTest(query=query):
                self._unique(self.sparse, query, 'institution', code, full_name)

    def test_negatives_money_rate_tenor_and_single_character(self) -> None:
        for query in ('中', '号', '中号', '7号', '5000万', '1.55%', '7D', '借7D 5000万', '   '):
            with self.subTest(query=query):
                if not query.strip():
                    with self.assertRaises(ValueError):
                        self.sparse.fuzzy_match({'text': query})
                    continue
                result = self.sparse.fuzzy_match({'text': query})
                self.assertEqual(result['match_count'], 0, _hit_digest(result))

        with self.subTest(query=''):
            with self.assertRaises(ValueError):
                self.sparse.fuzzy_match({'text': ''})

    def test_mixed_sentence_keeps_entities_and_drops_trade_terms(self) -> None:
        chat = '中粮 福临 广盈７号 借7D 5000万 1.55% 发 华夏 合盈 46号 押 25农行二级01A'
        for label, service, plan_code in (
            ('sparse', self.sparse, SPARSE_GUANGYING7_CODE),
            ('dense', self.dense, 'ZLGY07'),
        ):
            with self.subTest(catalog=label):
                result = service.fuzzy_match({'text': chat})
                detail = _hit_digest(result)
                texts = [match['text'] for match in result['matches']]
                for banned in ('7D', '借7D', '5000万', '1.55%', '万', '发', '押'):
                    self.assertNotIn(banned, texts, detail)
                codes = [match['code'] for match in result['matches']]
                self.assertIn(plan_code, codes, detail)
                self.assertIn('231011340669', codes, detail)
                self.assertIn('232580016.IB', codes, detail)
                self.assertEqual(codes.count(plan_code), 1, detail)
                self.assertEqual(codes.count('231011340669'), 1, detail)
                self.assertNotIn('HXHY46', codes, detail)

        chat2 = '看一下中粮福临7号和福临广悦2号以及25工行永续债01'
        with self.subTest(query=chat2):
            result = self.sparse.fuzzy_match({'text': chat2})
            detail = _hit_digest(result)
            by_text: dict[str, list[str]] = {}
            for match in result['matches']:
                by_text.setdefault(match['text'], []).append(match['code'])
            self.assertEqual(by_text.get('中粮福临7号'), [SPARSE_GUANGYING7_CODE], detail)
            self.assertEqual(by_text.get('福临广悦2号'), ['ZLVY02'], detail)
            self.assertEqual(by_text.get('25工行永续债01'), ['242580011.IB'], detail)

    def test_inverted_index_cutoff_still_recalls_user_example(self) -> None:
        """计划文档超过 300 条后本地检索改走 bigram 倒排而不是全表扫描，用户错序查询仍要命中广盈7号。"""
        filler = [
            f'压测资管计划样本{index}号集合资产管理计划,压测样本{index}号,FILL{index:04d}'
            for index in range(320)
        ]
        plan_txt = REALISTIC_PLAN_TXT.strip() + '\n' + '\n'.join(filler) + '\n'
        service = _local_service(_sync_payload(
            REALISTIC_ORG_TXT, plan_txt, REALISTIC_PROD_TXT, REALISTIC_BOND_TXT,
        ))
        self.assertGreater(service.counts_by_type()['plan'], 300)
        for query in USER_COFCO_QUERIES:
            with self.subTest(query=query):
                result = self._unique(
                    service, query, 'plan', SPARSE_GUANGYING7_CODE, SPARSE_GUANGYING7_NAME,
                )
                self.assertLess(result['elapsed_ms'], 500.0, _hit_digest(result))

    def test_concurrent_local_reads_do_not_diverge(self) -> None:
        errors: list[BaseException] = []
        seen: list[tuple[str, int, str | None]] = []
        lock = threading.Lock()

        def worker() -> None:
            try:
                local = []
                for _ in range(8):
                    for query in USER_COFCO_QUERIES:
                        result = self.sparse.fuzzy_match({'text': query})
                        code = result['matches'][0]['code'] if result['matches'] else None
                        local.append((query, result['match_count'], code))
                with lock:
                    seen.extend(local)
            except BaseException as exc:  # noqa: BLE001 - 并发读必须把异常带回主线程
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertEqual(errors, [])
        self.assertTrue(all(thread.is_alive() is False for thread in threads))
        grouped: dict[str, set[tuple[int, str | None]]] = {}
        for query, count, code in seen:
            grouped.setdefault(query, set()).add((count, code))
        for query, outcomes in grouped.items():
            self.assertEqual(outcomes, {(1, SPARSE_GUANGYING7_CODE)}, query)


if __name__ == '__main__':
    unittest.main()
