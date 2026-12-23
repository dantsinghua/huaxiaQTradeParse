"""ES 模糊匹配专项测试：内置机构简称固化映射（仅限 institution）+ 通用字数差排序算法（全 entity_type 通用）。

同时覆盖本地内存索引（<=300 全扫与 >300 倒排）、远端 Elasticsearch 7.17 模拟器与内网 `runtime.es_search.EsCatalog` 三端一致性。
"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
INTRANET_DIR = ROOT / 'deploy' / 'intranet'
if str(INTRANET_DIR) not in sys.path:
    sys.path.insert(0, str(INTRANET_DIR))

from huaxia import es_sync_fuzzy as fz  # noqa: E402
from huaxia.es_sync_fuzzy import (  # noqa: E402
    BUILTIN_INSTITUTION_ABBR_TO_FULL_NAME,
    EsFuzzyService,
    expand_institution_query_text,
)
from runtime.es_search import EsCatalog  # noqa: E402
from tests.test_review_batch3_es_sync_fuzzy import (  # noqa: E402
    _StrictEs717SimState,
    _start_es717_sim_server,
)


ORG_MASTER_TXT = '\n'.join([
    '中国工商银行股份有限公司,工商银行,ORG_ICBC_HQ',
    '中国工商银行股份有限公司南京分行,中国工商银行股份有限公司南京分行,ORG_ICBC_NJ',
    '中国工商银行股份有限公司南京分行建邺支行,中国工商银行股份有限公司南京分行建邺支行,ORG_ICBC_NJ_JY',
    '中国工商银行股份有限公司北京分行,中国工商银行股份有限公司北京分行,ORG_ICBC_BJ',
    '工银理财有限责任公司,工银理财,ORG_ICBC_WM',
    '工银瑞信基金管理有限公司,工银瑞信基金,ORG_ICBC_CS',
    '中国农业银行股份有限公司,农业银行,ORG_ABC_HQ',
    '中国农业银行股份有限公司上海分行,中国农业银行股份有限公司上海分行,ORG_ABC_SH',
    '中国农业银行股份有限公司上海分行浦东支行,中国农业银行股份有限公司上海分行浦东支行,ORG_ABC_SH_PD',
    '农银理财有限责任公司,农银理财,ORG_ABC_WM',
    '农银汇理基金管理有限公司,农银汇理基金,ORG_ABC_CA',
    '中国农业发展银行,农发行,ORG_ADBC_HQ',
    '中国农业发展银行江苏省分行,中国农业发展银行江苏省分行,ORG_ADBC_JS',
    '交通银行股份有限公司,交通银行,ORG_BOCOM_HQ',
    '交通银行股份有限公司南京分行,交通银行股份有限公司南京分行,ORG_BOCOM_NJ',
    '交银理财有限责任公司,交银理财,ORG_BOCOM_WM',
    '交银施罗德基金管理有限公司,交银施罗德基金,ORG_BOCOM_SCH',
    '国家开发银行,国开行,ORG_CDB_HQ',
    '国家开发银行江苏省分行,国家开发银行江苏省分行,ORG_CDB_JS',
    '国开证券股份有限公司,国开证券,ORG_GKZQ',
    '中国银行股份有限公司,中国银行,ORG_BOC_HQ',
    '中国建设银行股份有限公司,建设银行,ORG_CCB_HQ',
    '招商银行股份有限公司,招商银行,ORG_CMB_HQ',
    '招银理财有限责任公司,招银理财,ORG_CMB_WM',
    '上海浦东发展银行股份有限公司,浦发银行,ORG_SPDB_HQ',
    '江苏苏州农村商业银行股份有限公司,苏农银行,ORG_SUNONG',
    '汉中银行股份有限公司,汉中银行,ORG_HANZHONG',
    '福建投资开发集团有限责任公司,福建投资,ORG_FJINV',
]) + '\n'

BOND_MASTER_TXT = '\n'.join([
    '2020年中国工商银行股份有限公司无固定期限资本债券(第一期)(债券通),20工行永续债01BC,2028011,IB',
    '2020年中国工商银行股份有限公司无固定期限资本债券(第二期)(债券通),20工行永续债02BC,2028012,IB',
    '2025年中国农业银行股份有限公司二级资本债券(第一期)(品种一)(债券通),25农行二级资本债01A(BC),232580016,IB',
]) + '\n'

PLAN_MASTER_TXT = '\n'.join([
    '交银理财施罗德,交银理财施罗德,PLAN_JY_LC_SLD',
    '交银施罗德,交银施罗德,PLAN_JY_SLD',
]) + '\n'

PROD_MASTER_TXT = '\n'.join([
    '交银理财施罗德,交银理财施罗德,PROD_JY_LC_SLD',
    '交银施罗德,交银施罗德,PROD_JY_SLD',
]) + '\n'


class InstitutionAbbrExpansionUnitTests(unittest.TestCase):
    def test_builtin_abbr_mapping_and_boundary_safety(self) -> None:
        """核验核心内置机构简称固化替换、最长优先子公司保护、幂等自锚与词内防误替换。"""
        expected_pairs = [
            ('工银', '中国工商银行股份有限公司'),
            ('工行', '中国工商银行股份有限公司'),
            ('工行南京', '中国工商银行股份有限公司南京'),
            ('工银南京', '中国工商银行股份有限公司南京'),
            ('工行南京分行', '中国工商银行股份有限公司南京分行'),
            ('农银', '中国农业银行股份有限公司'),
            ('农发', '中国农业发展银行'),
            ('农行', '中国农业银行股份有限公司'),
            ('交行', '交通银行股份有限公司'),
            ('交银', '交通银行股份有限公司'),
            ('交银施罗德', '交银施罗德基金管理有限公司'),
            ('国开', '国家开发银行'),
            ('国开江苏', '国家开发银行江苏'),
            ('20工行永续01BC', '20中国工商银行股份有限公司永续01BC'),
            # 多字子公司最长优先，不被 2 字银行简称误拆
            ('工银理财', '工银理财有限责任公司'),
            ('工银瑞信', '工银瑞信基金管理有限公司'),
            ('农银理财', '农银理财有限责任公司'),
            ('农银汇理', '农银汇理基金管理有限公司'),
            ('交银理财', '交银理财有限责任公司'),
            ('国开证券', '国开证券股份有限公司'),
            # 幂等保护：已有标准全称绝不二次追加股份有限公司
            ('中国工商银行股份有限公司南京分行', '中国工商银行股份有限公司南京分行'),
            ('交银施罗德基金管理有限公司', '交银施罗德基金管理有限公司'),
            # 汉字词内与银行+子公司词防误替换
            ('苏农银行', '苏农银行'),
            ('汉中银行', '汉中银行'),
            ('福建投资', '福建投资'),
            ('海口行', '海口行'),
            ('交通银行理财施罗德基金', '交通银行理财施罗德基金'),
            # 裸“招银”/“信银”/“南银”/“华夏”不映射为银行全称
            ('招银', '招银'),
            ('信银', '信银'),
            ('南银', '南银'),
            ('华夏', '华夏'),
        ]
        for raw, expected in expected_pairs:
            with self.subTest(raw=raw):
                self.assertEqual(expand_institution_query_text(raw), expected)
                # 幂等性验证
                self.assertEqual(expand_institution_query_text(expected), expected)

        for key in ('工银', '工行', '农银', '农发', '农行', '交行', '交银', '交银施罗德', '国开'):
            self.assertIn(key, BUILTIN_INSTITUTION_ABBR_TO_FULL_NAME)


class EsInstitutionAbbrAndLengthRankingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.payload = [
            {'filename': 'hx_yingmi_org_es_sync_20261223.txt', 'content': ORG_MASTER_TXT},
            {'filename': 'hx_yingmi_bond_es_sync_20261223.txt', 'content': BOND_MASTER_TXT},
            {'filename': 'hx_yingmi_plan_es_sync_20261223.txt', 'content': PLAN_MASTER_TXT},
            {'filename': 'hx_yingmi_prod_es_sync_20261223.txt', 'content': PROD_MASTER_TXT},
        ]
        cls.local_srv = EsFuzzyService(es_index='hx_inst_abbr_ut')
        cls.local_srv.sync_files_payload(cls.payload, push_remote=False)

        cls.sim = _StrictEs717SimState()
        cls.es_http, cls.es_url = _start_es717_sim_server(cls.sim)
        cls.remote_srv = EsFuzzyService(es_base_url=cls.es_url, es_index='hx_inst_abbr_ut')
        cls.remote_srv.sync_files_payload(cls.payload, push_remote=True)

        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        cls.catalog = EsCatalog(
            opener,
            cls.es_url,
            'hx_inst_abbr_ut',
            None,
            10,
            10,
            {
                'institution': ('name', 'alias', 'code'),
                'bond': ('name', 'alias', 'code'),
                'plan': ('name', 'alias', 'code'),
                'product': ('name', 'alias', 'code'),
            },
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.remote_srv.close()
        cls.es_http.shutdown()
        cls.es_http.server_close()

    def _iter_engines(self):
        return (
            ('local', lambda p: self.local_srv.fuzzy_match(p)),
            ('remote_es', lambda p: self.remote_srv.fuzzy_match(p)),
            ('intranet_catalog', lambda p: self.catalog.match(p)),
        )

    def test_1_builtin_institution_abbr_exact_full_name_matching(self) -> None:
        """核验工银/工行/农银/农发/农行/交行/交银/交银施罗德/国开及子公司简称在三端均准确匹配对应标准机构。"""
        cases = [
            ('工银', 'ORG_ICBC_HQ', '中国工商银行股份有限公司'),
            ('工行', 'ORG_ICBC_HQ', '中国工商银行股份有限公司'),
            ('农银', 'ORG_ABC_HQ', '中国农业银行股份有限公司'),
            ('农行', 'ORG_ABC_HQ', '中国农业银行股份有限公司'),
            ('农发', 'ORG_ADBC_HQ', '中国农业发展银行'),
            ('交行', 'ORG_BOCOM_HQ', '交通银行股份有限公司'),
            ('交银', 'ORG_BOCOM_HQ', '交通银行股份有限公司'),
            ('交银施罗德', 'ORG_BOCOM_SCH', '交银施罗德基金管理有限公司'),
            ('国开', 'ORG_CDB_HQ', '国家开发银行'),
            # 多字子公司不串扰母行
            ('工银理财', 'ORG_ICBC_WM', '工银理财有限责任公司'),
            ('工银瑞信', 'ORG_ICBC_CS', '工银瑞信基金管理有限公司'),
            ('农银理财', 'ORG_ABC_WM', '农银理财有限责任公司'),
            ('农银汇理', 'ORG_ABC_CA', '农银汇理基金管理有限公司'),
            ('交银理财', 'ORG_BOCOM_WM', '交银理财有限责任公司'),
            ('国开证券', 'ORG_GKZQ', '国开证券股份有限公司'),
            # 防汉字词内误替换：苏农银行/汉中银行/福建投资命中自身
            ('苏农银行', 'ORG_SUNONG', '江苏苏州农村商业银行股份有限公司'),
            ('汉中银行', 'ORG_HANZHONG', '汉中银行股份有限公司'),
            ('福建投资', 'ORG_FJINV', '福建投资开发集团有限责任公司'),
        ]
        for query, exp_code, exp_full in cases:
            for label, fn in self._iter_engines():
                with self.subTest(engine=label, query=query):
                    res = fn({'text': query, 'entity_types': ['institution']})
                    matches = res['matches']
                    self.assertEqual(
                        len(matches),
                        1,
                        f'[{label}] {query!r} expected unique {exp_code}, got {[(m["code"], m["full_name"], m["score"]) for m in matches]}',
                    )
                    self.assertEqual(matches[0]['code'], exp_code)
                    self.assertEqual(matches[0]['full_name'], exp_full)
                    self.assertEqual(matches[0]['score'], 1.0)
                    self.assertEqual((matches[0]['start'], matches[0]['end']), (0, len(query)))

    def test_2_icbc_nanjing_branch_beats_subbranch_and_rejects_head_office_and_other_cities(self) -> None:
        """核验“工行南京”“工银南京”在三端均将南京分行排在建邺支行之前且严格更高分，且不误配总行或北京分行。"""
        for query in ('工行南京', '工银南京'):
            for label, fn in self._iter_engines():
                with self.subTest(engine=label, query=query):
                    res = fn({'text': query, 'entity_types': ['institution']})
                    matches = res['matches']
                    codes = [m['code'] for m in matches]
                    self.assertEqual(
                        codes,
                        ['ORG_ICBC_NJ', 'ORG_ICBC_NJ_JY'],
                        f'[{label}] {query!r} got {[(m["code"], m["full_name"], m["score"]) for m in matches]}',
                    )
                    self.assertGreater(
                        matches[0]['score'],
                        matches[1]['score'],
                        f'[{label}] 南京分行({matches[0]["score"]}) must strictly beat 南京分行建邺支行({matches[1]["score"]})',
                    )
                    self.assertEqual((matches[0]['start'], matches[0]['end']), (0, len(query)))
                    self.assertEqual(matches[0]['text'], query)
                    self.assertNotIn('ORG_ICBC_HQ', codes)
                    self.assertNotIn('ORG_ICBC_BJ', codes)

        # 推广到农行上海 / 农发江苏 / 国开江苏
        for query, exp_first in (
            ('农行上海', 'ORG_ABC_SH'),
            ('农银上海', 'ORG_ABC_SH'),
            ('农发江苏', 'ORG_ADBC_JS'),
            ('国开江苏', 'ORG_CDB_JS'),
            ('交行南京', 'ORG_BOCOM_NJ'),
            ('交银南京', 'ORG_BOCOM_NJ'),
        ):
            for label, fn in self._iter_engines():
                with self.subTest(engine=label, query=query):
                    res = fn({'text': query, 'entity_types': ['institution']})
                    matches = res['matches']
                    self.assertGreaterEqual(len(matches), 1, f'[{label}] {query!r} returned empty')
                    self.assertEqual(matches[0]['code'], exp_first, f'[{label}] {query!r} got {matches}')
                    if query in ('农行上海', '农银上海'):
                        self.assertEqual([m['code'] for m in matches], ['ORG_ABC_SH', 'ORG_ABC_SH_PD'])
                        self.assertGreater(matches[0]['score'], matches[1]['score'])

    def test_3_bond_only_never_expands_institution_abbr_while_unrestricted_searches_both(self) -> None:
        """核验“20工行永续01BC”：
        1. 限定 entity_type=['bond'] 时，完全不触发机构简称替换，仅用原文“20工行永续01BC”匹配债券；
        2. 不限定 entity_types 时，机构侧同时使用“20中国工商银行股份有限公司永续01BC”与原文“20工行永续01BC”检索，
           债券侧仍使用原文“20工行永续01BC”准确命中 2028011.IB。
        """
        query = '20工行永续01BC'

        # 1) 限定 bond：不调用 expand_institution_query_text，且远端 ES 发出的查询不含“中国工商银行股份有限公司”
        fz.align_span_to_field.cache_clear()
        with patch('huaxia.es_sync_fuzzy.expand_institution_query_text', wraps=expand_institution_query_text) as spy_exp:
            loc_bond = self.local_srv.fuzzy_match({'text': query, 'entity_types': ['bond']})
            self.assertEqual(spy_exp.call_count, 0, 'entity_types=[bond] must not invoke institution abbr expansion')
            self.assertEqual([m['code'] for m in loc_bond['matches']], ['2028011.IB'])

            self.sim.msearch_queries.clear()
            rem_bond = self.remote_srv.fuzzy_match({'text': query, 'entity_types': ['bond']})
            self.assertEqual(spy_exp.call_count, 0, 'Remote entity_types=[bond] must not invoke institution abbr expansion')
            self.assertEqual([m['code'] for m in rem_bond['matches']], ['2028011.IB'])
            dumped_bond = json.dumps(self.sim.msearch_queries, ensure_ascii=False)
            self.assertNotIn('中国工商银行股份有限公司', dumped_bond)
            self.assertIn(query, dumped_bond)

        # 2) 不限定 entity_types：远端 ES Pass 1 同时为 institution 发送“20中国工商银行股份有限公司永续01BC”与“20工行永续01BC”，
        #    同时债券侧正常命中 2028011.IB
        self.sim.msearch_queries.clear()
        rem_all = self.remote_srv.fuzzy_match({'text': query})
        dumped_all = json.dumps(self.sim.msearch_queries, ensure_ascii=False)
        self.assertIn('20中国工商银行股份有限公司永续01BC', dumped_all)
        self.assertIn(query, dumped_all)
        self.assertEqual([m['code'] for m in rem_all['matches']], ['2028011.IB'])

        # 3) 当机构索引中存在字面名称“20中国工商银行股份有限公司永续01BC”且不限定 entity_types 时，能同时经替换串命中该机构与原串命中该债券
        dual_srv = EsFuzzyService(es_index='hx_dual_unrestricted_ut')
        dual_srv.sync_files_payload([
            {
                'filename': 'hx_yingmi_org_es_sync_20261223.txt',
                'content': '20中国工商银行股份有限公司永续01BC,20中国工商银行股份有限公司永续01BC,ORG_20ICBC_TEST\n',
            },
            {
                'filename': 'hx_yingmi_bond_es_sync_20261223.txt',
                'content': '2020年中国工商银行股份有限公司无固定期限资本债券(第一期)(债券通),20工行永续01BC,2028011,IB\n',
            },
        ], push_remote=False)
        res_bond_only = dual_srv.fuzzy_match({'text': query, 'entity_types': ['bond']})
        self.assertEqual([(m['entity_type'], m['code']) for m in res_bond_only['matches']], [('bond', '2028011.IB')])

        res_unrestricted = dual_srv.fuzzy_match({'text': query})
        got_pairs = {(m['entity_type'], m['code']) for m in res_unrestricted['matches']}
        self.assertEqual(got_pairs, {('institution', 'ORG_20ICBC_TEST'), ('bond', '2028011.IB')})

    def test_4_universal_length_diff_ranking_across_all_entity_types(self) -> None:
        """核验“交通银行理财施罗德基金”在 institution / product / plan / bond 全实体类型下，
        匹配“交银理财施罗德”的分数均严格高于“交银施罗德”（本地、远端 ES、内网 EsCatalog 三端一致）。
        """
        multi_type_payload = [
            {
                'filename': 'hx_yingmi_org_es_sync_20261223.txt',
                'content': '交银理财施罗德,交银理财施罗德,ORG_JY_LC_SLD\n交银施罗德,交银施罗德,ORG_JY_SLD\n',
            },
            {
                'filename': 'hx_yingmi_plan_es_sync_20261223.txt',
                'content': '交银理财施罗德,交银理财施罗德,PLAN_JY_LC_SLD\n交银施罗德,交银施罗德,PLAN_JY_SLD\n',
            },
            {
                'filename': 'hx_yingmi_prod_es_sync_20261223.txt',
                'content': '交银理财施罗德,交银理财施罗德,PROD_JY_LC_SLD\n交银施罗德,交银施罗德,PROD_JY_SLD\n',
            },
            {
                'filename': 'hx_yingmi_bond_es_sync_20261223.txt',
                'content': '交银理财施罗德,交银理财施罗德,BOND_JY_LC_SLD,IB\n交银施罗德,交银施罗德,BOND_JY_SLD,IB\n',
            },
        ]
        loc = EsFuzzyService(es_index='hx_len_diff_ut')
        loc.sync_files_payload(multi_type_payload, push_remote=False)

        sim = _StrictEs717SimState()
        srv_http, es_url = _start_es717_sim_server(sim)
        self.addCleanup(srv_http.server_close)
        self.addCleanup(srv_http.shutdown)
        rem = EsFuzzyService(es_base_url=es_url, es_index='hx_len_diff_ut')
        self.addCleanup(rem.close)
        rem.sync_files_payload(multi_type_payload, push_remote=True)

        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        cat = EsCatalog(
            opener,
            es_url,
            'hx_len_diff_ut',
            None,
            10,
            10,
            {et: ('name', 'alias', 'code') for et in ('institution', 'bond', 'plan', 'product')},
        )

        query = '交通银行理财施罗德基金'
        for etype in ('institution', 'product', 'plan', 'bond'):
            for label, fn in (
                ('local', lambda p: loc.fuzzy_match(p)),
                ('remote_es', lambda p: rem.fuzzy_match(p)),
                ('intranet_catalog', lambda p: cat.match(p)),
            ):
                with self.subTest(entity_type=etype, engine=label):
                    res = fn({'text': query, 'entity_types': [etype]})
                    matches = res['matches']
                    names = [m['full_name'] for m in matches]
                    self.assertEqual(
                        names,
                        ['交银理财施罗德', '交银施罗德'],
                        f'[{label}|{etype}] expected ["交银理财施罗德", "交银施罗德"], got {[(m["full_name"], m["score"]) for m in matches]}',
                    )
                    self.assertGreater(
                        matches[0]['score'],
                        matches[1]['score'],
                        f'[{label}|{etype}] "交银理财施罗德"({matches[0]["score"]}) must strictly beat "交银施罗德"({matches[1]["score"]})',
                    )

    def test_5_large_inverted_index_over_300_orgs_recalls_expanded_abbr_and_ranks_by_length_diff(self) -> None:
        """超过 300 家机构走 2-gram 倒排索引时，“工银南京”“国开”“交银施罗德”仍能精准召回并按字数差排序。"""
        filler = [f'华东示范城商银行第{i:03d}分行,华东示范{i:03d}分行,FILL_ORG_{i:03d}' for i in range(340)]
        big_org_txt = ORG_MASTER_TXT + '\n'.join(filler) + '\n'
        srv = EsFuzzyService(es_index='hx_big_inst_ut')
        srv.sync_files_payload([{'filename': 'hx_yingmi_org_es_sync_20261223.txt', 'content': big_org_txt}], push_remote=False)
        self.assertGreater(srv.counts_by_type()['institution'], 300)

        res_nj = srv.fuzzy_match({'text': '工银南京', 'entity_types': ['institution']})
        self.assertEqual([m['code'] for m in res_nj['matches']], ['ORG_ICBC_NJ', 'ORG_ICBC_NJ_JY'])
        self.assertGreater(res_nj['matches'][0]['score'], res_nj['matches'][1]['score'])

        res_gk = srv.fuzzy_match({'text': '国开', 'entity_types': ['institution']})
        self.assertEqual([m['code'] for m in res_gk['matches']], ['ORG_CDB_HQ'])

        res_sch = srv.fuzzy_match({'text': '交银施罗德', 'entity_types': ['institution']})
        self.assertEqual([m['code'] for m in res_sch['matches']], ['ORG_BOCOM_SCH'])


if __name__ == '__main__':
    unittest.main()
