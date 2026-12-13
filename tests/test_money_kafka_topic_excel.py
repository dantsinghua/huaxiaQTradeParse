"""资金 Kafka 主题解析结果 Excel 回归用例（docs/资金Kafka主题解析结果Excel说明.md 第 6 节验收点 1–8，
外加 Money Export Dev 交付时列的第 9 点：auto 来源判定）。

做法：起一个本地 Dify mock（/v1/info、/v1/workflows/run），mock 内部用本地 DSL 执行器
（dify/huaxia-context.yml，与 run_money_batch 的 local 模式同一套节点代码）算出真实结果，
让 scripts/run_money_batch.py 以 dify 模式跑 3+3 组会话；跑批侧写出 repo_mq_messages 与 Kafka Excel，
再用 scripts/export_money_kafka_excel.py 的函数做离线重建与 auto 判定校验。不连真实 Dify / Kafka / MySQL。
"""
from __future__ import annotations

import copy
from collections import Counter, defaultdict
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import shutil
import tempfile
import threading
import unittest

ROOT = Path(__file__).resolve().parents[1]

ALLOWED_EXTRA = {
    'data.institutionId', 'data.ourProductId', 'data.counterpartyProductId',
    'data.counterpartyInstitutionId', 'data.bonds[].bondId',
}
TOPIC_SHEETS = {
    'quote': 'repo.quote 资金行情',
    'deal_inquiry': 'repo.deal 询价阶段',
    'deal_deal': 'repo.deal 成交阶段',
    'match': 'repo.collateral.match 对券',
    'verify': 'repo.collateral.verify 验券',
    'message': 'repo.message 原始消息',
}
ENTITY = {'quote': 'quoteId', 'deal_inquiry': 'inquiryId', 'deal_deal': 'inquiryId', 'match': 'matchId', 'verify': 'verifyId'}
ENVELOPE = ('eventId', 'eventType', 'eventTime', 'sendTime', 'sessionId', 'messageId', 'replyToMessageId')


def _sheet_key(event_type: str) -> str | None:
    for prefix, key in (('quote.', 'quote'), ('inquiry.', 'deal_inquiry'), ('deal.', 'deal_deal'),
                        ('collateral.match.', 'match'), ('collateral.verify.', 'verify'), ('message.', 'message')):
        if str(event_type or '').startswith(prefix):
            return key
    return None


def _doc_cell(v):
    """文档 3.4 的单元格取值规则。"""
    if v is None or v == '':
        return None
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, (list, dict)):
        if not v:
            return None
        return json.dumps(v, ensure_ascii=False, separators=(',', ':'))
    return v


def _norm(v):
    return None if v in (None, '') else v


def read_sheet(path: Path, name: str) -> tuple[list[str], list[dict]]:
    from openpyxl import load_workbook

    wb = load_workbook(path, read_only=True, data_only=True)
    try:
        rows = list(wb[name].iter_rows(values_only=True))
    finally:
        wb.close()
    header = [str(h).split('\n')[-1] if h is not None else '' for h in rows[3]]
    data = [dict(zip(header, r)) for r in rows[4:]]
    return header, data


class _MockDify:
    """Dify 1.18 workflow mock：结果由本地 DSL 执行器真实计算；记录收到的 state 是否带 _repo_mq_ledger。"""

    def __init__(self) -> None:
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor

        self.executor = get_or_compile_dsl_executor((ROOT / 'dify' / 'huaxia-context.yml').resolve(), domain='money_market')
        self.lock = threading.Lock()
        self.ledger_seen: list[str] = []
        self.calls = 0
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def _send(self, obj, code=200):
                body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path == '/v1/info':
                    return self._send({'name': '华夏资金上下文识别'})
                return self._send({}, 404)

            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                req = json.loads(self.rfile.read(length).decode('utf-8'))
                inputs = req.get('inputs') or {}
                msg = json.loads(inputs['message_json'])
                state = json.loads(inputs.get('state_json') or '{}')
                hist = json.loads(inputs.get('history_json') or '[]')
                with mock.lock:
                    mock.calls += 1
                    if '_repo_mq_ledger' in json.dumps(state, ensure_ascii=False):
                        mock.ledger_seen.append(msg.get('message_id'))
                    res, _tag = mock.executor.execute_money_market(msg, state, hist)
                st = res.pop('state', {})
                self._send({
                    'workflow_run_id': f"run-{msg.get('message_id')}",
                    'data': {
                        'id': f"run-{msg.get('message_id')}", 'workflow_id': 'wf-money', 'status': 'succeeded',
                        'outputs': {'result_json': json.dumps(res, ensure_ascii=False), 'state_json': json.dumps(st, ensure_ascii=False)},
                        'elapsed_time': 0.01,
                    },
                })

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def url(self) -> str:
        host, port = self.server.server_address
        return f'http://{host}:{port}/v1'

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class MoneyKafkaTopicExcelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from scripts import run_money_batch as money_batch

        cls.tmp = Path(tempfile.mkdtemp(prefix='money_kafka_xlsx_'))
        cls.mock = _MockDify()
        cls.out_dir = cls.tmp / 'money_out'
        try:
            cls.summary = money_batch.run_batch(
                cls.out_dir, max_workers=2, mode='dify', dify_base_url=cls.mock.url,
                dify_api_key='app-money-test', limit=3,
            )
        finally:
            cls.mock.close()
        cls.summary_raw = (cls.out_dir / 'summary.json').read_text(encoding='utf-8')
        cls.turns = [json.loads(l) for l in (cls.out_dir / 'runs.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
        rel = (cls.summary.get('outputs') or {}).get('kafka_topic_report_xlsx')
        cls.xlsx = (cls.out_dir / Path(rel).name) if rel else None

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.tmp, ignore_errors=True)

    # ---- helpers ----
    def _stored_payloads(self) -> list[tuple[dict, dict]]:
        out = []
        for t in self.turns:
            if t.get('execution') == 'succeeded':
                for p in (t.get('result') or {}).get('repo_mq_messages') or []:
                    out.append((t, p))
        return out

    def _require_xlsx(self) -> Path:
        self.assertIsNotNone(self.xlsx, f"summary.outputs 缺 kafka_topic_report_xlsx：{self.summary.get('kafka_topic_summary')}")
        self.assertTrue(self.xlsx.is_file(), self.xlsx)
        return self.xlsx

    # ---- 7 跑批产物 ----
    def test_7_batch_summary_outputs_and_reconciliation(self) -> None:
        self.assertEqual(self.summary['failed_messages'], 0)
        self._require_xlsx()
        ks = self.summary['kafka_topic_summary']
        self.assertNotIn('error', ks, ks)
        self.assertEqual(ks['mq_source'], 'stored', ks.get('mq_source_note'))
        self.assertTrue(ks['row_reconciliation'])
        for name, rec in ks['row_reconciliation'].items():
            self.assertTrue(rec['match'], f'{name}: {rec}')
        # summary 里没有宿主机绝对路径
        self.assertNotIn(str(self.tmp), self.summary_raw)
        for host_prefix in ('/mnt/c/Users/', '/home/', '/tmp/', 'C:\\\\Users', 'C:/Users'):
            self.assertNotIn(host_prefix, self.summary_raw, host_prefix)

    def test_7_ledger_never_sent_to_dify(self) -> None:
        self.assertGreater(self.mock.calls, 10)
        self.assertEqual(self.mock.ledger_seen, [], '_repo_mq_ledger 只在跑批侧传递，不得送进 Dify')

    def test_7_versions_continue_across_turns(self) -> None:
        groups: dict[tuple, list[tuple[int, dict]]] = defaultdict(list)
        for t, p in self._stored_payloads():
            key = _sheet_key(p.get('eventType'))
            if key in (None, 'message'):
                continue
            ent = ENTITY[key]
            topic = 'deal' if key.startswith('deal_') else key
            groups[(t.get('case_id'), t.get('session_key') or t.get('scope'), topic, (p.get('data') or {}).get(ent))].append((t.get('turn_index'), p))
        multi = {k: v for k, v in groups.items() if len({ti for ti, _ in v}) >= 2}
        self.assertTrue(multi, '样本里应至少有一个跨轮多版本的实体')
        for k, items in multi.items():
            vers = [(p.get('data') or {}).get('version') for _, p in items]
            self.assertEqual(vers, list(range(1, len(vers) + 1)), f'{k}: 版本应跨轮连续 {vers}')
            ent_vals = {(p.get('data') or {}).get(ENTITY['quote' if k[2] == 'quote' else ('deal_inquiry' if k[2] == 'deal' else k[2])]) for _, p in items}
            self.assertEqual(len(ent_vals), 1, f'{k}: 编号不得变化')
        # 至少有一个 deal 主题实体跨轮接续（如 inquiry.created v1 -> inquiry.updated / deal.created v2）
        self.assertTrue(any(topic == 'deal' for (_, _, topic, _) in multi))

    # ---- 1 行数 ----
    def test_1_row_counts_per_topic(self) -> None:
        path = self._require_xlsx()
        counts = Counter(_sheet_key(p.get('eventType')) for _, p in self._stored_payloads())
        counts['message'] = len(self.turns)
        for key, name in TOPIC_SHEETS.items():
            _, rows = read_sheet(path, name)
            self.assertEqual(len(rows), counts.get(key, 0), f'{name}: 行数 != 报文条数')
        deal_total = sum(1 for _, p in self._stored_payloads() if str(p.get('eventType', '')).startswith(('inquiry.', 'deal.')))
        _, r1 = read_sheet(path, TOPIC_SHEETS['deal_inquiry'])
        _, r2 = read_sheet(path, TOPIC_SHEETS['deal_deal'])
        self.assertEqual(len(r1) + len(r2), deal_total)
        self.assertGreater(counts.get('quote', 0), 0)
        self.assertGreater(counts.get('deal_inquiry', 0), 0)

    # ---- 2 列与 payload_json 一致 ----
    def test_2_columns_match_payload_json(self) -> None:
        path = self._require_xlsx()
        for key, name in TOPIC_SHEETS.items():
            header, rows = read_sheet(path, name)
            data_cols = [h for h in header if h.startswith('data.')]
            observed: set[str] = set()
            for i, row in enumerate(rows):
                p = json.loads(row['payload_json'])
                for ek in ENVELOPE:
                    self.assertEqual(_norm(row[ek]), _norm(_doc_cell(p.get(ek))), f'{name} 行{i + 5} {ek}')
                data = p.get('data') or {}
                expect_cols: dict[str, object] = {}
                for dk, dv in data.items():
                    observed.add(dk)
                    if key == 'message' and dk == 'sender' and isinstance(dv, dict):
                        for sk, sv in dv.items():
                            expect_cols[f'data.sender.{sk}'] = sv
                    else:
                        expect_cols[f'data.{dk}'] = dv
                for col, v in expect_cols.items():
                    self.assertIn(col, header, f'{name}: payload 键 {col} 没有对应列')
                    self.assertEqual(_norm(row[col]), _norm(_doc_cell(v)), f'{name} 行{i + 5} {col}')
                for col in data_cols:
                    if col not in expect_cols:
                        self.assertIsNone(_norm(row[col]), f'{name} 行{i + 5}: 报文里没有 {col}，单元格应为空')
            if rows:
                top_level = {c[len('data.'):].split('.')[0] for c in data_cols}
                not_in_payload = top_level - observed
                self.assertTrue(not_in_payload <= {'group_id'}, f'{name}: 表里有报文里不存在的字段 {sorted(not_in_payload)}')

    def test_2_numeric_cells_keep_number_type(self) -> None:
        # 文档 3.4：数字写数字原值（不转文本）
        path = self._require_xlsx()
        _, rows = read_sheet(path, TOPIC_SHEETS['deal_inquiry'])
        self.assertTrue(rows)
        for row in rows:
            self.assertIsInstance(row['data.version'], int)
            if _norm(row.get('data.amountWan')) is not None:
                self.assertIsInstance(row['data.amountWan'], (int, float))

    # ---- 3 字段对账 ----
    def test_3_field_reconciliation(self) -> None:
        ks = self.summary['kafka_topic_summary']
        self.assertEqual(ks['missing_doc_fields'], [], '文档字段缺失应为 0')
        for item in ks['extra_fields']:
            suffix = item.split(':', 1)[1]
            self.assertIn(suffix, ALLOWED_EXTRA, f'意外的文档外字段 {item}')
        _, rows = read_sheet(self._require_xlsx(), '字段对账')
        for r in rows:
            if r['in_doc'] == '是':
                self.assertFalse(str(r['verdict']).startswith('缺失'), r)
            else:
                self.assertIn(f"{r['level']}.{r['field']}", ALLOWED_EXTRA, r)

    # ---- 4 报文校验 ----
    def test_4_validation_all_passed(self) -> None:
        ks = self.summary['kafka_topic_summary']
        self.assertEqual(ks['validation_issues'], 0, ks.get('validation_issue_rules'))
        _, rows = read_sheet(self._require_xlsx(), '报文校验')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['rule'], '全部通过')

    # ---- 5 排序与成交后编号不变 ----
    def test_5_entity_versions_grouped_and_deal_ids_stable(self) -> None:
        path = self._require_xlsx()
        for key in ('quote', 'deal_inquiry', 'deal_deal', 'match', 'verify'):
            _, rows = read_sheet(path, TOPIC_SHEETS[key])
            pos: dict[tuple, list[int]] = defaultdict(list)
            vers: dict[tuple, list[int]] = defaultdict(list)
            for i, r in enumerate(rows):
                k = (r['case_id'], r['session'], r[f'data.{ENTITY[key]}'])
                pos[k].append(i)
                vers[k].append(r['data.version'])
            for k, idx in pos.items():
                self.assertEqual(idx, list(range(idx[0], idx[0] + len(idx))), f'{TOPIC_SHEETS[key]} {k}: 同一实体应排在一起')
                self.assertEqual(vers[k], sorted(vers[k]), f'{TOPIC_SHEETS[key]} {k}: version 应升序')
        # 成交阶段：inquiryId 沿用询价阶段，同一 inquiryId 只有一个 dealId，且 version 接询价阶段继续累加
        _, inq_rows = read_sheet(path, TOPIC_SHEETS['deal_inquiry'])
        _, deal_rows = read_sheet(path, TOPIC_SHEETS['deal_deal'])
        self.assertTrue(deal_rows, '样本里应有成交阶段报文，否则本验收点无从验证')
        inq_ids = {(r['case_id'], r['session'], r['data.inquiryId']) for r in inq_rows}
        by_inq: dict[tuple, set] = defaultdict(set)
        for r in deal_rows:
            k = (r['case_id'], r['session'], r['data.inquiryId'])
            self.assertIn(k, inq_ids, f'成交阶段 inquiryId 应来自询价阶段 {k}')
            self.assertTrue(r['data.dealId'])
            by_inq[k].add(r['data.dealId'])
            max_inq_ver = max(x['data.version'] for x in inq_rows if (x['case_id'], x['session'], x['data.inquiryId']) == k)
            self.assertGreater(r['data.version'], max_inq_ver)
        for k, ids in by_inq.items():
            self.assertEqual(len(ids), 1, f'{k}: dealId 不得变化 {ids}')

    # ---- 6 券明细 ----
    def test_6_bond_detail_rows(self) -> None:
        path = self._require_xlsx()
        n = sum(len((p.get('data') or {}).get('bonds') or []) for _, p in self._stored_payloads()
                if _sheet_key(p.get('eventType')) in ('match', 'verify'))
        _, rows = read_sheet(path, '对券验券 券明细')
        self.assertEqual(len(rows), n)
        self.assertEqual(self.summary['kafka_topic_summary']['bond_rows'], n)
        self.assertGreater(n, 0, '3 组验券对券样本里应有券明细')

    # ---- 8 离线重建与实时报文一致 ----
    def test_8_rebuild_equals_runtime_payloads(self) -> None:
        from scripts.export_money_kafka_excel import collect_records

        stored = collect_records(self.turns, mq_source='stored')
        rebuilt = collect_records(self.turns, mq_source='rebuild')
        self.assertEqual(stored['mq_source'], 'stored')
        self.assertEqual(rebuilt['mq_source'], 'rebuild')
        self.assertEqual(rebuilt['errors'], [])

        def biz(c):
            out = []
            for r in c['records']:
                if r['sheet_key'] in (None, 'message'):
                    continue
                p = copy.deepcopy(r['payload'])
                p.pop('eventTime', None)
                out.append((r['turn'].get('case_id'), r['turn'].get('turn_index'), p))
            return out

        a, b = biz(stored), biz(rebuilt)
        self.assertEqual(len(a), len(b), '报文条数不同')
        for x, y in zip(a, b):
            self.assertEqual(x, y)

    def test_8_rebuild_via_cli_reconciles(self) -> None:
        from scripts import export_money_kafka_excel as exporter
        from unittest.mock import patch

        rep = self.tmp / 'rebuild_report.json'
        with patch('builtins.print'):
            rc = exporter.main(['--runs-dir', str(self.out_dir), '--output-dir', str(self.tmp / 'rebuild'), '--tag', 'rebuild',
                                '--mq-source', 'rebuild', '--report-json', str(rep)])
        self.assertEqual(rc, 0)
        report = json.loads(rep.read_text(encoding='utf-8'))
        self.assertEqual(report['mq_source'], 'rebuild')
        self.assertEqual(report['topic_counts'], self.summary['kafka_topic_summary']['topic_counts'])
        self.assertTrue(all(v['match'] for v in report['row_reconciliation'].values()))
        self.assertEqual(report['validation_issues'], 0)
        _, rows = read_sheet(self.tmp / 'rebuild' / '资金语料_Kafka主题解析结果_rebuild.xlsx', TOPIC_SHEETS['quote'])
        self.assertTrue(all(str(r['mq_source']).startswith('离线重建') for r in rows))

    # ---- 9 auto 判定 ----
    def test_9_auto_source_decision(self) -> None:
        from scripts.export_money_kafka_excel import SOURCE_REBUILT, SOURCE_STORED, collect_records, decide_mq_source

        self.assertEqual(decide_mq_source(self.turns, 'auto')[0], 'stored')
        auto = collect_records(self.turns, mq_source='auto')
        self.assertEqual({r['source'] for r in auto['records'] if r['sheet_key'] not in (None, 'message')}, {SOURCE_STORED})
        _, rows = read_sheet(self._require_xlsx(), TOPIC_SHEETS['quote'])
        self.assertTrue(all(r['mq_source'] == SOURCE_STORED for r in rows))

        # 旧格式：version 不是整数 / 编号无会话短哈希 -> 整批改走离线重建
        for mutate in ('version', 'id'):
            old = copy.deepcopy(self.turns)
            for t in old:
                for p in (t.get('result') or {}).get('repo_mq_messages') or []:
                    d = p.get('data') or {}
                    if mutate == 'version':
                        d['version'] = str(d.get('version'))
                    elif d.get('inquiryId'):
                        d['inquiryId'] = 'INQ-20251201-0001'
            with self.subTest(old_format=mutate):
                self.assertEqual(decide_mq_source(old, 'auto')[0], 'rebuild')
                srcs = {r['source'] for r in collect_records(old, mq_source='auto')['records'] if r['sheet_key'] not in (None, 'message')}
                self.assertEqual(srcs, {SOURCE_REBUILT})
        # 没有 repo_mq_messages（旧 Dify 跑批）-> 重建；stored 模式直接报错
        bare = copy.deepcopy(self.turns)
        for t in bare:
            (t.get('result') or {}).pop('repo_mq_messages', None)
        self.assertEqual(decide_mq_source(bare, 'auto')[0], 'rebuild')
        with self.assertRaises(ValueError):
            decide_mq_source(bare, 'stored')


if __name__ == '__main__':
    unittest.main()
