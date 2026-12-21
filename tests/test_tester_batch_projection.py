"""X17 同一组合成实测分别经过网页默认解析器和离线回放，逐档核对 A–Q。"""

import hashlib
import json
import os
import socket
import sqlite3
import unittest
from contextlib import closing
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from huaxia import es_sync_fuzzy, tester_batch
from huaxia.bond_parser import business_view
from huaxia.tester_batch_export import export_batch
from scripts.spot_eval import project, scoring
from tests import test_tester_batch_api as api
from tests import test_tester_batch_context as books

# 三条消息、四档原始返回。第 1、4 档可以补代码，第 2 档查无资料。
# 第 3 档已带代码，虽然名称与第 1 档相同，仍应保留原返回。
QUOTES = (
    ({"bond_name": "26合成碧泉01", "bid_yield_pct": 1.21, "bid_volume_wan": 1000},),
    ({"bond_name": "27模拟旷野07", "ofr_yield_pct": 1.31, "ofr_volume_wan": 800},),
    (
        {"bond_name": "26合成碧泉01", "bond_code": "225555.SH", "bid_yield_pct": 1.05},
        {"bond_name": "26合成澄川03", "ofr_yield_pct": 1.43, "ofr_volume_wan": 1200},
    ),
)
LABELS = (
    ({"intent": "行情", "code": "001101.IB", "bid": 1.21, "bid_qty": 1000},),
    ({"intent": "行情", "name": "27模拟旷野07", "ofr": 1.31, "ofr_qty": 900},),
    (
        {"intent": "行情", "code": "225555.SH", "bid": 1.05},
        {"intent": "行情", "code": "002203.SZ", "ofr": 1.43, "ofr_qty": 1200},
    ),
)
LOCAL = (
    "合成碧泉第一期债券\t26合成碧泉01\t001101\tIB\n"
    "合成澄川第三期债券\t26合成澄川03\t002203\tSZ\n"
)


def response(mid, number):
    return {
        "message_id": mid,
        "processing_status": "success",
        "quote_results": [
            {"quote_id": f"q{number}-{i}", "fields": deepcopy(fields)}
            for i, fields in enumerate(QUOTES[number - 1], 1)
        ],
    }


def dataset(changed=False):
    items = [books.message(i, gold=labels) for i, labels in enumerate(LABELS, 1)]
    if changed:
        items[0]["gold"][0]["code"] = "009999.IB"
    return items


def freeze_database(path, items):
    """只写独立 SQLite 回放副本，复用运行记录的公开字段和消息摘要格式。"""
    with closing(sqlite3.connect(path)) as db:
        db.execute(
            "create table ok(mid primary key,sid,seq,run,workflow,model,seconds,tokens,result,state,digest)"
        )
        for i, item in enumerate(items):
            payload = json.dumps(
                item["payload"],
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )
            db.execute(
                "insert into ok values(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    item["mid"],
                    item["session"],
                    i,
                    f"run-{i + 1}",
                    "synthetic",
                    "mock",
                    0.1,
                    0,
                    json.dumps(response(item["mid"], i + 1)),
                    json.dumps({"conversation_id": item["session"]}),
                    hashlib.sha256(payload.encode()).hexdigest(),
                ),
            )
        db.commit()


def expected_values(hit):
    return [
        (
            "行情",
            "001101.IB" if hit else "",
            "26合成碧泉01",
            "",
            "",
            "",
            1.21,
            1000,
            "",
            "",
            "",
            "",
            "",
        ),
        ("行情", "", "27模拟旷野07", "", "", "", "", "", 1.31, 800, "", "", ""),
        ("行情", "225555.SH", "26合成碧泉01", "", "", "", 1.05, "", "", "", "", "", ""),
        (
            "行情",
            "002203.SZ" if hit else "",
            "26合成澄川03",
            "",
            "",
            "",
            "",
            "",
            1.43,
            1200,
            "",
            "",
            "",
        ),
    ]


def expected_checks(hit, changed):
    return [
        {"code": hit and not changed, "bid": True, "bid_qty": True},
        {"code": True, "ofr": True, "ofr_qty": False},
        {"code": True, "bid": True},
        {"code": hit, "ofr": True, "ofr_qty": True},
    ]


def normalized(row):
    """Excel 空单元格统一为空串，时间按本地显示精确到秒。"""
    values = ["" if x is None else x for x in row]
    if values[3]:
        t = values[3]
        if isinstance(t, str):
            t = datetime.fromisoformat(t)
        values[3] = t.replace(tzinfo=None).isoformat()
    return tuple(values)


class BatchProjectionTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.directory = self.root / "datasets" / "es_sync_samples"
        self.db = self.root / "fixture.sqlite"
        freeze_database(self.db, dataset())
        # 默认实体索引和补全目录都指向本测试。禁止读取宿主配置或向外请求。
        self.enterContext(patch.object(business_view, "ROOT", self.root))
        self.enterContext(
            patch.object(
                business_view, "_DEFAULT_RESOLVER", business_view.BondIdentityResolver()
            )
        )
        self.enterContext(
            patch.object(
                os,
                "environ",
                {
                    'BUSINESS_ES_MODE': 'configured',
                    "MSG_TESTER_BATCH_DIFY_URL": "http://127.0.0.1:1",
                    "MSG_TESTER_BATCH_KEY_FILE": str(self.root / "dummy.txt"),
                    "MSG_TESTER_BATCH_WORKFLOW_ID": "synthetic",
                },
            )
        )
        (self.root / "dummy.txt").touch()
        self.blocked = []
        for obj, name in (
            (socket.socket, "connect"),
            (es_sync_fuzzy.EsFuzzyService, "_es_request"),
            (es_sync_fuzzy.MasterDataDbSource, "from_env"),
            (es_sync_fuzzy.MasterDataDbSource, "fetch_all_documents"),
            (es_sync_fuzzy.MasterDataDbSource, "lookup_by_primary_key"),
        ):
            self.blocked.append(
                self.enterContext(
                    patch.object(obj, name, side_effect=AssertionError(name))
                )
            )
        self.requests = []
        client = self.enterContext(patch.object(tester_batch, "DifyContextClient"))
        client.return_value.parse.side_effect = self.parse
        self.enterContext(
            patch.object(
                tester_batch,
                "local_fuzzy_service",
                side_effect=lambda: project.local_fuzzy_service(self.root),
            )
        )

    def tearDown(self):
        for call in self.blocked:
            call.assert_not_called()

    def parse(self, payload, **kwargs):
        self.requests.append(deepcopy(payload))
        n = int(payload["step_no"])
        data = response(payload["message_id"], n)
        data["state"] = {"conversation_id": payload["conversation_id"]}
        return data, {"workflow_id": "synthetic", "workflow_run_id": f"run-{n}"}

    def seed(self):
        self.directory.mkdir(parents=True)
        (self.directory / "hx_yingmi_bond_es_sync_20261215.txt").write_text(
            LOCAL, encoding="utf-8"
        )

    def replay(self, *, hit, changed=False, projection_root=None):
        items = dataset(changed)
        wanted = expected_values(hit)
        checks = expected_checks(hit, changed)
        expected = [
            ("甲", "", i, f"2026-12-15T09:00:{i:02d}", f"M{i}") + detail
            for i, detail in zip((1, 2, 3, 3), wanted, strict=True)
        ]
        # 每条路径在取值前都使用同一份固定返回。网页使用默认配置的解析器工厂。
        service = tester_batch.BatchService()
        preview = service.load("synthetic.xlsx", books.render(items, review={}))
        start = len(self.requests)
        service.start(preview["id"])
        job = service.get(preview["id"])
        self.assertTrue(job.finished_event.wait(5))
        task = job.snapshot()
        self.assertEqual(task["phase"], "completed")
        self.assertEqual(
            [p["raw_text"] for p in self.requests[start:]], ["M1", "M2", "M3"]
        )
        self.assertEqual([r["state"] for r in task["rows"]], ["done"] * 3)
        self.assertEqual([r["time"] for r in task["rows"]], [m["time"] for m in items])
        groups = [job.detail(row["key"])["details"] for row in task["rows"]]
        self.assertEqual([len(g) for g in groups], [1, 1, 2])
        details = [d for group in groups for d in group]
        web_rows = [
            normalized(
                tuple(row[k] for k in ("sender", "receiver", "seq", "time", "text"))
                + tuple(d["actual"][k] for k in api.FIELDS)
            )
            for row, group in zip(task["rows"], groups, strict=True)
            for d in group
        ]
        frozen = project.project(items, self.db, root=projection_root or self.root)
        self.assertEqual([len(frozen[m["mid"]]["records"]) for m in items], [1, 1, 2])
        offline_rows = [
            normalized(
                (m["sender"], m.get("receiver", ""), m["seq"], m["time"], m["text"])
                + tuple(rec.get(k) for k in api.NAMES[:13])
            )
            for m in items
            for rec in frozen[m["mid"]]["records"]
        ]
        self.assertEqual(web_rows, expected)
        self.assertEqual(offline_rows, expected)
        self.assertEqual(web_rows, offline_rows)
        # 两种导出均保留多档消息的合并行；网页导出的实测列以「实测」为前缀。
        headers, *exported = books.read(export_batch(job)).active.values
        self.assertEqual(headers[19:32], tuple("实测" + h for h in api.FIELDS))
        columns, *result = books.read(
            books.render(items, "result", actual=frozen)
        ).active.values
        self.assertEqual(columns, api.CURRENT_GOLD)
        display = [*expected[:3], ("",) * 5 + wanted[-1]]
        self.assertEqual(
            [normalized(row[:5] + row[19:32]) for row in exported], display
        )
        self.assertEqual([normalized(row) for row in result], display)

        scored = scoring.score_rows(items, frozen)
        titles = dict(zip(api.NAMES[:13], api.FIELDS, strict=True))
        titles["code"] = "证券代码或简称"
        for detail, row, flags in zip(details, scored, checks, strict=True):
            self.assertEqual(row["flags"], flags)
            bad = [k for k, ok in flags.items() if not ok]
            status = "failed" if bad else "passed"
            self.assertEqual(row["status"], status)
            self.assertEqual(detail["status"], status)
            self.assertEqual(row["bad"], bad)
            self.assertEqual(detail["bad"], [titles[k] for k in bad])
            keys = {
                "code" if key == "name" else key
                for key, h in zip(api.NAMES[1:13], api.FIELDS[1:], strict=True)
                if detail["gold"][h] not in (None, "")
            }
            self.assertEqual(keys, set(flags))
        self.assertEqual(task["metrics"]["graded"], 4)
        passed = sum(all(f.values()) for f in checks)
        self.assertEqual(task["metrics"]["passed"], passed)
        self.assertEqual(task["metrics"]["failed_details"], 4 - passed)
        self.assertEqual(task["metrics"]["accuracy"], passed / 4)
        self.assertEqual(task["metrics"]["graded_messages"], 3)
        self.assertEqual(
            task["metrics"]["passed_messages"], int(hit) + int(hit and not changed)
        )
        return web_rows, offline_rows

    def test_x17_local_hit_miss_existing_code_and_multiple_quotes(self):
        self.seed()
        self.replay(hit=True)

    def test_x17_no_source_does_not_load_present_local_index(self):
        self.seed()
        with patch.dict(os.environ):
            os.environ.pop('BUSINESS_ES_MODE')
            # 在线侧仍可访问已有样本目录，未指定来源不得读入。离线对照使用无索引目录。
            self.replay(hit=False, projection_root=self.root / 'without-index')
            tester_batch.local_fuzzy_service.assert_not_called()

    def test_x17_only_bond_file_is_loaded_without_environment_credentials(self):
        self.seed()
        for kind in ("org", "prod", "plan"):
            path = self.directory / f"hx_yingmi_{kind}_es_sync_20261215.txt"
            path.write_text("合成资料全称\t合成资料\t000009\n", encoding="utf-8")
        with patch.object(os, "environ") as env:
            env.get.return_value = None
            service = project.local_fuzzy_service(self.root)
            self.assertIsNotNone(service)
            self.assertTrue(service.lookup_best_entity("26合成碧泉01", ("bond",)))
            reads = env.get.call_args_list + env.__getitem__.call_args_list
            self.assertFalse(
                any(
                    call.args[0].startswith(
                        ("ES_USER", "ES_PASSWORD", "ES_API_KEY", "MASTER_DB_", "MYSQL_")
                    )
                    for call in reads
                )
            )
        counts = service.counts_by_type()
        self.assertEqual(counts["bond"], 2)
        self.assertEqual(sum(counts.values()), 2)

    def test_x17_missing_and_empty_local_directory_preserve_original(self):
        self.seed()
        self.replay(hit=True)
        self.directory.rename(self.root / "held-aside")
        for empty_dir in (False, True):
            with self.subTest(empty_dir=empty_dir):
                if empty_dir:
                    self.directory.mkdir(parents=True)
                self.assertIsNone(project.local_fuzzy_service(self.root))
                self.replay(hit=False)

    def test_x17_label_only_change_cannot_change_projection_or_parser_input(self):
        self.seed()
        before = self.replay(hit=True)
        after = self.replay(hit=True, changed=True)
        self.assertEqual(before, after)
        stable = [
            {
                k: v
                for k, v in p.items()
                if k not in ("message_id", "session_id", "conversation_id")
            }
            for p in self.requests
        ]
        self.assertEqual(stable[:3], stable[3:])
