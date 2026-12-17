"""本方仅给券信息的跨展示链路合成验证。"""

from copy import deepcopy
from io import BytesIO
from threading import Lock

from openpyxl import load_workbook

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.tester_batch import (
    BatchJob,
    WorkflowParser,
    _compare,
    _project,
    local_parts,
)
from huaxia.tester_batch_export import export_batch
from scripts.spot_eval.fields import message
from scripts.spot_eval.live import RunStore
from scripts.spot_eval.original import business_rows
from scripts.spot_eval.project import eval_rows, project

FIRST = {"bond_code": "781001", "market": "IB", "bond_name": "26样本甲01"}
SECOND = {"bond_code": "781002", "market": "IB", "bond_name": "26样本乙02"}


def _message(mid="m1"):
    return message(mid, "sid", "本方甲", "本方甲", "对方乙", "sent", "2026-12-16T09:00:00+08:00", "转发", 1)


def _result(*mentions, mid="m1"):
    return {
        "message_id": mid,
        "processing_status": "ok",
        "message_intents": ["BOND_INFO"],
        "message_analysis": {
            "primary_intent": "BOND_INFO",
            "primary_intent_cn": "券信息",
            "bond_mentions": list(mentions),
        },
        "quote_results": [],
        "deal_results": [],
        "current_results": [],
        "final_results": [],
    }


def test_info_has_no_price_order_or_historical_inquiry():
    stale = {
        "inquiry_id": "prior",
        "created_message_id": "old",
        "updated_message_id": "old",
        "fields": {**FIRST, "our_direction": "bid", "yield_pct": 1.71, "volume_wan": 1000},
    }
    result = _result(FIRST, FIRST, SECOND, {}, {"bond_name": "26样本丙03"})
    result["state"] = {"inquiries": [stale]}
    result["message_analysis"]["target_inquiry_ids"] = ["prior"]
    previous = deepcopy(result)
    rows = build_bond_business_rows(result, message=_message())
    assert result == previous
    assert [(row["intent_category"], row["bond_code"], row["bond_name"]) for row in rows] == [
        ("券信息", "781001.IB", FIRST["bond_name"]),
        ("券信息", "781002.IB", SECOND["bond_name"]),
        ("券信息", "", "26样本丙03"),
    ]
    for row in rows:
        for key in (
            "our_price",
            "our_volume_wan",
            "counter_price",
            "counter_volume_wan",
            "inquiry_id",
            "deal_id",
            "quote_id",
            "our_direction",
        ):
            assert row.get(key) in (None, "")
    assert build_bond_business_rows(result, message={**_message(), "raw_text": "[withdraw msg]"}) == []


def test_explicit_inquiry_wins_only_for_identical_bond():
    result = _result(FIRST, SECOND, {**FIRST, "market": "SH"}, {**FIRST, "bond_code": "781004"})
    result["message_intents"] = ["NEW_INQUIRY"]
    result["message_analysis"]["target_inquiry_ids"] = ["i1"]
    inq = {
        "inquiry_id": "i1",
        "created_message_id": "m1",
        "status": "inquiring",
        "fields": {**FIRST, "our_direction": "bid", "yield_pct": 1.815, "volume_wan": 3000},
    }
    state = {"inquiries": [inq]}
    rows = build_bond_business_rows({**result, "state": state}, message=_message())
    assert rows[0]["intent_category"] == "询价"
    assert rows[0]["our_price"] == 1.815 and rows[0]["our_volume_wan"] == 3000
    assert [(r["intent_category"], r["bond_code"]) for r in rows[1:]] == [
        ("券信息", "781002.IB"),
        ("券信息", "781001.SH"),
        ("券信息", "781004.IB"),
    ]
    records = _project(SpotBusinessSheetBuilder(), _message(), result, state)
    assert [v["code"] for v in records] == ["781001.IB", "781002.IB", "781001.SH", "781004.IB"]
    assert [(v["intent"], v["own_price"]) for v in records if v["intent"] == "询价"] == [("询价", 1.815)]


def test_explicit_deal_is_not_duplicated_by_the_same_mention():
    result = _result(FIRST, SECOND)
    result["message_intents"] = ["DEAL_REPORT"]
    result["deal_results"] = [
        {
            "deal_id": "d1",
            "status": "confirmed",
            "fields": {**FIRST, "our_direction": "ofr", "yield_pct": 1.82, "volume_wan": 3000},
        }
    ]
    rows = build_bond_business_rows(result, message=_message())
    assert [(r["intent_category"], r["bond_code"]) for r in rows] == [
        ("成交", "781001.IB"),
        ("券信息", "781002.IB"),
    ]


def test_identity_only_completes_missing_fields_but_copies_no_terms():
    class Master:
        def fuzzy_match(self, payload):
            assert payload["entity_types"] == ["bond"]
            return {
                "matches": [
                    {"code": "781003.IB", "short_name": "26样本丙03", "entity_type": "bond"},
                    {"code": "781003.SH", "short_name": "26样本丙03", "entity_type": "bond"},
                ]
            }

    result = _result(
        {
            "bond_name": "26样本丙03",
            "market": "SH",
            "bid_yield_pct": 1.55,
            "quote_id": "discard",
            "volume_wan": 5000,
        }
    )
    only = build_bond_business_rows(result, message=_message(), fuzzy_service=Master())
    assert [(r["bond_code"], r["bond_name"]) for r in only] == [("781003.SH", "26样本丙03")]
    assert not {"quote_id", "bid_yield_pct", "volume_wan"}.intersection(only[0])
    (snapshot,) = business_rows(
        {
            "records": [
                {"intent": "券信息", "name": "26样本丙03", "code": "781003.SH", "ofr": 2.1, "own_qty": 1234}
            ]
        }
    )
    assert snapshot == {"intent": "券信息", "name": "26样本丙03", "code": "781003.SH"}


def test_repeated_partial_mentions_do_not_discard_later_explicit_identity():
    result = _result(
        {"bond_name": FIRST["bond_name"]}, FIRST, {"bond_code": SECOND["bond_code"], "market": "IB"}, SECOND
    )
    rows = build_bond_business_rows(result, message=_message())
    assert [(r["bond_code"], r["bond_name"]) for r in rows] == [
        ("781001.IB", FIRST["bond_name"]),
        ("781002.IB", SECOND["bond_name"]),
    ]


def test_detail_and_snapshot_keep_identity_across_workbook_export():
    class Client:
        def parse(self, payload, **kwargs):
            return {**_result(FIRST, SECOND, mid=payload["message_id"]), "state": {}}, {}

    parser = WorkflowParser(Client())
    job = BatchJob(
        "raw",
        [
            {
                "mid": "r1",
                "direction": "sent",
                "text": "转发",
                "sender": "本方甲",
                "receiver": "对方乙",
                "our": "本方甲",
                "peer": "对方乙",
                "session": "s1",
                "time": "2026-12-16T09:00:00+08:00",
                "seq": 1,
                "sheet": "测试",
                "row": 2,
                "tab": 0,
                "gold": [],
            }
        ],
    )
    job._run(parser, Lock())
    assert job.phase == "completed" and job.failed == 0
    for data in (job.results["r1"], job.business["r1"]):
        assert [(r["intent"], r["code"]) for r in data] == [("券信息", "781001.IB"), ("券信息", "781002.IB")]
        assert all(r.get(k) is None for r in data for k in ("bid", "ofr", "own_price", "own_qty", "price"))
    wb = load_workbook(BytesIO(export_batch(job)), read_only=True, data_only=True)
    try:
        rows = list(wb.active.values)
        assert [r[5:8] for r in rows[1:]] == [
            ("券信息", "781001.IB", FIRST["bond_name"]),
            ("券信息", "781002.IB", SECOND["bond_name"]),
        ]
        assert not any(v for r in rows[1:] for v in r[8:18])
    finally:
        wb.close()


def test_offline_and_live_share_rows_and_do_not_repeat_the_previous_message(tmp_path):
    store = RunStore(tmp_path, "synthetic")
    items = []
    builder = SpotBusinessSheetBuilder()
    for seq, mentions in enumerate(((FIRST, SECOND), (SECOND,))):
        mid = f"m{seq}"
        msg = _message(mid)
        event = _result(*mentions, mid=mid)
        store.record(mid, "flow", mid, "local", "ok", 0, 0, success=("sid", seq, msg, 1, event, {}))
        items.append({"mid": mid, "session": "sid", "tab": 0, "payload": msg})
        assert len(_project(builder, msg, event, {})) == len(mentions)
        assert not builder.legacy_rows
    store.db.close()
    for full in (False, True):
        out = project(items, tmp_path / "runs.sqlite", root=tmp_path, include_context=full)
        assert [r["code"] for r in business_rows(out["m0"])] == ["781001.IB", "781002.IB"]
        assert [r["code"] for r in business_rows(out["m1"])] == ["781002.IB"]
        assert all(
            r["intent"] == "券信息" and not r.get("quote_id") for x in out.values() for r in x["records"]
        )


def test_old_quote_tail_uses_explicit_price_without_borrowing_original_amount():
    item = {
        "text": "781001.IB 26样本甲01 1.95/1.92 2000/3000\n1.93 ofr",
        "direction": "sent",
        "mid": "old-m",
        "sender": "本方",
        "tab": 0,
    }
    head = {"intent": "行情", "code": "781001.IB", "bid": 1.95, "bid_qty": 2000, "ofr": 1.92, "ofr_qty": 3000}
    actual = [{**head, "ofr": 1.93}]
    plain = deepcopy(actual)
    gold = [head, {"intent": "行情", "code": "781001.IB", "ofr": 1.93}]
    rows = _compare(item, gold, actual)
    assert [r["status"] for r in rows] == ["passed", "passed"]
    assert not rows[0]["actual"] and "补测" in rows[0]["source"]
    assert rows[1]["actual"]["市场ofr量"] == 3000 and rows[1]["used"]["市场ofr量"] is None
    assert _compare(item, [head, {**gold[1], "ofr_qty": 3000}], actual)[1]["status"] == "failed"
    assert actual == plain


def test_new_sent_message_never_recreates_a_market_row_from_split():
    item = {
        "text": "781001.IB 26样本甲01 1.95/1.92 2000/3000\n1.94 bid 600",
        "direction": "sent",
        "mid": "new-m",
        "sender": "本方",
        "tab": 0,
        "gold": [{"intent": "行情"}] * 2,
    }
    parts = local_parts(item)
    assert parts and parts[0]["records"][0]["intent"] == "券信息"
    current = [{"intent": "询价", "code": "781001.IB", "side": "bid", "own_price": 1.94, "own_qty": 600}]
    assert eval_rows(item, {"records": current}, parts) == [{**current[0], "original_position": 1}]
    other_market = [{"intent": "行情", "code": "781001.SH", "name": "26样本甲01", "tail": True}]
    assert eval_rows(item, {"records": other_market}, parts) == [{**other_market[0], "original_position": 1}]
    old = {"intent": "行情", "code": "781001.IB", "name": "26样本甲01", "bid": 1.95, "bid_qty": 2000}
    cached = ({"run": "r0", "records": [old]}, parts[1])
    assert eval_rows(item, {"records": current}, cached) == [{**current[0], "original_position": 1}]
    assert eval_rows(item, {"records": other_market}, cached) == [{**other_market[0], "original_position": 1}]
