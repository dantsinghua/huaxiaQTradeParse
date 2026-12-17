"""真实采集客户端 → 公开接收器 → 联测登记 → 后台执行 → 浏览器回读。"""

import base64
import hashlib
import json
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

from playwright.sync_api import expect

from .sandbox import ACCOUNT, http
from .uploader import FILE_ID, QUERY, SPOT, event, invoke, post, qt_event


def feed(app):
    code, result, _ = http(app.web, "/api/live/events?after=0&limit=200")
    assert code == 200
    return result


def wait_record(app, ack, expected="succeeded", timeout=22):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for row in feed(app)["events"]:
            if row["id"] == ack["id"] and row["status"] == expected:
                assert row["message_id"] == ack["message_id"]
                assert row["mode"] == ack["domain"]
                assert row["version"] == ack["version"]
                return row
        time.sleep(0.1)
    raise AssertionError("LIVE_RECORD_TIMEOUT")


def state(app):
    code, data, _ = http(app.web, "/api/live/state")
    assert code == 200 and data["enabled"]
    return data


def control(app, snap, mode, operation):
    raw = json.dumps(
        {"mode": mode, "version": snap["version"], "stream_id": snap["stream_id"], "operation_id": operation}
    ).encode()
    return http(
        app.web,
        "/api/live/mode",
        method="POST",
        body=raw,
        headers={"Content-Type": "application/json", "X-Tester-Live": "1"},
    )[:2]


def run(c, app):
    p = c.p
    view = p.locator("#live-host")
    get = view.locator
    chat = get("#chat-list")
    picker = get("#live-conversation")

    def row(mid):
        return chat.locator(f'[data-message-id="{mid}"]')

    def switch(mode):
        btn = get("#live-mode-" + mode)
        expect(btn).to_be_enabled(timeout=16000)
        if btn.get_attribute("aria-pressed") != "true":
            with p.expect_response("**/api/live/mode") as info:
                btn.click()
            assert info.value.ok
        expect(btn).to_have_attribute("aria-pressed", "true")
        assert state(app)["mode"] == mode

    def choose(ack):
        item = wait_record(app, ack)
        cid = item["conversation_id"]
        expect(picker.locator(f'option[value="{cid}"]')).to_have_count(1, timeout=12000)
        picker.select_option(value=cid)
        expect(row(ack["message_id"])).to_have_count(1)
        return item

    with c.case(
        "N01", "写本地草稿 → 联网测试 → 专用采集进程 POST 资金 → 排队锁定 → 切本地发送 → 回联网"
    ) as record:
        c.ready()
        c.get("#msg-input").fill("未提交草稿")
        c.click("#live-enter")
        expect(get("#live-lock")).to_have_text("仅对新消息生效")
        assert view.locator(".batch-link").count() == 0
        start = state(app)
        first = event("net-F1")
        first["domain"] = "spot_bond"
        ack = invoke(app, first)
        assert (
            ack["http"] == 200 and ack["accepted"] and not ack["duplicate"] and ack["domain"] == "money_market"
        )
        code, reply = control(app, start, "spot_bond", "lock-trial")
        assert code == 409 and reply["error"] == "MODE_BUSY"
        expect(get("#live-lock")).to_contain_text("模式锁定")
        expect(get("#live-mode-spot_bond")).to_be_disabled()
        c.shot("N01-busy")
        get("#live-exit").click()
        expect(c.get("#msg-input")).to_have_value("未提交草稿")
        c.send(SPOT, role="our")
        c.click("#live-enter")
        item = wait_record(app, ack)
        assert item["turn"]["turn_no"] == 1
        assert item["turn"]["domain"] == "money_market"
        record["post_ms"] = ack["ms"]
        record["parse_ms"] = item["timings_ms"]["total"]
        expect(get("#mm-rate")).to_have_text("1.65%", timeout=12000)
        expect(get("#mm-amount")).to_contain_text("5000")
        expect(get("#live-selected")).to_contain_text("net-F1")
        expect(row("net-F1")).to_have_class(re.compile("sent"))
        get("#mm-inquiries-tbody button").first.click()
        get("#btn-focus-all-money").click()
        c.shot("N01-money")
        assert control(app, start, "spot_bond", "lock-trial")[0] == 409
        assert state(app)["mode"] == "money_market"
    with c.case("N02", "联网改现券 → 重传旧消息、改正文冲突 → 同会话发新消息 → 新旧详情和引用跳转"):
        switch("spot_bond")
        replay = invoke(app, first)
        assert replay["http"] == 200 and replay["duplicate"] and replay["id"] == ack["id"]
        assert replay["domain"] == "money_market"
        changed = invoke(app, {**first, "message": "内容已改变"})
        assert changed["http"] == 409 and changed["error"] == "MESSAGE_ID_CONTENT_CONFLICT"
        spot = invoke(app, event("net-B1", SPOT, reply="net-F1", seq=2))
        assert spot["http"] == 200 and spot["domain"] == "spot_bond"
        spot_item = choose(spot)
        assert spot_item["turn"]["turn_no"] == 1
        expect(get("#res-bid-price")).to_have_text("1.85%", timeout=10000)
        expect(chat.locator(".mode-boundary")).to_have_count(1)
        row("net-B1").locator(".live-reply").click()
        expect(get("#live-selected")).to_contain_text("net-F1")
        expect(get("#mm-rate")).to_have_text("1.65%")
        expect(get("#live-mode-spot_bond")).to_have_attribute("aria-pressed", "true")
        row("net-B1").press("Enter")
        expect(get("#res-bid-price")).to_have_text("1.85%")
        for tab in ("mq_ws", "inquiry", "deal", "batch_quote", "current"):
            get("#rp-" + tab).click()
            expect(get("#delivery-summary")).to_contain_text("未向正式下游投递")
            assert isinstance(json.loads(get("#delivery-json").text_content()), list)
        get("#spot-downstream-card button:not([id])").first.click()
        expect(get("#live-lock")).to_have_text("仅对新消息生效")
        c.shot("N02-spot")
    with c.case("N03", "暂停跟随 → 新号相同正文 → 再发对方引用 → 恢复跟随 → 确认引用返回原条"):
        if get("#live-follow").get_attribute("aria-pressed") == "false":
            get("#live-follow").click()
        same = invoke(app, event("net-B2", SPOT, seq=3))
        other = invoke(app, event("net-B3", "这笔再看看", seq=4, reply="net-B1", sent=False))
        assert same["id"] != spot["id"]
        assert wait_record(app, same)["turn"]["turn_no"] == 2
        assert wait_record(app, other)["turn"]["turn_no"] == 3
        expect(get("#live-follow")).to_contain_text("2", timeout=8000)
        expect(get("#live-selected")).to_contain_text("net-B1")
        get("#live-follow").click()
        expect(get("#live-selected")).to_contain_text("net-B3")
        expect(row("net-B3")).to_have_class(re.compile("received"))
        row("net-B3").locator(".live-reply").click()
        expect(get("#live-selected")).to_contain_text("net-B1")
        c.shot("N03-read-history")
    with c.case("N04", "切仅模糊匹配 → 群消息与 QTrade 签名消息 → 会话切换 → 库预览和 JSON → 忽略状态通知"):
        switch("es_fuzzy")
        group = invoke(app, event("group-1", QUERY, group="990088", sent=False))
        q = qt_event("qt-1")
        signed = invoke(app, q, kind="qtrade")
        assert signed["domain"] == "es_fuzzy" and signed["accepted"]
        assert invoke(app, q, kind="qtrade")["duplicate"]
        status = invoke(app, {**q, "payload": {**q["payload"], "state": "SENDING"}}, kind="qtrade")
        assert status["ignored"]
        for ticket in (group, signed):
            hit = choose(ticket)
            assert hit["turn"] is None and hit["es_result"]["matches"]
            expect(get("#live-es")).to_be_visible(timeout=9000)
            expect(get("#es-matches-summary")).to_contain_text("命中")
            get("#es-tab-catalog").click()
            expect(get("#es-catalog-preview-tbody tr").first).to_be_visible()
            get("#es-tab-json").click()
            assert json.loads(get("#es-raw-json").text_content())["matches"]
        expect(picker.locator("option")).to_have_count(3)
        c.shot("N04-entities")
    with c.case("N05", "缺件返回 424 → 文件大小不符 → 切模式 → 文件上传和重复校验 → 原号补传保持原模式"):
        obj = event("file-1", QUERY, peer="990004")
        obj["message"].append({"type": "file", "data": {"file": FILE_ID, "name": "e2e.txt"}})
        gap = invoke(app, obj)
        assert gap["http"] == 424 and not gap["accepted"] and gap["atomic_rollback"]
        missing = wait_record(app, gap, "waiting_file")
        expect(picker.locator(f'option[value="{missing["conversation_id"]}"]')).to_have_count(1)
        picker.select_option(value=missing["conversation_id"])
        expect(get("#live-progress-title")).to_have_text("等待补件")
        c.shot("N05-missing")
        assert invoke(app, {}, kind="file", wrong_size=True)["http"] == 422
        switch("money_market")
        file = invoke(app, {}, kind="file")
        assert file["http"] == 200 and file["file_id"] == FILE_ID
        assert invoke(app, {}, kind="file")["duplicate"]
        resent = invoke(app, obj)
        assert resent["id"] == gap["id"] and resent["http"] == 200 and resent["domain"] == "es_fuzzy"
        assert wait_record(app, resent)["es_result"]["matches"]
        expect(get("#live-es")).to_be_visible(timeout=10000)
        expect(row("file-1").locator(".live-file")).to_contain_text("e2e.txt")
        expect(row("file-1")).to_have_count(1)
        c.shot("N05-restored")
    with c.case("N06", "并发重传 → 单次受理 → 同时间反序到达按序号处理 → 单独账号和普通来源不进入联测"):
        obj = event("threaded", peer="990006")
        with ThreadPoolExecutor(max_workers=6) as pool:
            acks = list(pool.map(lambda _: post(app.public, app.key, obj), range(8)))
        assert all(a["http"] == 200 for a in acks)
        assert sum(not a["duplicate"] for a in acks) == 1 and len({a["id"] for a in acks}) == 1
        assert wait_record(app, acks[0])["turn"]["turn_no"] == 1
        now = int(time.time() * 1000)
        later = invoke(app, event("later", "利率可以", seq=2, peer="990007", stamp=now, sent=False))
        earlier = invoke(app, event("earlier", seq=1, peer="990007", stamp=now))
        assert wait_record(app, earlier)["turn"]["turn_no"] == 1
        assert wait_record(app, later)["turn"]["turn_no"] == 2
        blocked = invoke(app, {**event("wrong-account"), "self_id": "990099"})
        assert blocked["http"] == 403 and blocked["error"] == "LIVE_ACCOUNT_FORBIDDEN"
        invalid = invoke(app, {**event("empty"), "message": []})
        assert invalid["http"] == 422
        assert invoke(app, {"post_type": "notice", "self_id": ACCOUNT})["ignored"]
        ordinary = invoke(app, event("outside", SPOT, peer="990099"), kind="ordinary")
        assert ordinary["http"] == 200
        assert not any(e["message_id"] in ("outside", "wrong-account", "empty") for e in feed(app)["events"])
    with c.case("N07", "切页停止轮询 → 后台持续上报 → 读取 105 条历史 → 展开更早消息 → 窄屏后 ESC 返回"):
        get("#live-exit").click()
        expect(c.get("#live-enter")).to_be_focused()
        before = c.requests["GET", "/api/live/events"]
        for i in range(105):
            result = post(
                app.public, app.key, event(f"page-{i:03}", "合成历史", seq=i + 1, peer="990008"), parse=False
            )
            assert result["http"] == 200 and result["status"] == "skipped"
        p.wait_for_timeout(1150)
        assert c.requests["GET", "/api/live/events"] == before
        c.click("#live-enter")
        expect(get("#live-lock")).to_have_text("仅对新消息生效")
        last = wait_record(app, result, "skipped")
        picker.select_option(value=last["conversation_id"])
        expect(chat.locator(".msg-row")).to_have_count(100)
        get("#live-older").click()
        expect(chat.locator(".msg-row")).to_have_count(105)
        row("page-001").click()
        p.set_viewport_size({"width": 390, "height": 844})
        assert view.evaluate("host=>host.scrollWidth<=innerWidth+1")
        c.shot("N07-mobile")
        p.keyboard.press("Escape")
        expect(c.get("#live-enter")).to_be_focused()
        expect(c.get("#chat-list .msg-row")).to_have_count(1)
        p.set_viewport_size({"width": 1440, "height": 900})
    with c.case("N08", "重启本次专用接收器 → 恢复游标与模式 → 重传已完成的资金 → 核对注册库和业务库"):
        original = state(app)
        with c.allow("offline"):
            app.restart_receiver()
            expect(c.get("#mq-ws-pill")).to_have_class(re.compile("connected"), timeout=14000)
            expect(c.get("#backend-status-text")).to_contain_text("在线", timeout=14000)
        assert state(app)["stream_id"] == original["stream_id"]
        assert state(app)["mode"] == original["mode"]
        assert invoke(app, first)["duplicate"]
        c.click("#live-enter")
        expect(get("#live-lock")).to_have_text("仅对新消息生效")
        choose(ack)
        row("net-F1").click()
        expect(get("#mm-amount")).to_contain_text("5000")
        location = next((app.directory / "live").glob("*/registration.sqlite3"))
        with sqlite3.connect(location) as db:
            count, unique = db.execute("select count(*), count(distinct id) from live_message").fetchone()
            assert count == unique == len(feed(app)["events"])
        db.close()
        with sqlite3.connect(location.parent / "huaxia_parse.sqlite3") as db:
            turns = db.execute("select count(*) from hx_messages").fetchone()[0]
            assert turns == sum(e["turn"] is not None for e in feed(app)["events"])
        db.close()
        c.shot("N08-restart")
        get("#live-exit").click()
    with c.case("N09", "浏览器生成合成 PNG → 原件 POST → 消息附图和文字 → 校验文件摘要与界面附件名") as item:
        sample = p.context.new_page()
        sample.set_viewport_size({"width": 480, "height": 180})
        sample.set_content('<meta charset="utf-8"><p style="font-size:25px">联测 7D 5000 万 1.65%</p>')
        png = sample.screenshot()
        sample.close()
        uploaded = invoke(app, {"png": base64.b64encode(png).decode("ascii")}, kind="image")
        digest = hashlib.sha256(png).hexdigest()
        assert uploaded["http"] == 200 and uploaded["file_id"] == digest
        mixed = event("photo-1", peer="991008")
        mixed["message"].append({"type": "image", "data": {"file": "sha256:" + digest, "name": "e2e.png"}})
        ack = invoke(app, mixed)
        assert ack["accepted"] and ack["http"] == 200
        c.click("#live-enter")
        captured = choose(ack)
        assert captured["attachments"][0]["file_id"] == digest
        stored = [f for f in (location.parent / "media").rglob(digest) if f.is_file()]
        assert len(stored) == 1 and stored[0].read_bytes() == png
        item.update(bytes=len(png), matched_sha=True)
        expect(row("photo-1").locator(".live-file")).to_contain_text("e2e.png")
        c.shot("N09-image")
        get("#live-exit").click()
    with c.case("N10", "普通采集端无序号首发 → 原号补序号、改路由、改正文 → 检查无重复且未进入联测"):
        original = state(app)
        obj = event("compat-1", peer="991019")
        obj.pop("message_seq")
        obj["domain"] = "money_market"
        first_ack = invoke(app, obj, kind="ordinary")
        assert first_ack["http"] == 200 and first_ack["parsed"] and not first_ack["duplicate"]
        repeat = invoke(app, {**obj, "message_seq": 2, "domain": "spot_bond"}, kind="ordinary")
        assert repeat["http"] == 200 and repeat["duplicate"] and repeat["domain"] == "money_market"
        assert invoke(app, {**obj, "message": "修改原文"}, kind="ordinary")["http"] == 409
        assert state(app)["cursor"] == original["cursor"]
