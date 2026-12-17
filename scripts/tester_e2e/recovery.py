"""只在临时实例制造回执丢失、读中断、进程中断。成功结果来自真实服务。"""

import re
import sqlite3
import time
from contextlib import contextmanager

from playwright.sync_api import expect

from .live import state, wait_record
from .local import history, parties
from .sandbox import free_ports, http
from .uploader import FILE_ID, MONEY, SPOT, event, invoke

PARSE = "**/api/messages/parse?async=1"
STATUS = "**/api/messages/parse/status?*"


@contextmanager
def dropping(c, pattern, *, after=False):
    seen = []

    def drop(route):
        if after:
            seen.append(route.fetch().status)
        else:
            seen.append(None)
        route.abort()

    with c.allow("offline"):
        c.p.route(pattern, drop)
        try:
            yield seen
        finally:
            c.p.unroute(pattern, drop)


def run(c, app):
    p, get, click = c.p, c.get, c.click
    sends = ("POST", "/api/messages/parse")
    check, release = get("#btn-parse-check"), get("#btn-parse-release")
    live = get("#live-host").locator
    with c.case("R01", "禁用剪贴板权限 → 复制显示手动提示 → 丢弃已受理的 POST 回执 → 自动按原号回查"):
        c.ready()
        parties(c, sid="recover-spot")
        p.context.grant_permissions([], origin=c.root)
        click("#btn-copy-spot-json")
        expect(get("#btn-copy-spot-json")).to_have_text(re.compile("请按 Ctrl|剪贴板不可用"))
        p.context.clear_permissions()
        with dropping(c, PARSE, after=True) as codes:
            c.send(SPOT, role="our")
            assert codes == [202]
        assert c.requests[sends] == 1 and len(history(app, "spot_bond", "recover-spot")) == 1
        expect(check).to_be_hidden()
        c.shot("R01-once")
    with c.case("R02", "资金轮询断网 → 待核对时禁止再次发送、清空和导入 → 恢复连接 → 手动回查"):
        click("#tab-money")
        parties(c, sid="recover-money")
        with dropping(c, STATUS) as lost:
            get("#msg-input").fill(MONEY)
            click("#btn-primary-send")
            expect(check).to_be_visible(timeout=15000)
            assert len(lost) == 4
            c.shot("R02-readback")
            get("#msg-input").fill("尚未发送")
            get("#msg-input").press("Control+Enter")
            before = c.requests["POST", "/api/sessions/reset"]
            click("#btn-reset")
            click("#import-open")
            expect(get("#import-modal")).to_be_hidden()
            assert c.requests["POST", "/api/sessions/reset"] == before
        click("#btn-parse-check")
        expect(get("#send-hint")).to_contain_text("已找回")
        expect(get("#mm-amount")).to_contain_text("5000")
        expect(get("#msg-input")).to_have_value("尚未发送")
        expect(check).to_be_hidden()
        assert c.requests[sends] == 2
    with c.case("R03", "回查中断后刷新页面 → 从浏览器恢复原任务号 → 只读找回两轮历史"):
        with dropping(c, STATUS):
            get("#msg-input").fill("我出隔夜3000万 1.5%")
            click("#btn-primary-send")
            expect(check).to_be_visible(timeout=15000)
            ticket = p.evaluate("JSON.parse(sessionStorage.getItem(pendingKey))")
            assert set(ticket) == {"domain", "message_id", "session_id"}
        p.reload()
        expect(get("#send-hint")).to_contain_text("已找回")
        expect(get("#chat-list .msg-row")).to_have_count(2)
        expect(get("#tab-money")).to_have_attribute("aria-pressed", "true")
        assert c.requests[sends] == 3 and not p.evaluate("sessionStorage.getItem(pendingKey)")
        c.shot("R03-reloaded")
    with c.case("R04", "上报前断网 → 取消解除等待 → 已核对后解除 → 原会话轮次未增加"):
        with dropping(c, PARSE), dropping(c, STATUS):
            get("#msg-input").fill(MONEY)
            click("#btn-primary-send")
            expect(release).to_be_visible(timeout=15000)
        c.confirm = False
        release.click()
        expect(release).to_be_visible()
        c.confirm = True
        release.click()
        expect(get("#send-hint")).to_contain_text("已解除等待")
        expect(release).to_be_hidden()
        assert len(history(app, "money_market", "recover-money")) == 2
    with c.case("R05", "读取新会话失败 → 原结果不串入新会话 → 发送被拦截 → 重连后只提交一次"):
        with dropping(c, "**/api/sessions/money_market/*"):
            get("#session-id").fill("not-loaded")
            get("#session-id").press("Tab")
            expect(get("#send-hint")).to_contain_text("读取失败")
            expect(get("#chat-list .msg-row")).to_have_count(0)
            expect(get("#mm-rate")).to_have_text("—")
            before = c.requests[sends]
            get("#msg-input").fill(MONEY)
            click("#btn-primary-send")
            expect(get("#send-hint")).to_contain_text("尚未发送")
            assert c.requests[sends] == before
            expect(get("#msg-input")).to_have_value(MONEY)
        c.send(MONEY, role="our")
        assert c.requests[sends] == before + 1
        with dropping(c, "**/api/sessions/reset"):
            click("#btn-reset")
            expect(get("#send-hint")).to_contain_text("未确认会话重置成功")
            expect(get("#chat-list .msg-row")).to_have_count(1)
    with c.case("R06", "导入校验仍在网络中时关闭弹窗 → 晚到的有效结果不触发清空或发送"):
        held = []
        pattern = "**/api/parse-import-text"
        callback = lambda route: held.append((route, route.fetch()))
        p.route(pattern, callback)
        click("#import-open")
        get("#import-paste-text").fill("我方\t甲\t乙\t" + MONEY)
        before = c.requests[sends], c.requests["POST", "/api/sessions/reset"]
        click('[onclick="submitPastedBatch()"]')
        for _ in range(60):
            if held:
                break
            p.wait_for_timeout(50)
        p.keyboard.press("Escape")
        assert held and held[0][1].ok
        held[0][0].fulfill(response=held[0][1])
        p.unroute(pattern, callback)
        expect(get("#send-hint")).to_contain_text("已取消导入")
        assert before == (c.requests[sends], c.requests["POST", "/api/sessions/reset"])
    with c.case("R07", "联网切换已落库但回执丢失 → 按服务端状态恢复，不重复变更"):
        click("#live-enter")
        expect(live("#live-lock")).to_have_text("仅对新消息生效")
        before = state(app)
        with dropping(c, "**/api/live/mode", after=True) as codes:
            live("#live-mode-spot_bond").click()
            expect(live("#live-mode-spot_bond")).to_have_attribute("aria-pressed", "true", timeout=12000)
            assert codes == [200]
        assert state(app)["version"] == before["version"] + 1
        assert c.requests["POST", "/api/live/mode"] == 1
        live("#live-exit").click()
    with c.case("R08", "模拟领取后进程中断 → 仅回查原任务 → 取消、断线重查、确认解除等待 → 未产生业务轮次"):
        # 只在本轮空库注入一次“已领取、无回执”的持久状态，禁止在真实登记库上使用。
        obj = event("interrupted", SPOT)
        obj["message"].append({"type": "file", "data": {"file": FILE_ID}})
        ack = invoke(app, obj)
        assert ack["http"] == 424
        path = next((app.directory / "live").glob("*/registration.sqlite3"))
        assert path.resolve().is_relative_to(app.runtime.resolve())
        with c.allow("offline"):
            app.stop(app.receiver)
            db = sqlite3.connect(path)
            with db:
                count = db.execute(
                    "UPDATE live_message SET status='running',stage='session' "
                    "WHERE id=? AND status='waiting_file'",
                    (ack["id"],),
                ).rowcount
                assert count == 1
            db.close()
            app.receiver = app.start("msg_receiver_service")
            app.ready()
            expect(get("#mq-ws-pill")).to_have_class(re.compile("connected"), timeout=16000)
        click("#live-enter")
        resolve = live("#live-resolve")
        expect(resolve).to_be_visible(timeout=12000)
        expect(live("#live-mode-money_market")).to_be_disabled()
        c.confirm = False
        resolve.click()
        assert c.requests["POST", "/api/live/resolve"] == 0
        c.confirm = True
        with dropping(c, "**/api/live/resolve"):
            resolve.click()
            expect(live("#live-recheck")).to_be_visible()
        c.shot("R08-unknown")
        live("#live-recheck").click()
        expect(resolve).to_be_visible()
        resolve.click()
        expect(live("#live-progress-title")).to_have_text("处理失败", timeout=10000)
        expect(live("#live-mode-money_market")).to_be_enabled()
        recovered = wait_record(app, ack, "failed")
        assert recovered["error"] == "NO_RESULT_AFTER_REVIEW" and recovered["turn"] is None
        c.shot("R08-reviewed")
        live("#live-exit").click()
    with c.case("R09", "只读席位进入联网 → 历史可见、三种模式禁用 → 未配置来源显示明确原因"):
        (viewer_port,) = free_ports(0)
        viewer = app.start(
            "msg_tester_web",
            log_suffix="-viewer",
            extra={
                "MSG_TESTER_PORT": str(viewer_port),
                "MSG_TESTER_LIVE_VIEW_IPS": "127.0.0.1",
                "MSG_TESTER_LIVE_CONTROL_IPS": "",
            },
        )
        try:
            for _ in range(100):
                try:
                    if http(viewer_port, "/api/live/state")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            p.goto(f"http://127.0.0.1:{viewer_port}/#live")
            expect(live("#live-lock")).to_have_text("仅查看")
            expect(live("#chat-list .msg-row")).to_have_count(1)
            for mode in ("money_market", "spot_bond", "es_fuzzy"):
                expect(live("#live-mode-" + mode)).to_be_disabled()
            c.shot("R09-view-only")
            p.goto("about:blank")
        finally:
            app.stop(viewer)
        app.env.update(MSG_TESTER_LIVE_COLLECTORS="", MSG_TESTER_QTRADE_SECRETS_JSON="")
        # 清空来源时另建全新测试目录，不丢弃前一通道的历史。
        app.env["MSG_TESTER_DATA_DIR"] = str(app.runtime / "local-only")
        app.stop(app.receiver)
        app.receiver = app.start("msg_receiver_service")
        for _ in range(120):
            try:
                if http(app.web, "/api/health")[1]["receiver_http"] == 200:
                    break
            except OSError:
                pass
            time.sleep(0.1)
        with c.allow(503):
            c.ready()
            click("#live-enter")
            expect(live("#live-warning")).to_contain_text("未配置联网测试")
            c.shot("R09-local-only")
            live("#live-exit").click()
        c.send(SPOT)
