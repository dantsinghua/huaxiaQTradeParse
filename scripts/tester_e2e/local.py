"""本地现券、资金、导入、工作流、异常恢复。每个判断均取实际 DOM 或 HTTP 结果。"""

import io
import json
import re
from urllib.parse import quote

from openpyxl import Workbook, load_workbook
from playwright.sync_api import expect

from .sandbox import http
from .uploader import MONEY, SPOT

PEER = "联测乙"
A = "联测甲"
ALTERNATING = [
    ["我方", A, PEER, MONEY],
    ["我方", A, "联测丙", "我方出14D 3000万 1.7%"],
    ["对方", A, PEER, "利率可以"],
]


def paste(rows):
    return "\n".join("\t".join(row) for row in rows)


def file_bytes(rows):
    b = Workbook()
    b.active.append(["消息角色", "我方", "对方", "消息内容"])
    for row in rows:
        b.active.append(row)
    out = io.BytesIO()
    b.save(out)
    return out.getvalue()


def idle(c, timeout=30000):
    expect(c.get("#playback-bar")).to_be_hidden(timeout=timeout)
    expect(c.get("#btn-primary-send")).to_be_enabled(timeout=timeout)
    expect(c.get("#btn-parse-check")).to_be_hidden()


def upload(c, name, content, *, reset=False):
    c.click("#import-open")
    c.get("#import-reset-chk").set_checked(reset)
    c.get("#import-file").set_input_files(
        {"name": name, "mimeType": "application/octet-stream", "buffer": content}
    )
    c.click('[onclick="uploadTemplateFile()"]')


def history(app, domain, sid):
    return http(app.web, "/api/sessions/" + domain + "/" + quote(sid, safe=""))[1]["turns"]


def parties(c, name=A, peer=PEER, sid=None):
    c.get("#our-party").fill(name)
    c.get("#peer-party").fill(peer)
    c.get("#peer-party").press("Tab")
    if sid:
        c.get("#session-id").fill(sid)
        c.get("#session-id").press("Tab")
    c.p.wait_for_function(
        '() => loadedSessionKey === currentDomain + "::" + document.querySelector("#session-id").value'
    )


def reset(c):
    c.click("#btn-reset")
    expect(c.get("#btn-reset")).to_be_enabled()
    expect(c.get("#chat-list .msg-row")).to_have_count(0)


def inspect_layout(c):
    assert c.p.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
    for selector in ("#live-enter", "#tab-money", "#tab-spot", "#tab-es", ".batch-link", "#btn-primary-send"):
        box = c.get(selector).bounding_box()
        assert (
            box
            and box["width"] > 0
            and box["x"] >= -1
            and box["x"] + box["width"] <= c.p.viewport_size["width"] + 1
        )


def run(c, app):
    p, get, click = c.p, c.get, c.click
    with c.case("L01", "打开首页 → 检查在线、空历史、默认业务、测试消息流"):
        c.ready()
        expect(get("#tab-spot")).to_have_attribute("aria-pressed", "true")
        expect(get("#chat-list .empty-state")).to_be_visible()
        expect(get("#mq-ws-pill")).to_have_class(re.compile("connected"))
        inspect_layout(c)
        c.shot("L01-home")
    with c.case("L02", "修改双方 → 自定义会话 ID → 本方发出现券 → 自动换向 → 对方 Ctrl+Enter → 点回首条"):
        parties(c, sid="local+=现券/01")
        get("#auto-flip-role").check()
        c.send(SPOT, role="our")
        expect(get("#res-bid-price")).to_contain_text("1.85")
        expect(get("#res-bid-vol")).to_contain_text("3000")
        expect(get("#res-bond-name")).to_contain_text("240011")
        expect(get("#radio-peer")).to_have_class(re.compile("active"))
        c.send("240012.IB ofr 1.92 2000万", shortcut=True)
        expect(get("#chat-list .received")).to_have_count(1)
        get("#chat-list .msg-row").first.click()
        expect(get("#res-bond-name")).to_contain_text("240011")
        assert len(history(app, "spot_bond", "local+=现券/01")) == 2
        c.shot("L02-spot")
    with c.case("L03", "现券流水 → 本条、询价、成交、批量报价、消息流 → 选择最早记录、刷新、复制"):
        for tab in ("current", "inquiry", "deal", "batch_quote"):
            click("#rp-" + tab)
            expect(get("#rp-" + tab)).to_have_class(re.compile("active"))
            if tab != "current":
                expect(get("#delivery-summary")).to_contain_text(tab)
            assert isinstance(json.loads(get("#delivery-json").text_content()), list)
        click("#rp-mq_ws")
        rows = get("#spot-mq-stream-list .mq-stream-row")
        expect(rows.first).to_be_visible()
        assert rows.count() >= 2
        assert get("#spot-mq-stream-list").evaluate("e=>e.clientHeight>0")
        times = [int(t.split("=")[-1]) for t in get(".mq-stream-row > span:nth-child(2)").all_text_contents()]
        assert times == sorted(times)
        rows.first.click()
        expect(rows.first).to_have_attribute("aria-pressed", "true")
        initial = get("#delivery-json").text_content()
        with p.expect_response("**/api/mock-downstream/records"):
            click('[onclick="refreshDeliveries(true)"]')
        expect(get("#delivery-summary")).to_contain_text("WebSocket")
        expect(rows.first).to_have_attribute("aria-pressed", "true")
        assert get("#delivery-json").text_content() == initial
        p.context.grant_permissions(["clipboard-read", "clipboard-write"], origin=c.root)
        c.copy("spot", "delivery-json")
        c.shot("L03-ordered-output")
        click("#rp-current")
    with c.case("L04", "现券留草稿 → 资金发送 → 取消自动换向 → 询价详情与宽表 → 返回现券"):
        get("#msg-input").fill("未发出的现券草稿")
        click("#tab-money")
        expect(get("#msg-input")).to_have_value("")
        parties(c)
        get("#auto-flip-role").uncheck()
        c.send(MONEY, role="our", shortcut=True)
        expect(get("#radio-our")).to_have_class(re.compile("active"))
        expect(get("#mm-rate")).to_have_text("1.65%")
        expect(get("#mm-amount")).to_contain_text("5000")
        expect(get("#mm-tenor")).to_contain_text("7D")
        expect(get("#mm-repo-dir")).to_contain_text("正回购")
        get("#mm-inquiries-tbody button").first.click()
        expect(get("#mm-inquiries-tbody .focused")).to_have_count(1)
        click("#btn-focus-all-money")
        expect(get("#mm-inquiries-tbody .focused")).to_have_count(0)
        for button in get(".money-result .money-jumps button").all():
            button.click()
        expect(get(".money-result .money-table tbody tr").first).to_be_visible()
        c.copy("mm", "mm-raw-json")
        c.shot("L04-money")
        click("#tab-spot")
        expect(get("#msg-input")).to_have_value("未发出的现券草稿")
        expect(get("#chat-list .msg-row")).to_have_count(2)
        get("#msg-input").fill("")
    with c.case("L05", "清空会话 → 清空手填 ID 自动恢复 → 切回资金确认原会话仍在"):
        reset(c)
        expect(get("#res-inquiry-id")).to_have_text("—")
        assert history(app, "spot_bond", "local+=现券/01") == []
        get("#session-id").fill("")
        get("#session-id").press("Tab")
        expect(get("#session-id")).to_have_value(A + "-" + PEER)
        click("#tab-money")
        expect(get("#chat-list .msg-row")).to_have_count(1)
    with c.case("L06", "批量导入弹窗 → 勾选清空 → 粘贴交错 A/B/A → 回看 A 全部轮次及 B"):
        click("#import-open")
        get("#import-reset-chk").check()
        get("#import-paste-text").fill(paste(ALTERNATING))
        click('[onclick="submitPastedBatch()"]')
        expect(get("#import-modal")).to_be_hidden()
        idle(c)
        expect(get("#chat-list .msg-row")).to_have_count(2)
        expect(get("#chat-list .received")).to_have_count(1)
        expect(get("#mm-rate")).to_have_text("1.65%")
        expect(get("#mm-amount")).to_contain_text("5000")
        turns = history(app, "money_market", A + "-" + PEER)
        assert [t["turn_no"] for t in turns] == [1, 2]
        assert len(history(app, "money_market", A + "-联测丙")) == 1
        c.shot("L06-interleaved")
    with c.case("L07", "下载顶栏 Excel 与导入弹窗 CSV、Excel → 检查文件可读 → 上传自建 XLSX、CSV、TSV、TXT"):
        for i, ext in enumerate(("xlsx", "csv", "xlsx")):
            if i == 1:
                click("#import-open")
            with p.expect_download() as info:
                click("#chat-template" if not i else '#import-modal a[href="/api/template.' + ext + '"]')
            path = c.out / ("template-" + str(i) + "." + ext)
            info.value.save_as(path)
            assert path.stat().st_size > 40
            if ext == "xlsx":
                wb = load_workbook(path, read_only=True)
                assert wb.active.max_column in (None, 4)
                wb.close()
            else:
                assert path.read_text(encoding="utf-8-sig").splitlines()[0].count(",") == 3
        p.keyboard.press("Escape")
        for i, ext in enumerate(("xlsx", "csv", "tsv", "txt")):
            rows = [["我方", "导入甲", "导入乙", "我方借14D 3800万 1.53%"]]
            text = paste(rows)
            buf = (
                file_bytes(rows)
                if not i
                else (text.replace("\t", ",").encode("gb18030") if ext == "csv" else text.encode("utf8"))
            )
            upload(c, "合成." + ext, buf, reset=not i)
            expect(get("#import-modal")).to_be_hidden()
            idle(c)
            expect(get("#chat-list .msg-row")).to_have_count(i + 1)
        expect(get("#mm-amount")).to_contain_text("3800")
        c.shot("L07-files")
    with c.case("L08", "上传损坏 Excel 和空列文本 → 验证提示与原会话未变 → 关闭弹窗"):
        count = c.requests["POST", "/api/messages/parse"]
        with c.allow(422):
            before = len(c.dialogs)
            upload(c, "broken.xlsx", b"broken-file")
            p.wait_for_function("!isBusy")
            assert len(c.dialogs) == before + 1
            expect(get("#import-modal")).to_be_visible()
            get("#import-paste-text").fill("格式错误")
            click('[onclick="submitPastedBatch()"]')
            p.wait_for_function("!isBusy")
            assert len(c.dialogs) == before + 2
        click("#import-modal .ghost-btn >> nth=0")
        assert c.requests["POST", "/api/messages/parse"] == count
        expect(get("#chat-list .msg-row")).to_have_count(4)
    with c.case("L09", "模拟一轮收发 → 暂停 → 调整间隔 → 继续 → 另一次停止 → 核对实际发送数"):
        before = c.requests["POST", "/api/messages/parse"]
        click("#btn-sim-round")
        expect(get("#playback-bar")).to_be_visible()
        get("#step-delay-select").select_option("1000")
        click("#btn-pause-play")
        expect(get("#btn-pause-play")).to_contain_text("继续")
        at_pause = c.requests["POST", "/api/messages/parse"]
        p.wait_for_timeout(1200)
        assert at_pause == c.requests["POST", "/api/messages/parse"]
        click("#btn-pause-play")
        idle(c)
        assert c.requests["POST", "/api/messages/parse"] == before + 2
        with p.expect_response("**/api/messages/parse?async=1"):
            click("#btn-sim-round")
        click('[onclick="stopPlayback()"]')
        idle(c)
        expect(get("#send-hint")).to_contain_text("已完成 1 条")
        assert c.requests["POST", "/api/messages/parse"] == before + 3
        reset(c)
    with c.case("L10", "现券和资金每个演示按钮分别执行 → 按程序核对发送次数及每条回执 → 重置") as item:
        steps = 0
        for dom, tab in [("spot_bond", "spot"), ("money_market", "money")]:
            click("#tab-" + tab)
            counts = p.evaluate(
                "dom => presetCatalog.filter(p=>p.domain===dom).slice(0,3).map(p=>p.messages.length)", dom
            )
            assert counts
            expect(get("#preset-strip button")).to_have_count(len(counts))
            for i, expected in enumerate(counts):
                before = c.requests["POST", "/api/messages/parse"]
                get("#preset-strip button").nth(i).click()
                idle(c, timeout=180000)
                assert c.requests["POST", "/api/messages/parse"] == before + expected
                expect(get("#send-hint")).to_contain_text(f"[{expected}/{expected}]")
                steps += expected
            reset(c)
        item["messages"] = steps
    with c.case("L11", "工作流配置 → 两域探测 → 无效配置拒绝 → 修改发送间隔和本地规则 → 再次打开回读"):
        with p.expect_response("**/api/workflows/config"):
            click('[onclick="openConfigModal()"]')
        expect(get("#cfg-global-mode")).to_have_value("auto")
        for domain in ("spot_bond", "money_market"):
            with p.expect_response("**/api/workflows/probe") as response:
                click(f"button[onclick*=\"probeWorkflow('{domain}')\"]")
            assert response.value.ok
            expect(get("#cfg-probe-output")).to_contain_text("✅")
        get("#cfg-step-delay").fill("10001")
        click('[onclick="saveWorkflowsConfig()"]')
        expect(get("#cfg-probe-output")).to_contain_text("10000")
        get("#cfg-step-delay").fill("6800")
        get("#cfg-spot-dsl").fill("dify/nonexistent-e2e.yml")
        with c.allow(422, 400):
            click('[onclick="saveWorkflowsConfig()"]')
            expect(get("#cfg-probe-output")).to_contain_text("保存失败")
        assert http(app.web, "/api/health")[1]["tester_config"]["demo_step_delay_ms"] == 120
        get("#cfg-spot-dsl").fill("dify/huaxia-spot-bond-context.yml")
        for selector in ("#cfg-global-mode", "#cfg-spot-mode", "#cfg-money-mode"):
            get(selector).select_option("dsl")
        get("#cfg-persist-env").check()
        click('[onclick="saveWorkflowsConfig()"]')
        expect(get("#cfg-probe-output")).to_contain_text("已热更新")
        expect(get("#config-modal")).to_be_hidden()
        with p.expect_response("**/api/workflows/config"):
            click('[onclick="openConfigModal()"]')
        expect(get("#cfg-step-delay")).to_have_value("6800")
        expect(get("#cfg-global-mode")).to_have_value("dsl")
        c.shot("L11-workflows")
        get("#cfg-step-delay").fill("120")
        click('[onclick="saveWorkflowsConfig()"]')
        expect(get("#config-modal")).to_be_hidden()
        assert (app.directory / "tester.env").exists()
    with c.case("L12", "窄屏 390 / 768 与桌面 1280 → 校验导航和发送按钮 → 本地资金再发"):
        parties(c)
        c.send(MONEY, role="our")
        for width, height in ((390, 844), (768, 1024), (1280, 720)):
            p.set_viewport_size({"width": width, "height": height})
            inspect_layout(c)
            c.shot("L12-" + str(width))
        p.set_viewport_size({"width": 1440, "height": 900})
