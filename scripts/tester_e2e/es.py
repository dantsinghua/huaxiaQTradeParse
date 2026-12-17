"""用独立测试实体库验证筛选、配置、同步、模板和请求先后顺序。"""

import json
from io import BytesIO
from zipfile import ZipFile

from playwright.sync_api import expect

from .sandbox import http
from .uploader import QUERY

KINDS = [("bond", "bond"), ("institution", "org"), ("plan", "plan"), ("product", "prod")]


def run(c, app):
    p, get, click = c.p, c.get, c.click
    area = "#es-workspace "
    data = app.runtime / "master"
    data.mkdir()
    url = "**/api/es/fuzzy-match"
    raw = get("#es-raw-json")
    toast = get("#es-sync-toast")

    def status():
        code, obj, _ = http(app.web, "/api/es/status?preview=20")
        assert code == 200
        return obj

    def result():
        expect(get("#btn-es-run")).to_be_enabled()
        return json.loads(raw.text_content())

    def action(do):
        with p.expect_response(url) as info:
            do()
        answer = info.value.json()
        assert info.value.ok
        assert result() == answer
        return answer

    def config():
        with p.expect_response("**/api/es/config") as res:
            click('[onclick="saveEsConnectionConfig()"]')
        return res.value

    with c.case("E01", "打开模糊匹配 → 默认查询 → 四类目录、条数及示例 TXT 下载") as item:
        c.ready()
        action(lambda: click("#tab-es"))
        expect(get("#import-open")).to_be_hidden()
        expect(get("#chat-template")).to_be_hidden()
        index = status()
        item["counts"] = index["counts_by_type"]
        for key, token in KINDS:
            assert index["counts_by_type"][key] > 0
            expect(get("#es-cnt-" + key)).to_have_text(str(index["counts_by_type"][key]))
            click("#es-card-" + key)
            expect(get("#es-tab-catalog")).to_have_class("route-tab active")
            assert get("#es-catalog-preview-tbody tr").count() == len(index["previews"][key])
            with p.expect_download() as dl:
                click('a[href="/api/es/sample/' + token + '"]')
            name = dl.value.suggested_filename
            assert name.startswith("hx_yingmi_" + token + "_") and name.endswith(".txt")
            dl.value.save_as(data / name)
            assert (data / name).stat().st_size > 1
        click("#es-tab-json")
    with c.case("E02", "逐一点击五个预设 → 清空 → Ctrl+Enter 检索已登记代码 → JSON 复制"):
        samples = get("#es-preset-strip button")
        assert samples.count() == 5
        for btn in samples.all():
            assert action(btn.click)["matches"]
        click('[onclick="clearEsQuery()"]')
        expect(get("#es-query-input")).to_have_value("")
        assert result() == {} and get("#es-matches-tbody tr").count() == 0
        get("#es-query-input").fill(QUERY)
        answer = action(lambda: get("#es-query-input").press("Control+Enter"))
        assert {m["entity_type"] for m in answer["matches"]} == {"institution", "bond"}
        expect(get("#es-highlighted-text")).to_contain_text("110066.IB")
        expect(get("#es-matches-tbody tr")).to_have_count(2)
        p.context.grant_permissions(["clipboard-read", "clipboard-write"], origin=c.root)
        c.copy("es", "es-raw-json")
        c.shot("E02-matches")
    with c.case("E03", "债券、机构、计划、产品逐项切换、多选、全部、无命中、空输入"):
        selected = set()
        for kind in ("bond", "institution", "plan", "product", "institution", "ALL"):
            if kind == "ALL":
                selected.clear()
            else:
                selected.symmetric_difference_update({kind})
            answer = action(lambda kind=kind: click(f'.es-filter-chip[data-etype="{kind}"]'))
            assert set(answer["searched_types"]) == (selected or {k for k, _ in KINDS})
            assert all(m["entity_type"] in answer["searched_types"] for m in answer["matches"])
        get("#es-query-input").fill("zzunmatchedxyz123456zz")
        assert not action(lambda: click("#btn-es-run"))["matches"]
        expect(get("#es-matches-tbody")).to_contain_text("未命中")
        get("#es-query-input").fill("")
        click("#btn-es-run")
        assert result() == {}
    with c.case("E04", "延迟第一条真实响应 → 连续点击两项筛选 → 后到的旧响应不得覆盖新结果"):
        held = []

        def delay_one(route):
            if not held:
                held.append((route, route.fetch()))
            else:
                route.continue_()

        p.route(url, delay_one)
        get("#es-query-input").fill(QUERY)
        click('[data-etype="bond"]')
        for _ in range(80):
            if held:
                break
            p.wait_for_timeout(50)
        assert held
        try:
            expected = action(lambda: click('[data-etype="institution"]'))
            assert set(expected["searched_types"]) == {"bond", "institution"}
        finally:
            held[0][0].fulfill(response=held[0][1])
            p.unroute(url, delay_one)
        p.wait_for_timeout(180)
        assert result() == expected
        c.shot("E04-last-selection")
    with c.case("E05", "配置本次隔离同步目录、索引名与定时策略 → 无效策略拒绝 → 正确策略保存 → 立即抓取"):
        click('[onclick="toggleEsConfigPanel()"]')
        get("#es-cfg-dir").fill(str(data))
        get("#es-cfg-index").fill("huaxia_e2e_master")
        get("#es-cfg-schedule").fill("bad-schedule")
        with c.allow(422):
            assert config().status == 422
            expect(get("#es-cfg-msg")).to_contain_text("❌")
        assert status()["es_index"] == index["es_index"]
        get("#es-cfg-schedule").fill("23:59")
        get("#es-cfg-require-ok").uncheck()
        assert config().ok
        expect(get("#es-cfg-msg")).to_contain_text("已生效")
        assert status()["es_index"] == "huaxia_e2e_master"
        expect(get("#es-cfg-schedule")).to_have_value("23:59")
        c.shot("E05-settings")
        get("#es-cfg-schedule").fill("")
        assert config().ok
        with p.expect_response("**/api/es/sync") as response:
            click('[onclick="syncFromConfiguredDir()"]')
        assert response.value.ok and response.value.json()["files_synced"] == 4
        expect(toast).to_contain_text("已从目录同步")
        expect(get("#btn-es-run")).to_be_enabled()
        assert all(status()["counts_by_type"][key] > 0 for key, _ in KINDS)
    with c.case("E06", "选择多个 TXT → 上传 → 开启就绪文件要求 → 只传 .ok 提示、缺件拒绝 → 配对成功"):
        files = sorted(data.glob("*.txt"))
        field = get("#es-sync-files-input")
        field.set_input_files(files)
        click("#btn-es-upload")
        expect(toast).to_contain_text("上传同步完成")
        expect(toast).to_contain_text("4 类")
        get("#es-cfg-require-ok").check()
        assert config().ok
        assert status()["sync_scheduler"]["require_ok_file"]
        markers = []
        for f in files:
            marker = f.with_suffix(".ok")
            marker.touch()
            markers.append(marker)
        field.set_input_files(markers)
        click("#btn-es-upload")
        expect(toast).to_contain_text("仅选择了 .ok")
        with c.allow(422):
            field.set_input_files(files[0])
            click("#btn-es-upload")
            expect(toast).to_contain_text("同步失败")
        field.set_input_files([files[0], markers[0]])
        click("#btn-es-upload")
        expect(toast).to_contain_text("上传同步完成")
        expect(toast).to_contain_text("1 类")
        c.shot("E06-ready")
    with c.case("E07", "上传带四对 TXT 和 .ok 的 ZIP → 刷新页面核实配置和数据 → 验证窄屏滚动"):
        stream = BytesIO()
        with ZipFile(stream, "w") as archive:
            for f in files + markers:
                archive.write(f, f.name)
        field.set_input_files(
            {"name": "master.zip", "mimeType": "application/zip", "buffer": stream.getvalue()}
        )
        click("#btn-es-upload")
        expect(toast).to_contain_text("上传同步完成")
        expect(toast).to_contain_text("4 类")
        p.goto(app.url + "/#es")
        expect(get("#es-cfg-index")).to_have_value("huaxia_e2e_master")
        expect(get("#es-cfg-require-ok")).to_be_checked()
        expect(get("#es-latency-badge")).to_contain_text("ms")
        get("#es-query-input").fill(QUERY)
        assert len(action(lambda: click("#btn-es-run"))["matches"]) == 2
        p.set_viewport_size({"width": 390, "height": 844})
        assert get(area + "#btn-es-run").is_visible()
        assert p.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
        get("#btn-es-run").scroll_into_view_if_needed()
        c.shot("E07-mobile")
