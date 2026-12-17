"""限定本机测试工作流，验证手输和联网采集端均走 HTTP，凭据只在临时进程内使用。"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from uuid import UUID

from playwright.sync_api import expect

from .browser import browser
from .checks import Checks
from .dify_batch import PREFIXES, _settings
from .live import wait_record
from .local import history, parties
from .money import DIFFERENT, select
from .sandbox import http, sandbox
from .uploader import MONEY, SPOT, event, invoke


def configure(app, config):
    options = _settings(config)
    workflows = {}
    for domain, prefix in zip(("spot_bond", "money_market"), PREFIXES, strict=True):
        workflows[domain] = {
            "mode": "dify",
            "timeout": 210,
            "base_url": options[prefix + "DIFY_URL"],
            "api_key": Path(options[prefix + "KEY_FILE"]).read_text().strip(),
        }
    status, reply, _ = http(
        app.web,
        "/api/workflows/config",
        method="POST",
        headers={"Content-Type": "application/json"},
        body=json.dumps({"persist_env": False, "workflows": workflows}).encode(),
    )
    assert status == 200 and not (app.directory / "tester.env").exists()
    assert all(i["active_driver"] == "dify-http" for i in reply["receiver_workflows"]["workflows"].values())


def run(out, config):
    with sandbox(out) as app, browser() as client:
        configure(app, config)
        page = client.new_page(viewport={"width": 1440, "height": 960}, locale="zh-CN")
        c = Checks(page, app.url, out)
        with c.case("D01", "载入专用测试工作流 → 现券、资金分别探测并检查实际驱动") as result:
            c.ready()
            c.click('[onclick="openConfigModal()"]')
            expect(c.get("#cfg-spot-driver")).to_have_text("dify-http")
            expect(c.get("#cfg-money-driver")).to_have_text("dify-http")
            for domain in ("spot_bond", "money_market"):
                with page.expect_response("**/api/workflows/probe", timeout=25000) as response:
                    c.click(f"button[onclick*=\"probeWorkflow('{domain}')\"]")
                res = response.value.json()
                result[domain] = {
                    "http": response.value.status,
                    "connected": bool(res.get("ok")),
                    "name_matched": res.get("name_matched"),
                }
                assert res.get("ok") and res.get("dify_http_configured") and res.get("name_matched")
            page.keyboard.press("Escape")
        ids = set()
        for live in (False, True):
            view = c.get("#live-host") if live else page
            if live:
                c.click("#live-enter")
                expect(view.locator("#live-lock")).to_have_text("仅对新消息生效")
            for dom, ident, text, expected in (
                (
                    "money_market",
                    "D04" if live else "D02",
                    MONEY,
                    {"mm-tenor": "7D", "mm-rate": "1.65%", "mm-amount": "5000"},
                ),
                (
                    "spot_bond",
                    "D05" if live else "D03",
                    SPOT,
                    {"res-bond-name": "240011", "res-bid-price": "1.85%", "res-bid-vol": "3000"},
                ),
            ):
                with c.case(
                    ident, ("联网采集端 POST" if live else "本地手输") + " → " + dom + " → 核对真实运行号及字段"
                ) as item:
                    if live:
                        btn = view.locator("#live-mode-" + dom)
                        expect(btn).to_be_enabled()
                        if btn.get_attribute("aria-pressed") != "true":
                            btn.click()
                        expect(btn).to_have_attribute("aria-pressed", "true")
                        ack = invoke(app, event(ident, text))
                        assert ack["domain"] == dom
                        item["post_ms"] = ack["ms"]
                        answer = wait_record(app, ack, timeout=360)
                        turn = answer["turn"]
                        item["total_ms"] = answer["timings_ms"]["total"]
                        expect(view.locator("#live-selected")).to_contain_text(ident, timeout=15000)
                    else:
                        c.click("#tab-money" if dom == "money_market" else "#tab-spot")
                        parties(c, sid=ident)
                        c.get("#msg-input").fill(text)
                        then = time.monotonic()
                        c.click("#btn-primary-send")
                        expect(c.get("#btn-primary-send")).to_be_enabled(timeout=360000)
                        item["total_ms"] = round((time.monotonic() - then) * 1000, 1)
                        turns = history(app, dom, ident)
                        assert len(turns) == 1
                        turn = turns[0]
                    engine, _, rid = turn["execution_engine"].partition(":")
                    assert engine == "dify-http" and rid and str(UUID(rid)) == rid and rid not in ids
                    ids.add(rid)
                    item["run_id"] = rid
                    item["checks"] = {}
                    for field, value in expected.items():
                        cell = view.locator("#" + field)
                        expect(cell).to_be_visible(timeout=15000)
                        item["checks"][field] = value in cell.inner_text()
                        assert item["checks"][field]
                    c.shot(ident)
        with c.case("D06", "联网切回资金 → 专用采集进程另开会话 → 连发两笔 → 回看原笔价量及来源 JSON") as item:
            view = c.get("#live-host")
            mode = view.locator("#live-mode-money_market")
            expect(mode).to_be_enabled(timeout=25000)
            mode.click()
            expect(mode).to_have_attribute("aria-pressed", "true")
            snapshots = []
            item["runs"] = []
            for i, sample in enumerate(DIFFERENT[:2], 1):
                ack = invoke(app, event(f"real-{i}", sample.text, seq=i, peer="990005"))
                assert ack["accepted"] and ack["domain"] == "money_market"
                response = wait_record(app, ack, timeout=360)
                snapshots.append(response["turn"])
                engine, _, rid = response["turn"]["execution_engine"].partition(":")
                assert engine == "dify-http" and str(UUID(rid)) == rid and rid not in ids
                ids.add(rid)
                item["runs"].append({"post_ms": ack["ms"], "ms": response["timings_ms"]["total"], "run_id": rid})
            picker = view.locator("#live-conversation")
            picker.select_option(response["conversation_id"])
            expect(view.locator("#mm-inquiries-tbody tr")).to_have_count(2, timeout=15000)
            for i, snapshot in enumerate(snapshots):
                select(c, view, DIFFERENT[i], snapshot, screen="D06-" + str(i + 1))
            view.locator("#btn-focus-all-money").click()
            expect(view.locator("#mm-amount")).to_contain_text("6200")
        assert len(ids) == 6 and not c.errors
        page.close()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", required=True, type=Path)
    cli.add_argument("--config", required=True, type=Path)
    args = cli.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    run(args.out, args.config)
