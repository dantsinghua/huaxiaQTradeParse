"""在专属回环实例预置三笔可点击的资金询价，客户端和浏览器均不接触正式配置。"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from playwright.sync_api import expect

from .browser import browser
from .checks import Checks
from .live import wait_record
from .money import DIFFERENT, table
from .sandbox import sandbox
from .uploader import event, invoke


def seed(app):
    with browser() as client:
        page = client.new_page(viewport={"width": 1440, "height": 960}, locale="zh-CN")
        c = Checks(page, app.url, app.out)
        with c.case("P01", "打开资金页 → 依次输入三笔不同期限、方向和价量 → 查看三笔询价"):
            c.ready("#money")
            for row in DIFFERENT:
                c.send(row.text, role="our")
            expect(c.get("#mm-inquiries-tbody tr")).to_have_count(3)
            c.shot("P01-local")
        with c.case("P02", "独立调用进程经公开消息口发送三笔并重传首条 → 浏览器确认只出现三条"):
            events = [event(f"demo-{i}", row.text, seq=i) for i, row in enumerate(DIFFERENT, 1)]
            acks = [invoke(app, obj) for obj in events]
            assert all(ack["accepted"] and not ack["duplicate"] for ack in acks)
            assert invoke(app, events[0])["duplicate"]
            for ack in acks:
                wait_record(app, ack)
            c.click("#live-enter")
            view = page.locator("#live-host")
            expect(view.locator("#mm-inquiries-tbody tr")).to_have_count(3, timeout=15000)
            expect(view.locator("#chat-list .msg-row")).to_have_count(3)
            view.locator("#mm-inquiries-tbody tr").nth(1).click()
            assert table(view)[0]["我方报量"] == "6200"
            c.shot("P02-live")
        page.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--port", type=int, default=29182)
    parser.add_argument("--public-port", type=int, default=29181)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    with sandbox(args.out, web_port=args.port, public_port=args.public_port) as app:
        seed(app)
        print(app.url + "/#money", app.url + "/#live", flush=True)
        try:
            while app.receiver.poll() is None and app.server.poll() is None:
                time.sleep(1)
        except KeyboardInterrupt:
            return
        raise RuntimeError("PREVIEW_PROCESS_EXIT")


if __name__ == "__main__":
    main()
