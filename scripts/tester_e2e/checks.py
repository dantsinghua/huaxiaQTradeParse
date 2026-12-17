"""采集浏览器诊断。仅保留路由、请求号、耗时、状态和断言编号，不保存请求体。"""

import json
import re
import time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect


def route(url):
    path = urlsplit(url).path
    if path.startswith("/api/sessions/") and path != "/api/sessions/reset":
        return "/api/sessions/history"
    return re.sub(r"/[a-f0-9]{32}(?=/|$)", "/batch-id", path)


class Checks:
    def __init__(self, page, root, out):
        self.p, self.root, self.out = page, root, Path(out)
        self.out.mkdir(parents=True, exist_ok=True)
        self.items = []
        self.shots = []
        self.errors = []
        self.requests = Counter()
        self.network = []
        self.dialogs = []
        self.active = "init"
        self.expected = ()
        self.confirm = True
        page.set_default_timeout(12000)
        page.on("pageerror", lambda err: self.log("pageerror", name=err.name, failed=True))
        page.on("response", self.response)
        page.on("request", lambda r: self.requests.update([(r.method, route(r.url))]))
        page.on("requestfailed", self.failed_request)
        page.on("console", self.console)
        page.on("dialog", self.dialog)
        page.on("websocket", self.socket)

    def socket(self, ws):
        self.log("ws-open", path=route(ws.url))
        ws.on("socketerror", lambda _: self.log("ws-error", failed="offline" not in self.expected))
        ws.on("close", lambda: self.log("ws-close"))

    def dialog(self, d):
        self.dialogs.append(d.type)
        self.log("dialog", kind=d.type, accepted=self.confirm)
        d.accept() if self.confirm else d.dismiss()

    def log(self, event, *, failed=False, **values):
        item = dict(
            at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            case=self.active,
            event=event,
            **values,
        )
        if failed:
            self.errors.append(item)
        with (self.out / "browser.jsonl").open("a", encoding="utf-8") as f:
            print(json.dumps(item, ensure_ascii=False), file=f)

    def response(self, r):
        record = {
            "path": route(r.url),
            "method": r.request.method,
            "status": r.status,
            "request_id": r.headers.get("x-request-id", ""),
            "expected": r.status in self.expected,
        }
        self.network.append(record)
        self.log("response", failed=r.status >= 400 and not record["expected"], **record)

    def failed_request(self, r):
        aborted = (r.failure or "").endswith("ERR_ABORTED")
        # 下载接管导航和离开联网弹窗时取消旧轮询，均有对应的文件或页面断言。
        path = route(r.url)
        allowed = aborted and (
            path.endswith((".xlsx", ".csv")) or path.startswith(("/api/es/sample/", "/api/live/"))
        )
        self.log(
            "requestfailed", path=path, reason=r.failure, failed=not (allowed or "offline" in self.expected)
        )

    def console(self, c):
        if c.type not in ("warning", "error"):
            return
        source = c.location
        kind = "network" if c.text.startswith("Failed to load resource") else "script"
        expected = "offline" in self.expected or (
            kind == "network" and any(isinstance(n, int) for n in self.expected)
        )
        self.log(
            "console",
            level=c.type,
            kind=kind,
            path=route(source["url"]),
            line=source.get("lineNumber"),
            failed=c.type == "error" and not expected,
        )

    @contextmanager
    def allow(self, *codes):
        old, self.expected = self.expected, codes
        try:
            yield
        finally:
            self.expected = old

    @contextmanager
    def case(self, ident, steps):
        self.active = ident
        before = len(self.errors)
        then = time.monotonic()
        item = {"id": ident, "steps": steps}
        self.items.append(item)
        try:
            yield item
            if len(self.errors) != before:
                raise AssertionError("BROWSER_DIAGNOSTIC")
        except Exception as exc:
            item.update(status="failed", kind=type(exc).__name__)
            raise
        else:
            item.update(status="passed")
        finally:
            item["ms"] = round((time.monotonic() - then) * 1000)
            self.write()
            print(ident, item["status"], item["ms"], flush=True)

    def shot(self, name, *, target=None):
        path = self.out / (name + ".png")
        page = target or self.p
        # 默认目录的预置会话标题、输入示例、配置中的密钥不进入图片。
        masks = (
            []
            if page.locator("#live-host").count()
            else [
                page.locator(
                    "#preset-strip button:visible, #es-preset-strip button:visible, input[type=password]:visible"
                )
            ]
        )
        page.screenshot(path=path, animations="disabled", mask=masks, mask_color="#354158")
        if path.read_bytes()[:8] != b"\x89PNG\r\n\x1a\n":
            raise AssertionError("SCREENSHOT")
        self.shots.append(name)

    def write(self):
        record = {
            "cases": self.items,
            "screenshots": self.shots,
            "errors": self.errors,
            "http": dict(Counter(str(r["status"]) for r in self.network)),
        }
        (self.out / "cases.json").write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")

    def get(self, sel):
        return self.p.locator(sel)

    def click(self, sel):
        self.get(sel).click()

    def ready(self, suffix=""):
        self.p.goto(self.root + "/" + suffix)
        expect(self.get("#backend-status-text")).to_contain_text("在线")
        expect(self.get("#preset-strip button").first).to_be_attached()
        self.p.wait_for_function("() => !!loadedSessionKey || currentDomain === 'es_fuzzy' || !!pendingParse")

    def send(self, text, *, role=None, shortcut=False):
        if role:
            self.click("#radio-" + role)
        entry = self.get("#msg-input")
        entry.fill(text)
        count = self.get("#chat-list .msg-row").count()
        if shortcut:
            entry.press("Control+Enter")
        else:
            self.click("#btn-primary-send")
        expect(self.get("#btn-primary-send")).to_be_enabled(timeout=30000)
        expect(self.get("#chat-list .msg-row:not(.pending)")).to_have_count(count + 1)
        expect(self.get("#chat-list .msg-row.selected .msg-bubble")).to_contain_text(text.splitlines()[0])
        expect(entry).to_have_value("")

    def copy(self, key, source):
        btn = self.get("#btn-copy-" + key + "-json")
        btn.click()
        expect(btn).to_contain_text("已复制")
        # Windows 纯文本剪贴板会将 LF 规范化为 CRLF，业务内容必须逐字符一致。
        assert self.p.evaluate(
            r"""id => navigator.clipboard.readText().then(
            v => v.replace(/\r\n/g, '\n') === document.getElementById(id).textContent)""",
            source,
        )
