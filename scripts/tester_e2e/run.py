"""从仓库根目录 python -m scripts.tester_e2e.run --out <独立输出目录>。"""

from __future__ import annotations

import argparse
import json
import sys
import traceback
from importlib import import_module
from pathlib import Path

from playwright.sync_api import Error as BrowserError

from .browser import browser
from .checks import Checks
from .sandbox import sandbox


def run_suite(client, name, out):
    if name == "static_ui":
        from .static_ui import run_isolated

        return run_isolated(client, out)
    with sandbox(out) as app:
        ctx = client.new_context(viewport={"width": 1440, "height": 900}, locale="zh-CN", accept_downloads=True)
        try:
            page = ctx.new_page()
            module = import_module("." + name, package=__package__)
            if name == "batch":
                try:
                    passed = module.run(page, app.url, out)
                    print("batch", len(passed), "passed", flush=True)
                except Exception as exc:
                    frames = [
                        f.lineno
                        for f in traceback.extract_tb(exc.__traceback__)
                        if f.filename.endswith("batch.py")
                    ]
                    print("batch", type(exc).__name__, frames, flush=True)
                    raise
                return
            c = Checks(page, app.url, out)
            try:
                module.run(c, app)
                if c.errors:
                    raise AssertionError("BROWSER_DIAGNOSTIC")
            except Exception as exc:
                # 只为合成场景保留失败页。预置演示和用户语料不得进入截图或异常堆栈。
                if c.active not in ("L09", "L10") and name != "es":
                    try:
                        c.shot(c.active + "-failure")
                    except (BrowserError, OSError) as shot_error:
                        c.log("capture-error", name=type(shot_error).__name__)
                frames = [
                    (Path(f.filename).name, f.lineno)
                    for f in traceback.extract_tb(exc.__traceback__)
                    if "tester_e2e" in f.filename
                ]
                print(name, type(exc).__name__, frames[-4:], flush=True)
                raise
            finally:
                c.write()
        finally:
            ctx.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--suite",
        nargs="+",
        choices=["local", "money", "session_sync", "live", "spot_bond_info", "es", "recovery", "batch", "static_ui"],
        default=["local", "money", "session_sync", "live", "spot_bond_info", "es", "recovery", "batch", "static_ui"],
    )
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    outcomes = {}
    with browser() as client:
        version = client.version
        for name in args.suite:
            try:
                run_suite(client, name, args.out / name)
            except Exception as exc:  # noqa: BLE001 - 独立套件失败仍要保留证据并继续其他入口。
                outcomes[name] = type(exc).__name__
                print("failed", name, type(exc).__name__, flush=True)
            else:
                outcomes[name] = "passed"
            (args.out / "summary.json").write_text(
                json.dumps(
                    {
                        "browser": version,
                        "platform": sys.platform,
                        "suites": outcomes,
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
    return int(any(o != "passed" for o in outcomes.values()))


if __name__ == "__main__":
    raise SystemExit(main())
