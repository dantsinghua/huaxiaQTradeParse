"""启动全新无头浏览器，保留系统浏览器和用户配置。"""

import os
from contextlib import contextmanager
from pathlib import Path

from playwright.sync_api import sync_playwright


def _resolve_linux_chromium(pw) -> str | None:
    env_bin = (os.environ.get("HUAXIA_TEST_CHROMIUM") or "").strip()
    if env_bin:
        return env_bin
    try:
        default_bin = pw.chromium.executable_path
        if default_bin and Path(default_bin).is_file():
            return None
    except Exception:
        pass
    cache = Path.home() / ".cache" / "ms-playwright"
    if cache.is_dir():
        for cand in sorted(
            cache.glob("chromium_headless_shell-*/chrome-headless-shell-*/chrome-headless-shell"),
            reverse=True,
        ):
            if cand.is_file() and os.access(cand, os.X_OK):
                return str(cand)
    return None


@contextmanager
def browser():
    with sync_playwright() as pw:
        options = (
            {"channel": "msedge"}
            if os.name == "nt"
            else {"executable_path": _resolve_linux_chromium(pw)}
        )
        client = pw.chromium.launch(headless=True, **options)
        try:
            yield client
        finally:
            client.close()
