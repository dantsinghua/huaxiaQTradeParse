"""启动全新无头浏览器，保留系统浏览器和用户配置。"""

import os
from contextlib import contextmanager

from playwright.sync_api import sync_playwright


@contextmanager
def browser():
    with sync_playwright() as pw:
        options = (
            {"channel": "msedge"}
            if os.name == "nt"
            else {"executable_path": os.environ.get("HUAXIA_TEST_CHROMIUM") or None}
        )
        client = pw.chromium.launch(headless=True, **options)
        try:
            yield client
        finally:
            client.close()
