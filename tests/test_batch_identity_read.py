"""五列导入必须先拿到测试身份，短暂的只读超时不能重发整份上传。"""
import http.client
import http.server
import io
import threading
import urllib.error
from unittest.mock import Mock

import openpyxl
import pytest

from huaxia.msg_tester_web import make_tester_handler


def _import_once(domain, replies):
    calls = []

    class Gateway:
        timeout = 900
        private_test_backend = True
        supports_replay = True

        def call(self, method, path, *, timeout):
            calls.append((method, path, timeout))
            answer = replies[len(calls) - 1]
            if isinstance(answer, Exception):
                raise answer
            return answer

    workbook = openpyxl.Workbook()
    workbook.active.append(["发送方", "接收方", "序号", "发送时间", "消息内容"])
    workbook.active.append(["交易员A", "对方B", 1, "2026-10-21 10:42:33", "早上好"])
    body = io.BytesIO()
    workbook.save(body)
    workbook.close()
    batch = Mock()
    batch.load.return_value = {"total": 1}
    handler = make_tester_handler(Gateway(), None, {}, preset_catalog=[],
                                  batch_service=batch, money_batch_service=batch)
    with http.server.HTTPServer(("127.0.0.1", 0), handler) as server:
        server.timeout = 6
        thread = threading.Thread(target=server.handle_request, daemon=True)
        thread.start()
        conn = http.client.HTTPConnection(*server.server_address, timeout=6)
        try:
            conn.request("POST", f"/api/batch/{domain}import?filename=roles.xlsx", body.getvalue(),
                         {"Content-Type": "application/octet-stream", "Connection": "close"})
            response = conn.getresponse()
            response.read()
        finally:
            conn.close()
            thread.join(timeout=6)
    assert all(method == "GET" and path == "/v1/identity/config" and 0 < t <= 3 for method, path, t in calls)
    return response.status, len(calls), batch.load.call_count


_IDENTITY = (200, {"canonical_name": "测试机构", "org_aliases": [], "own_traders": []})


@pytest.mark.parametrize("domain", ["", "money/"])
@pytest.mark.parametrize("error", [TimeoutError(), urllib.error.URLError(TimeoutError()), ConnectionResetError()])
def test_private_identity_retry_does_not_duplicate_upload(domain, error):
    assert _import_once(domain, [error, _IDENTITY]) == (200, 2, 1)


@pytest.mark.parametrize("domain", ["", "money/"])
def test_persistent_timeout_stops_import_with_no_user_guess(domain):
    assert _import_once(domain, [TimeoutError(), TimeoutError(), _IDENTITY]) == (503, 2, 0)


@pytest.mark.parametrize("rejected", [(200, {}), (401, {}), (503, {}), ValueError(), ConnectionRefusedError()])
def test_other_identity_failures_do_not_trigger_a_second_attempt(rejected):
    assert _import_once("", [rejected, _IDENTITY]) == (503, 1, 0)
