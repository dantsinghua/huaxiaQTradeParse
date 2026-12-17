"""测试台边界回归，错误分类、日志脱敏、配置一致性和请求号。"""

import json
import threading
import unittest
from unittest.mock import Mock

from huaxia.msg_tester_web import MockDownstreamStore, make_tester_handler
from huaxia.msg_tester_web import TesterWebHTTPServer as WebServer
from scripts.tester_e2e.sandbox import http


class TesterHttpDiagnostics(unittest.TestCase):
    def setUp(self):
        self.gateway = Mock(base_url="http://127.0.0.1:1")
        handler = make_tester_handler(
            self.gateway, MockDownstreamStore(), {}, preset_catalog=[], web_config={"demo_step_delay_ms": 100}
        )
        service = WebServer(("127.0.0.1", 0), handler)
        self.addCleanup(service.server_close)
        listener = threading.Thread(target=service.serve_forever, args=(0.02,), daemon=True)
        listener.start()
        self.addCleanup(listener.join, 2)
        self.addCleanup(service.shutdown)
        self.port = service.server_port

    def send(self, path, body):
        return http(self.port, path, method="POST", body=body, headers={"Content-Type": "application/json"})

    def test_invalid_json_and_non_object_are_local_validation_errors(self):
        for path in ("/api/workflows/config", "/api/messages/parse", "/mock-downstream/v1/deal"):
            for raw in (b"not-json", b"[]", b"null"):
                with self.subTest(path=path), self.assertLogs("huaxia.tester.web"):
                    code, result, rid = self.send(path, raw)
                    self.assertEqual(code, 422)
                    self.assertIn(result["error"], ("INVALID_JSON", "JSON_OBJECT_REQUIRED"))
                    self.assertEqual(len(rid), 32)
        self.gateway.call.assert_not_called()

    def test_empty_history_is_distinct_from_missing_api(self):
        for missing, expected in [("SESSION_NOT_FOUND", 200), ("NOT_FOUND", 404)]:
            self.gateway.call.return_value = 404, {"error": missing}
            with self.assertLogs("huaxia.tester.web", level="INFO") as captured:
                status, data, rid = http(
                    self.port, "/api/sessions/money_market/PRIVATE_SESSION?x=PRIVATE_QUERY"
                )
            self.assertEqual(status, expected)
            if status == 200:
                self.assertEqual(data["turns"], [])
            self.assertEqual(len(captured.output), 1)
            self.assertIn(rid, captured.output[0])
            self.assertIn("sessions/history", captured.output[0])
            self.assertNotIn("PRIVATE", captured.output[0])

    def test_body_and_exception_values_stay_out_of_response_and_log(self):
        for exc, expected in ((ConnectionResetError, 503), (KeyError, 500)):
            self.gateway.call.side_effect = exc("PRIVATE_FIELD")
            for path in ("/api/es/config", "/api/collectors"):
                with self.assertLogs("huaxia.tester.web", level="INFO") as captured:
                    code, data, rid = (
                        self.send(path, b'{"api_key":"PRIVATE_TOKEN"}')
                        if path.endswith("config")
                        else http(self.port, path)
                    )
                self.assertEqual(code, expected)
                lines = " ".join(captured.output)
                self.assertNotIn("PRIVATE", lines + json.dumps(data))
                self.assertIn(exc.__name__, lines)
                self.assertIn(rid, lines)
                self.assertEqual(lines.count("status="), 1)

    def test_failed_save_does_not_change_demo_delay(self):
        self.gateway.call.return_value = 422, {"error": "DIFY_MODE_REQUIRES_URL_AND_KEY"}
        with self.assertLogs("huaxia.tester.web"):
            code, reply, _ = self.send("/api/workflows/config", b'{"demo_step_delay_ms":6500}')
        self.assertEqual(code, 422)
        self.assertEqual(reply["tester_web_config"]["demo_step_delay_ms"], 100)
        self.gateway.call.return_value = 200, {}
        _, reply, _ = self.send("/api/workflows/config", b'{"demo_step_delay_ms":6500}')
        self.assertEqual(reply["tester_web_config"]["demo_step_delay_ms"], 6500)
