"""Dify 工作流单流程标准库 HTTP 客户端（DifyFlowClient / FlowRawResult）。"""
from __future__ import annotations

import dataclasses
import json
import os
import socket
import ssl
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

from ..errors import UpstreamPermanentError, UpstreamTransientError


@dataclasses.dataclass
class FlowRawResult:
    text: str
    run_id: str | None = None
    http_status: int = 200
    elapsed_ms: float = 0.0


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, UpstreamTransientError):
        return True
    if isinstance(exc, UpstreamPermanentError):
        return False
    if isinstance(exc, (TimeoutError, socket.timeout, ConnectionError)):
        return True
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in (408, 425, 429, 500, 502, 503, 504)
    if isinstance(exc, urllib.error.URLError):
        return True
    return False


class DifyFlowClient:
    """调用 Dify `/workflows/run`（blocking 模式）及 `/files/upload` 的零第三方依赖客户端。"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        user: str = 'huaxia-msg-parser',
        ca_file: str | None = None,
    ) -> None:
        self.base_url = str(base_url or '').rstrip('/')
        if self.base_url and not self.base_url.endswith('/v1'):
            self.base_url = self.base_url + '/v1'
        self.api_key = str(api_key or '').strip()
        self.user = user
        eff_ca = (ca_file if ca_file is not None else os.environ.get('HTTP_CA_FILE') or '').strip() or None
        handlers: list[Any] = [urllib.request.ProxyHandler({})]
        if eff_ca:
            ctx = ssl.create_default_context(cafile=eff_ca)
            handlers.append(urllib.request.HTTPSHandler(context=ctx))
        self._opener = urllib.request.build_opener(*handlers)

    def upload_image(self, raw: bytes, sha256: str, *, mime_type: str = 'image/png', timeout_s: float = 60.0) -> dict[str, Any]:
        boundary = f'----HuaxiaBoundary{uuid.uuid4().hex}'
        low_mime = str(mime_type or 'image/png').lower()
        if 'jpeg' in low_mime or 'jpg' in low_mime:
            ext = 'jpg'
        elif 'webp' in low_mime:
            ext = 'webp'
        else:
            ext = 'png'
        parts: list[bytes] = [
            f'--{boundary}\r\nContent-Disposition: form-data; name="user"\r\n\r\n{self.user}\r\n'.encode('utf-8'),
            (
                f'--{boundary}\r\n'
                f'Content-Disposition: form-data; name="file"; filename="{sha256[:16]}.{ext}"\r\n'
                f'Content-Type: {mime_type}\r\n\r\n'
            ).encode('utf-8')
            + raw
            + f'\r\n--{boundary}--\r\n'.encode('utf-8'),
        ]
        body = b''.join(parts)
        req = urllib.request.Request(
            f'{self.base_url}/files/upload',
            data=body,
            method='POST',
            headers={
                'Authorization': f'Bearer {self.api_key}',
                'Content-Type': f'multipart/form-data; boundary={boundary}',
            },
        )
        try:
            with self._opener.open(req, timeout=timeout_s) as resp:
                return json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as exc:
            msg = exc.read().decode('utf-8', 'replace')[:300]
            if exc.code in (408, 429, 500, 502, 503, 504):
                raise UpstreamTransientError('UPSTREAM_TRANSIENT', exc.code, msg) from exc
            raise UpstreamPermanentError('UPSTREAM_PERMANENT', exc.code, msg) from exc
        except (TimeoutError, socket.timeout) as exc:
            raise TimeoutError(str(exc)) from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, (TimeoutError, socket.timeout)):
                raise TimeoutError(str(exc.reason)) from exc
            raise UpstreamTransientError('UPSTREAM_TRANSIENT', 503, str(exc)) from exc

    def run(
        self,
        inputs: dict[str, Any],
        *,
        timeout_s: float | None = 180.0,
        files: list[dict[str, Any]] | None = None,
    ) -> FlowRawResult:
        t0 = time.perf_counter()
        payload: dict[str, Any] = {
            'inputs': dict(inputs or {}),
            'response_mode': 'blocking',
            'user': self.user,
        }
        if files:
            payload['files'] = list(files)
        raw_body = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        req = urllib.request.Request(
            f'{self.base_url}/workflows/run',
            data=raw_body,
            method='POST',
            headers={
                'Authorization': f'Bearer {self.api_key}',
                'Content-Type': 'application/json; charset=utf-8',
            },
        )
        try:
            with self._opener.open(req, timeout=timeout_s or 180.0) as resp:
                status_code = int(getattr(resp, 'status', 200))
                doc = json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode('utf-8', 'replace')[:400]
            if exc.code in (408, 425, 429, 500, 502, 503, 504):
                raise UpstreamTransientError('UPSTREAM_TRANSIENT', exc.code, detail) from exc
            raise UpstreamPermanentError('UPSTREAM_PERMANENT', exc.code, detail) from exc
        except (TimeoutError, socket.timeout) as exc:
            raise TimeoutError(str(exc)) from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, (TimeoutError, socket.timeout)):
                raise TimeoutError(str(exc.reason)) from exc
            raise UpstreamTransientError('UPSTREAM_TRANSIENT', 503, str(exc)) from exc

        data = doc.get('data') if isinstance(doc.get('data'), dict) else doc
        wf_status = str(data.get('status') or 'succeeded').lower()
        run_id = str(doc.get('workflow_run_id') or data.get('id') or '') or None
        if wf_status not in ('succeeded', 'completed', 'ok'):
            err_msg = str(data.get('error') or f'workflow status={wf_status}')
            low_err = err_msg.lower()
            if any(k in low_err for k in ('timeout', 'busy', 'rate', '429', '500', '503', '502', '504', 'operation not permitted')):
                raise UpstreamTransientError('UPSTREAM_TRANSIENT', 503, err_msg)
            raise UpstreamPermanentError('WORKFLOW_FAILED', 502, err_msg)

        outputs = data.get('outputs') if isinstance(data.get('outputs'), dict) else {}
        text_val: Any = None
        for k in ('result_json', 'text', 'output', 'json'):
            if k in outputs and outputs[k] is not None:
                text_val = outputs[k]
                break
        if text_val is None and outputs:
            text_val = next(iter(outputs.values()))
        if isinstance(text_val, (dict, list)):
            text_str = json.dumps(text_val, ensure_ascii=False)
        else:
            text_str = str(text_val or '')

        return FlowRawResult(
            text=text_str,
            run_id=run_id,
            http_status=status_code,
            elapsed_ms=(time.perf_counter() - t0) * 1000.0,
        )
