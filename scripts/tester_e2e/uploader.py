"""本地合成采集端。由 sandbox 或 E2E 启动，通过 stdin 接收临时席位，真实 POST 到回环接收器。"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlencode

if __package__:
    from .sandbox import ACCOUNT, COLLECTOR, QTRADE, http
else:
    from sandbox import ACCOUNT, COLLECTOR, QTRADE, http

MONEY = "我方借7D 5000万，利率1.65%，押国债"
SPOT = "240011.IB bid 1.85 3000万"
QUERY = "中信证券 110066.IB"
ATTACHMENT = b"huaxia synthetic live upload\n"
FILE_ID = hashlib.sha256(ATTACHMENT).hexdigest()


def event(mid, text=MONEY, *, peer="990002", sent=True, seq=1, stamp=None, reply=None, group=None):
    parts = []
    if reply is not None:
        parts.append({"type": "reply", "data": {"id": reply}})
    if text:
        parts.append({"type": "text", "data": {"text": text}})
    obj = {
        "time": stamp if stamp is not None else time.time_ns() // 1_000_000,
        "self_id": ACCOUNT,
        "self_name": "联测本方",
        "post_type": "message_sent" if sent else "message",
        "message_type": "group" if group else "private",
        "user_id": ACCOUNT if sent else peer,
        "target_id": peer,
        "target_name": "联测对手",
        "sender": {"nickname": "联测本方" if sent else "联测对手"},
        "message_id": mid,
        "message_seq": seq,
        "message": parts,
    }
    if group:
        obj.update(group_id=group, group_name="联测群")
    return obj


def qt_event(mid, text=QUERY):
    return {
        "event": "message",
        "account_id": ACCOUNT,
        "channel": "qq",
        "seq": 1,
        "payload": {
            "id": mid,
            "ts": time.time_ns() // 1_000_000,
            "state": "DELIVERED",
            "dir": "in",
            "type": "text",
            "text": text,
            "session": {"kind": "private", "id": ACCOUNT + ":990003", "name": "联测机构"},
            "sender": {"id": "990003", "name": "联测来方"},
        },
    }


def post(port, key, obj, *, kind="onebot", parse=True, wrong_size=False):
    headers = {"Content-Type": "application/json"}
    route = "/v1/messages" if parse else "/v1/messages?parse=0"
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    if kind == "qtrade":
        now, nonce = str(int(time.time())), secrets.token_hex(12)
        canonical = "\n".join(("POST", route, "", hashlib.sha256(raw).hexdigest(), now, nonce))
        signature = hmac.new(key.encode(), canonical.encode(), hashlib.sha256).hexdigest()
        headers.update(
            {
                "X-QT-Webhook-AppId": QTRADE,
                "X-QT-Webhook-Timestamp": now,
                "X-QT-Webhook-Nonce": nonce,
                "X-QT-Webhook-Signature": "v1=" + signature,
            }
        )
    else:
        headers["X-Huaxia-Collector-Id"] = "e2e-ordinary" if kind == "ordinary" else COLLECTOR
        headers["Authorization"] = "Bearer " + key
        if kind in ("file", "image"):
            headers["Content-Type"] = "image/png" if kind == "image" else "application/octet-stream"
            raw = base64.b64decode(obj["png"], validate=True) if kind == "image" else ATTACHMENT
            route = "/v1/files?" + urlencode(
                {
                    "name": "e2e.png" if kind == "image" else "e2e.txt",
                    "self_id": ACCOUNT,
                    "type": kind,
                    "sha256": hashlib.sha256(raw).hexdigest(),
                    "size": len(raw) + int(wrong_size),
                }
            )
    started = time.monotonic()
    code, body, rid = http(port, route, method="POST", body=raw, headers=headers)
    return {
        "http": code,
        "request_id": rid,
        "ms": round((time.monotonic() - started) * 1000, 1),
        **{
            k: body[k]
            for k in (
                "id",
                "accepted",
                "duplicate",
                "parsed",
                "domain",
                "version",
                "status",
                "file_id",
                "error",
                "message_id",
                "ignored",
                "atomic_rollback",
            )
            if k in body
        },
    }


def invoke(app, obj, *, kind="onebot", **options):
    """调用独立进程，密钥不进入命令行、证据文件和浏览器。"""
    if obj == "demo":
        obj = event("demo-" + secrets.token_hex(4))
    key = {"qtrade": app.qt_key, "ordinary": app.ordinary_key}.get(kind, app.key)
    params = dict(port=app.public, key=key, obj=obj, kind=kind, **options)
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve())],
        input=json.dumps(params).encode(),
        capture_output=True,
        timeout=20,
        check=False,
    )
    if result.returncode:
        raise RuntimeError("UPLOAD_PROCESS_FAILED")
    ack = json.loads(result.stdout)
    with (app.out / "upload.jsonl").open("a", encoding="utf-8") as stream:
        print(json.dumps({"kind": kind, **ack}), file=stream)
    return ack


if __name__ == "__main__":
    print(json.dumps(post(**json.load(sys.stdin))))
