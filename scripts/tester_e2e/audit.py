"""复核一次已结束的全套 run，逐个关联浏览器、测试台、私有后端和公开上传请求。"""

from __future__ import annotations

import argparse
import json
import re
import struct
import zlib
from collections import Counter
from pathlib import Path


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def entries(path):
    if path.is_file():
        for row in path.read_text(encoding="utf-8").splitlines():
            if row.strip():
                yield json.loads(row)


def png_dimensions(path):
    data = path.read_bytes()
    assert data[:8] == b"\x89PNG\r\n\x1a\n", path.name
    i = 8
    size = None
    while i < len(data):
        n, kind = struct.unpack_from(">I4s", data, i)
        end = i + 8 + n
        assert zlib.crc32(data[i + 4 : end]) == struct.unpack_from(">I", data, end)[0]
        if kind == b"IHDR":
            size = struct.unpack_from(">II", data, i + 8)
        i = end + 4
        if kind == b"IEND":
            assert i == len(data) and size and min(size) > 40
            return size
    raise ValueError("PNG_INCOMPLETE")


def audit_web(path, name):
    logs = "\n".join(p.read_text(encoding="utf-8", errors="replace") for p in path.glob("msg_tester_web*.log"))
    receiver = (path / "msg_receiver_service.log").read_text(encoding="utf-8", errors="replace")
    for data in (logs, receiver):
        assert "[ERROR]" not in data and "Traceback" not in data, (name, "SERVER_ERROR")
        assert not re.search(
            r'Bearer [^\s]+|data_base64|MSG_TESTER_INTERNAL_KEY=|api_key["\x27]?\s*[:=]', data, re.IGNORECASE
        )
    web = re.findall(r"request_id=([a-f0-9]{32}) method=\w+ operation=([^ ]+) status=(\d+)", logs)
    assert len(web) == len({rid for rid, _, _ in web}), (name, "DUPLICATE_RESPONSE")
    status = {rid: int(code) for rid, _, code in web}
    private = set(re.findall(r"\[TESTER-API\] request_id=([a-f0-9]{32})", receiver))
    public = {
        rec["request_id"]: rec["status"]
        for line in receiver.splitlines()
        if "[ACCESS] " in line and (rec := json.loads(line.split("[ACCESS] ", 1)[1]))
    }
    if name == "batch":
        proof = load(path / "batch-checks.json")
        assert not proof["page_errors"] and len(proof["passed"]) == 20
        cases = proof["passed"]
        pairs = [(url, code, rid) for _, url, code, rid in proof["http"]]
    else:
        proof = load(path / "cases.json")
        assert not proof["errors"] and all(c["status"] == "passed" for c in proof["cases"])
        cases = [c["id"] for c in proof["cases"]]
        pairs = [
            (r["path"], r["status"], r["request_id"])
            for r in entries(path / "browser.jsonl")
            if r["event"] == "response"
        ]
    shared = 0
    for url, code, rid in pairs:
        assert rid and status.get(rid) == code, (name, url, code, "NO_MATCHING_WEB_RECORD")
        if (
            url.startswith(("/api/messages/", "/api/workflows/", "/api/sessions/", "/api/live/", "/api/es/"))
            and not url.startswith("/api/es/sample/")
            and code != 503
        ):
            assert rid in private, (name, url, code, "NO_MATCHING_BACKEND_RECORD")
            shared += 1
    uploads = list(entries(path / "upload.jsonl"))
    for ack in uploads:
        assert ack["request_id"] and public.get(ack["request_id"]) == ack["http"], (name, "UPLOAD_LOG")
    return {
        "cases": cases,
        "matched_web": len(pairs),
        "matched_private": shared,
        "http": dict(Counter(str(code) for _, code, _ in pairs)),
        "matched_uploads": len(uploads),
        "upload_http": dict(Counter(str(i["http"]) for i in uploads)),
    }


def audit(root):
    summary = load(root / "summary.json")
    assert summary["suites"] and all(v == "passed" for v in summary["suites"].values())
    groups = {}
    for name in summary["suites"]:
        path = root / name
        if name == "static_ui":
            result = load(path / "summary.json")
            assert not result["failures"] and not result["errors"]
            info = {
                "cases": result["passed"],
                "matched_web": result["stats"]["paired"],
                "diagnostics_paired": result["stats"]["diagnostics_paired"],
                "http": result["stats"]["http"],
            }
        else:
            info = audit_web(path, name)
        pics = list(path.glob("*.png"))
        for p in pics:
            png_dimensions(p)
        info["screenshots"] = len(pics)
        groups[name] = info
    result = {
        "browser": summary["browser"],
        "platform": summary["platform"],
        "groups": groups,
        "checks": sum(len(g["cases"]) for g in groups.values()),
        "screenshots": sum(g["screenshots"] for g in groups.values()),
        "web_responses": sum(g["matched_web"] for g in groups.values()),
        "private_responses": sum(g.get("matched_private", 0) for g in groups.values()),
        "upload_responses": sum(g.get("matched_uploads", 0) for g in groups.values()),
    }
    (root / "audit.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print(root.name, {k: v for k, v in result.items() if k != "groups"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    for run in parser.parse_args().runs:
        audit(run)
