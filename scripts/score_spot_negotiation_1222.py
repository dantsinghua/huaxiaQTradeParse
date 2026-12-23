"""现券原 1138 位置中的第 25 至 30 条独立验收。

用法：python -B scripts/score_spot_negotiation_1222.py BATCH RELEASE
BATCH 为只读目录，包含 0001.gz 至 1137.gz，内容为 {"turn": 页面返回,
"db": lookup 结果}。原位置 345 为空，无对应包。RELEASE 为发布目录或
spot.json，同级 dify/ 下须有 huaxia-spot-bond-context.yml。

只在断网、只读挂载的验收环境中运行。聊天内容仅作整批输入摘要的字节源，
不匹配文本，不输出内容、业务值、标识符或异常详情。可从独立渠道传入预存的
归档及发布摘要，防止相互一致的替换。仅本地自洽无法证明签发者身份。
进程码 0 表示通过，1 表示业务不符，2 表示证据无效或不完整。
"""
from __future__ import annotations

import argparse
from collections import Counter
from decimal import Decimal, InvalidOperation
import gzip
import hashlib
import io
import json
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from huaxia.workflow_wire import loads_workflow_object, validate_workflow_identity


VERSION = "spot-negotiation-20261222"
TOTAL = 1137
WINDOW = range(25, 31)
PRICE = Decimal("2.19")
SIZE = Decimal("2000")
SIDES = ("sent", "sent", "received", "sent", "received", "received")
# 已校准历史包按位置逐包取 [正文, 时间, 方向]，紧凑 UTF-8 JSON 加换行。
INPUT_SHA256 = "403283622ffa4924f581d9986b892b8799de39e394978dc0b0a27419829609ab"
# 16 日晚映射核过的原标字段集合和值，未标位置不计正确。
LABEL_SHA256 = "336da905b5873132477d83705a8983b4c83c5e459c72ef4a77a17d6075de1f4b"
BOND_SHA256 = "02540d9d0141f26b8ed3574df209dc4cb3123f6ea4774b41573348544a85016d"
# 原第 30 条标注经既有投影核对通过后的终端字段，清算按已核准的展示形式。
RECEIPT_DIGESTS = {
    "intent": ("intent_category", "40aefe36d3dbee8298cf83569c02de1aaa7b0ae3dd48ec30244df4b3e4ab1e9c"),
    "counter": ("counterparty_name", "5cb887809e33a64627ec1f4fa73cf3c2e2f1a1f9d3f5950c748626b999916e1c"),
    "settle": ("settlement_raw", "655dcaaa2d102f0e75d7114d89c25d668a4bd36e0fbf5ef9ce292196e4db075e"),
}
ORIGINAL = {
    26: ("side", "own_price"),
    28: ("side", "own_price", "own_qty"),
    29: ("side", "own_price", "own_qty", "ofr", "ofr_qty"),
    30: ("intent", "side", "price", "deal_qty", "counter", "settle"),
}
LEGACY = {
    25: ("bid", "bid_qty", "ofr", "ofr_qty"),
    26: ORIGINAL[26], 27: ORIGINAL[26], 28: ORIGINAL[28],
    29: (*ORIGINAL[29], "price", "deal_qty"),
    30: (*ORIGINAL[29], "price", "deal_qty", "settle"),
}
EXPECTED = {
    "side": "bid", "own_price": PRICE, "own_qty": SIZE, "ofr": PRICE,
    "ofr_qty": SIZE, "bid": PRICE, "bid_qty": SIZE, "price": PRICE, "deal_qty": SIZE,
}
WIRE_KEYS = ("message_id", "conversation_id", "source_account_id", "sender_id",
             "message_direction", "message_time", "source_sequence", "conversation_type")
ENGINE_KEYS = ("message_id", "current_results", "final_results", "deal_results",
               "quote_results", "business_rows", "issues", "processing_status")


class EvidenceError(ValueError):
    def __init__(self, code, position=None):
        super().__init__(code)
        self.code, self.position = code, position


def require(condition, code, n=None):
    if not condition:
        raise EvidenceError(code, n)


def encoded(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def unique_keys(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "DUPLICATE_JSON_KEY")
    return result


def decode(data):
    return json.loads(data, object_pairs_hook=unique_keys)


def present(value):
    return value is not None and value != "" and not isinstance(value, bool)


def identifier(value):
    return isinstance(value, str) and bool(value.strip())


def expected(value, reference):
    if not present(value):
        return False
    if isinstance(reference, Decimal):
        try:
            return Decimal(str(value)) == reference
        except InvalidOperation:
            return False
    return type(value) is type(reference) and value == reference


def release_proof(path, pinned):
    p = Path(path)
    require(not p.is_symlink(), "RELEASE_LINK")
    if p.is_dir():
        p /= "spot.json"
    dsl = p.parent / "dify" / "huaxia-spot-bond-context.yml"
    require(p.is_file() and not p.is_symlink() and dsl.is_file()
            and not dsl.is_symlink() and not dsl.parent.is_symlink(), "RELEASE_MISSING")
    raw = p.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    require(pinned is None or pinned == sha, "RELEASE_DIGEST")
    proof = decode(raw)
    require(proof.get("domain") == "spot" and proof.get("profile") in ("shim", "bank")
            and proof.get("graph_verified") is True and identifier(proof.get("app_id"))
            and identifier(proof.get("workflow_id")), "RELEASE_IDENTITY")
    require(hashlib.sha256(dsl.read_bytes()).hexdigest() == proof.get("dsl_sha256"),
            "RELEASE_DSL_DIGEST")
    return proof, sha


def packet(path, n, archive_hash):
    require(path.is_file() and not path.is_symlink(), "PACKET_MISSING", n)
    require(path.stat().st_size <= 32 * 1024 * 1024, "PACKET_SIZE", n)
    raw = path.read_bytes()
    archive_hash.update(hashlib.sha256(raw).digest())
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        body = stream.read(64 * 1024 * 1024 + 1)
    require(len(body) <= 64 * 1024 * 1024, "PACKET_SIZE", n)
    record = decode(body)
    return record["turn"], record["db"]


def load_batch(directory, proof, pinned):
    root = Path(directory)
    require(root.is_dir() and not root.is_symlink(), "BATCH_MISSING")
    require({p.name for p in root.glob("*.gz")} == {f"{i:04d}.gz" for i in range(1, TOTAL + 1)},
            "BATCH_INCOMPLETE")
    inputs, archive = hashlib.sha256(), hashlib.sha256()
    runs, messages, turns, window = set(), set(), Counter(), {}
    models = 0
    for i in range(1, TOTAL + 1):
        n = i + int(i >= 345)
        try:
            turn, db = packet(root / f"{i:04d}.gz", n, archive)
            rid = db["rid"]
            require(identifier(rid) and rid not in runs and rid == turn["workflow_run_id"]
                    and db["aid"] == proof["app_id"]
                    and db["wid"] == turn["workflow_id"] == proof["workflow_id"], "RUN_IDENTITY", n)
            require(db["status"] == "succeeded" and type(db["codes"]) is int and db["codes"] > 0
                    and type(db["fails"]) is int and db["fails"] == 0
                    and type(db["nodes"]) is int and db["nodes"] >= 0
                    and turn["used_llm"] is bool(db["nodes"])
                    and turn["ui_view"]["execution_engine"] == "dify-http:" + rid, "RUN_STATUS", n)
            msg, page = decode(db["payload"]), turn["message"]
            sid, mid = msg["conversation_id"], msg["message_id"]
            require(all(identifier(msg[k]) for k in WIRE_KEYS if k != "source_sequence")
                    and msg["conversation_type"] in ("single", "private")
                    and all(msg[k] == page[k] for k in WIRE_KEYS)
                    and sid == turn["session_id"] and mid not in messages, "MESSAGE_IDENTITY", n)
            # 仅逐字节绑定两份输入及位置，不读取解释文本、不输出单条摘要。
            keys = ("raw_text", "message_time", "message_direction")
            canonical = encoded([page[k] for k in keys])
            require(canonical == encoded([msg[k] for k in keys]), "INPUT_MISMATCH", n)
            inputs.update(canonical + b"\n")
            runs.add(rid)
            messages.add(mid)
            models += int(turn["used_llm"])
            turns[sid] += 1
            require(turn["turn_no"] == turns[sid], "TURN_SEQUENCE", n)
            result = loads_workflow_object(decode(db["result"]), "result")
            state = loads_workflow_object(decode(db["out"]), "state")
            validate_workflow_identity(msg, result, state)
            require(result["message_id"] == mid and result["conversation_id"] == sid == state["conversation_id"]
                    and turn["business_rows"] == result["business_rows"]
                    and all(turn["engine_result"][k] == result[k] for k in ENGINE_KEYS), "PAGE_OUTPUT", n)
            if n in WINDOW:
                require(msg["message_direction"] == SIDES[n - 25] and turn["turn_no"] == n - 24,
                        "WINDOW_ORDER", n)
                before = loads_workflow_object(decode(db["in"] or "{}"), "state")
                history = decode(db["history"] or "[]")
                prior = [x[0] for x in window.values()]
                require(before == (window[n - 1][2] if prior else {}), "STATE_CHAIN", n)
                require(len(history) == len(prior) and all(
                    h[k] == p[k] for h, p in zip(history, prior)
                    for k in ("message_id", "conversation_id", "message_time", "message_direction", "sender_id")
                ), "HISTORY_CHAIN", n)
                window[n] = (msg, result, state, turn["ui_view"], turn["used_llm"])
        except EvidenceError:
            raise
        except (KeyError, TypeError, ValueError, OSError, EOFError, RecursionError):
            raise EvidenceError("PACKET_SCHEMA", n) from None
    require(inputs.hexdigest() == INPUT_SHA256, "FROZEN_INPUT_MISMATCH")
    require(pinned is None or pinned == archive.hexdigest(), "ARCHIVE_DIGEST")
    require(len(turns) == 118 and len(window) == 6 and turns[window[25][0]["conversation_id"]] == 6
            and len({w[0]["conversation_id"] for w in window.values()}) == 1
            and len({w[0]["source_account_id"] for w in window.values()}) == 1, "WINDOW_SESSION")
    actors = {side: {w[0]["sender_id"] for w in window.values() if w[0]["message_direction"] == side}
              for side in set(SIDES)}
    require(len(actors["sent"]) == len(actors["received"]) == 1
            and actors["sent"].isdisjoint(actors["received"]), "WINDOW_ACTORS")
    return window, {"packets": TOTAL, "sessions": len(turns), "model_runs": models,
                    "input_sha256": inputs.hexdigest(), "archive_sha256": archive.hexdigest()}


def compare_fields(values, mapping):
    """按原字段粒度计分，未标消息不参与分母。"""
    missing, wrong = {}, {}
    for n, keys in mapping.items():
        for key in keys:
            value = values[n].get(key)
            if not present(value):
                missing.setdefault(n, []).append(key)
            elif key in RECEIPT_DIGESTS:
                if digest(value) != RECEIPT_DIGESTS[key][1]:
                    wrong.setdefault(n, []).append(key)
            elif not expected(value, EXPECTED[key]):
                wrong.setdefault(n, []).append(key)
    failed = sorted(set(missing) | set(wrong))
    total = sum(map(len, mapping.values()))
    errors = sum(len(v) for d in (missing, wrong) for v in d.values())
    return {"total": len(mapping), "matched": len(mapping) - len(failed),
            "fields": total, "matched_fields": total - errors, "failed_indices": failed,
            "unmarked": sorted(set(WINDOW) - set(mapping)), "missing": missing, "wrong": wrong}


class Audit:
    def __init__(self):
        self.missing = {}
        self.wrong = {}

    def check(self, n, field, condition, absent=False):
        if absent or not condition:
            target = self.missing if absent else self.wrong
            target.setdefault(n, []).append(field)

    def one(self, n, obj, key):
        rows = obj.get(key)
        valid = isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict)
        self.check(n, key, valid, not rows)
        return rows[0] if valid else {}

    def fields(self, n, name, obj, **checks):
        for key, target in checks.items():
            value = obj.get(key)
            self.check(n, name + "." + key, expected(value, target), not present(value))

    def bond(self, n, name, obj):
        code, label = obj.get("bond_code"), obj.get("bond_name")
        self.check(n, name + ".bond", digest([str(code).split(".")[0], label]) == BOND_SHA256,
                   not present(code) or not present(label))


def anchor_25(audit, result, state, view, row):
    # 行情锚点可能只有标的记录。未输出的双边字段明确列在晚版比较的缺项里。
    # 绝不使用第 26 条的价格回填第 25 条。
    evidence = [row, view] + [q["fields"] for q in result.get("quote_results", []) + state.get("quotes", [])]
    values = {}
    for key, aliases in {
        "bid": ("bid_yield_pct", "bid_price"), "ofr": ("ofr_yield_pct", "ofr_price"),
        "bid_qty": ("bid_volume_wan",), "ofr_qty": ("ofr_volume_wan",),
    }.items():
        observed = [x[k] for x in evidence for k in aliases if present(x.get(k))]
        if observed:
            values[key] = observed[0]
            audit.check(25, "anchor." + key, all(expected(v, EXPECTED[key]) for v in observed))
    return values


def evaluate(window):
    require(set(window) == set(WINDOW), "WINDOW_INCOMPLETE")
    audit = Audit()
    values = {}
    inquiry_id = deal_id = None
    message29 = window[29][0]["message_id"]
    for n in WINDOW:
        msg, result, state, view, _ = window[n]
        mid = msg["message_id"]
        audit.fields(n, "result", result, processing_status="ok")
        source = state.get("sources", {}).get(mid, {})
        audit.fields(n, "source", source, message_id=mid, message_direction=SIDES[n - 25])
        if n < 29:
            audit.check(n, "no_early_deal", state.get("deals") == [] and result.get("deal_results") == [],
                        "deals" not in state or "deal_results" not in result)
        if n == 25:
            row = audit.one(n, result, "business_rows")
            audit.bond(n, "anchor", row)
            values[n] = anchor_25(audit, result, state, view, row)
            continue
        inquiry = audit.one(n, state, "inquiries")
        current = audit.one(n, result, "current_results")
        if n == 26:
            inquiry_id = inquiry.get("inquiry_id")
            audit.check(n, "inquiry_id", identifier(inquiry_id), not inquiry_id)
        audit.fields(n, "inquiry", inquiry, inquiry_id=inquiry_id,
                     created_message_id=window[26][0]["message_id"])
        fields = inquiry.get("fields") or {}
        amount = {"volume_wan": SIZE, "bid_volume_wan": SIZE} if n >= 28 else {}
        offers = {"ofr_yield_pct": PRICE, "ofr_volume_wan": SIZE} if n >= 29 else {}
        balances = {"filled_volume_wan": SIZE if n == 30 else Decimal(0)}
        if n >= 28:
            balances["remaining_volume_wan"] = Decimal(0) if n == 30 else SIZE
        terms = dict(our_direction="bid", our_direction_source="priced_availability",
                     yield_pct=PRICE, **amount, **offers, **balances)
        records = [("inquiry", inquiry), ("current", current)]
        if n >= 29:
            records.append(("final", audit.one(n, result, "final_results")))
        for name, record in records:
            audit.fields(n, name, record, inquiry_id=inquiry_id)
            record_fields = record.get("fields") or {}
            audit.fields(n, name, record_fields, **terms)
            audit.bond(n, name, record_fields)
        audit.fields(n, "ui", view, inquiry_id=inquiry_id, our_direction="bid",
                     our_direction_source="priced_availability", bid_yield_pct=PRICE, **offers)
        if n >= 28:
            audit.fields(n, "ui", view, bid_volume_wan=SIZE)
        row = {} if n == 27 and result.get("business_rows") == [] else audit.one(n, result, "business_rows")
        if row:
            audit.bond(n, "row", row)
            audit.fields(n, "row", row, inquiry_id=inquiry_id, our_direction="bid", our_price=PRICE)
            if n >= 28:
                audit.fields(n, "row", row, our_volume_wan=SIZE)
        projection = fields if n == 27 else row
        values[n] = {"side": projection.get("our_direction"),
                     "own_price": projection.get("yield_pct" if n == 27 else "our_price"),
                     "own_qty": row.get("our_volume_wan"), "ofr": fields.get("ofr_yield_pct"),
                     "ofr_qty": fields.get("ofr_volume_wan"), "price": row.get("yield_pct"),
                     "deal_qty": row.get("deal_volume_wan")}
        if n < 29:
            continue
        deal = audit.one(n, state, "deals")
        issued = audit.one(n, result, "deal_results")
        if n == 29:
            deal_id = deal.get("deal_id")
            audit.check(n, "deal_id", identifier(deal_id), not deal_id)
        stage = "matched" if n == 29 else "confirmed"
        for name, obj in (("deal", deal), ("issued", issued)):
            audit.fields(n, name, obj, deal_id=deal_id, inquiry_id=inquiry_id,
                         source_message_id=message29, status=stage)
            df = obj.get("fields") or {}
            audit.bond(n, name, df)
            audit.fields(n, name, df, our_direction="bid", yield_pct=PRICE, volume_wan=SIZE)
            audit.check(n, name + ".direction_conflict", df.get("our_direction_source") != "default_bid")
            if n == 30:
                audit.fields(n, name, obj, credited_volume_wan=SIZE)
            else:
                credit = obj.get("credited_volume_wan")
                audit.check(n, name + ".early_credit", credit is None or expected(credit, Decimal(0)))
        audit.fields(n, "row", row, deal_id=deal_id, deal_status=stage,
                     yield_pct=PRICE, deal_volume_wan=SIZE)
        chain = deal.get("confirmation_chain") or []
        audit.check(n, "confirmation_chain", [x.get("message_id") for x in chain] ==
                    [window[j][0]["message_id"] for j in range(29, n + 1)], not chain)
        for j in range(29, n + 1):
            links = state.get("message_quote_links", {}).get(window[j][0]["message_id"], [])
            audit.check(n, f"deal_link_{j}", isinstance(links, list) and links.count(deal_id) == 1, not links)
        if n == 30:
            audit.fields(n, "deal", deal, updated_message_id=mid)
            for key, (column, _) in RECEIPT_DIGESTS.items():
                values[n][key] = row.get(column)

    original = compare_fields(values, ORIGINAL)
    legacy = compare_fields(values, LEGACY)
    rejected = sorted(set(audit.missing) | set(audit.wrong) | set(original["failed_indices"]))
    return {
        "original": original, "comparison": legacy,
        "adjudicated": {"total": len(WINDOW), "matched": len(WINDOW) - len(rejected),
                        "failed_indices": rejected, "pass_29": 29 not in rejected},
        "changed_from_original": sorted(n for n in ORIGINAL if
                                        (n in original["failed_indices"]) != (n in rejected)),
        "missing": audit.missing, "wrong": audit.wrong,
        "model_positions": [n for n in WINDOW if window[n][4]],
    }


def score_archive(directory, release, *, archive_sha256=None, release_sha256=None):
    proof, sha = release_proof(release, release_sha256)
    window, scope = load_batch(directory, proof, archive_sha256)
    report = evaluate(window)
    return {
        "version": VERSION, "label_sha256": LABEL_SHA256, "profile": proof["profile"],
        "release_sha256": sha, "dsl_sha256": proof["dsl_sha256"],
        "external_archive_pin": archive_sha256 is not None,
        "external_release_pin": release_sha256 is not None,
        "scope": scope, **report,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("release", type=Path)
    parser.add_argument("--archive-sha256")
    parser.add_argument("--release-sha256")
    args = parser.parse_args()
    try:
        report = score_archive(args.archive, args.release, archive_sha256=args.archive_sha256,
                               release_sha256=args.release_sha256)
        status = 1 if report["adjudicated"]["failed_indices"] else 0
    except EvidenceError as exc:
        report = {"version": VERSION, "error": exc.code, "position": exc.position}
        status = 2
    except Exception:
        report = {"version": VERSION, "error": "INVALID_EVIDENCE"}
        status = 2
    print(json.dumps(report, ensure_ascii=True, sort_keys=True))
    return status


if __name__ == "__main__":
    sys.exit(main())
