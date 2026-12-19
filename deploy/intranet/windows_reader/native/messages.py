# SPDX-License-Identifier: GPL-3.0-only
# MSG text layout: ilyfairy/QQDatabaseReader, commit
# f174b4baac5d6ba0220c34faa5041afff6ef8247, PCQQMessageContentParser.cs
# (ParseRichTextMessage / AppendTextElement) and PCQQMessageReader.cs.
# License: GPL-3.0.txt or https://www.gnu.org/licenses/gpl-3.0.html
# WITHOUT ANY WARRANTY.
# Extracted 2026-12-02. Original bytes are read by the caller. License in GPL-3.0.txt.
from __future__ import annotations
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import struct
from .elements import image_descriptors


LAYOUT_SOURCE = "https://github.com/ilyfairy/QQDatabaseReader/blob/f174b4baac5d6ba0220c34faa5041afff6ef8247/QQDatabaseReader/PCQQMessageContentParser.cs"


PROTO_SOURCE = "https://github.com/Mrs4s/MiraiGo/blob/54bdd873e3fed9fe1c944918924674dacec5ac76/client/pb/msg/msg.proto"


CRM_PROTO_SOURCE = "https://github.com/elap5e/penguin/blob/d9311aa2f1b31ed0de18f31c100a96e37bee2f26/daemon/message/pb/body.pb.go"


_TABLE = re.compile(r"(buddy|group)_([1-9][0-9]*)\Z")


REFERENCE_LOOKUP_MAX_ROWS = 64


REFERENCE_LOOKUP_MAX_BYTES = 4 * 1024 * 1024


REFERENCE_LOOKUP_MAX_STEPS = 2_000_000


class CaptureError(ValueError):
    """Constant non-sensitive reason codes only."""


def _digest(value):
    return hashlib.sha256(value).hexdigest()


def _identity(parts):
    return _digest(json.dumps(parts, ensure_ascii=True, separators=(",", ":")).encode())


def _tlvs(blob):
    offset, count = 0, 0
    while offset < len(blob):
        count += 1
        if count > 4096:
            raise CaptureError("message_element_limit")
        if len(blob) - offset < 3:
            raise CaptureError("message_tlv_truncated")
        kind, size = struct.unpack_from("<BH", blob, offset)
        offset += 3
        if size > len(blob) - offset:
            raise CaptureError("message_tlv_truncated")
        yield kind, blob[offset:offset + size]
        offset += size


def _protobuf_fields(data):
    """Bounded wire inspection, not heuristic text extraction. Values stay private."""
    pos, count = 0, 0

    def varint():
        nonlocal pos
        number = 0
        for shift in range(0, 70, 7):
            if pos >= len(data):
                raise CaptureError("protobuf_truncated")
            byte = data[pos]
            pos += 1
            if shift == 63 and byte > 1:
                raise CaptureError("protobuf_integer_overflow")
            number |= (byte & 127) << shift
            if byte < 128:
                return number
        raise CaptureError("protobuf_integer_overflow")

    while pos < len(data):
        count += 1
        if count > 4096:
            raise CaptureError("protobuf_field_limit")
        key = varint()
        field, wire = key >> 3, key & 7
        if not 0 < field < 1 << 29 or wire not in (0, 1, 2, 5):
            raise CaptureError("protobuf_wire_unsupported")
        if wire == 0:
            value = varint()
        else:
            size = varint() if wire == 2 else 8 if wire == 1 else 4
            if size > len(data) - pos:
                raise CaptureError("protobuf_truncated")
            value = data[pos:pos + size]
            pos += size
        yield field, wire, value


def _sequence_metadata(value):
    # Only a whole single-field TD object containing dwMsgSeq is trusted.
    # Upstream TryDecodeMessageSeqFromTxData proves that field's meaning;
    # arrPackets/C2CSessionData and other fields are NOT inferred from names.
    if len(value) < 13 or value[:6] != b"TD\x01\x01\x01\x00":
        return False
    kind, length = struct.unpack_from("<BH", value, 6)
    at = 9 + length
    if not length or at + 8 != len(value) or kind not in (1, 5, 6, 7):
        return False
    if struct.unpack_from("<I", value, at)[0] != 4:
        return False
    for encoding in ("ascii", "utf-16le"):
        for suffix in ("", "\0"):
            raw = ("dwMsgSeq" + suffix).encode(encoding)
            mask = (len(raw) & 255) ^ (len(raw) >> 8)
            if value[9:at] == bytes((~b & 255) ^ mask for b in raw):
                return True
    return False


def _source_message(value):
    """Private SourceMsg evidence, independent of text-completeness classification.

    Pinned PROTO_SOURCE: Elem.45; SourceMsg.1 origSeqs, .2 senderUin,
    .3 time, .4 flag, .5 elems, .6 type, .10 toUin. Opaque bytes are
    fingerprinted only. No Rand/rowid/text-based sequence inference.
    """
    result = {"namespace": "qidian_windows_source_msg", "protocol_source": PROTO_SOURCE,
              "source_msg_sha256": _digest(value), "orig_seqs": [], "structure_valid": False}
    names = {2: "sender_uin", 3: "time", 4: "flag", 6: "type", 10: "to_uin"}
    seen, preview = set(), []
    try:
        for field, wire, raw in _protobuf_fields(value):
            if field == 1:
                values = [raw] if wire == 0 else []
                if wire == 2:  # Both unpacked and packed repeated int32.
                    number, shift = 0, 0
                    for byte in raw:
                        if shift > 63 or (shift == 63 and byte > 1):
                            raise CaptureError("reply_sequence_invalid")
                        number |= (byte & 127) << shift
                        if byte < 128:
                            values.append(number)
                            number, shift = 0, 0
                        else:
                            shift += 7
                    if shift:
                        raise CaptureError("reply_sequence_invalid")
                elif wire != 0:
                    raise CaptureError("reply_sequence_invalid")
                for number in values:
                    result["orig_seqs"].append(_proto_signed(number, 32))
                if len(result["orig_seqs"]) > 64:
                    result["orig_seqs"] = result["orig_seqs"][:64]
                    raise CaptureError("reply_sequence_limit")
            elif field in names:
                if wire != 0 or field in seen:
                    raise CaptureError("reply_scalar_invalid_or_duplicate")
                seen.add(field)
                number = _proto_signed(raw, 64 if field in (2, 10) else 32)
                result[names[field]] = str(number) if field in (2, 10) else number
            elif field == 5 and wire == 2:
                # SourceMsg.elems -> Elem.text(1) -> Text.str(1), UTF-8.
                # Summary only; never append it to the current message body.
                elems = list(_protobuf_fields(raw))
                if len(elems) == 1 and elems[0][:2] == (1, 2):
                    text_fields = list(_protobuf_fields(elems[0][2]))
                    parts = [v for f, w, v in text_fields if (f, w) == (1, 2)]
                    if len(parts) == 1:
                        preview.append(parts[0].decode("utf-8", errors="strict"))
            elif field in (7, 8, 9, 11) and wire == 2 and field not in seen:
                seen.add(field)
                result.setdefault("opaque_fields", {})[str(field)] = {
                    "byte_length": len(raw), "sha256": _digest(raw)}
            else:
                raise CaptureError("reply_field_unsupported")
        result["structure_valid"] = True
    except (CaptureError, UnicodeError) as exc:
        result["reason"] = _reason(exc) if isinstance(exc, CaptureError) else "reply_text_invalid"
    if preview:
        result["text"] = "".join(preview)[:4096]
    return result


def _proto_signed(value, bits):
    if 0 <= value < 1 << (bits - 1):
        return value
    if (1 << 64) - (1 << (bits - 1)) <= value < 1 << 64:
        return value - (1 << 64)
    raise CaptureError("reply_integer_out_of_range")


def _reply_reference(parsed, account, table):
    refs = parsed["native_reply_references"]
    if not refs:
        return None
    native = refs[0] if len(refs) == 1 else {
        "namespace": "qidian_windows_source_msg", "references": refs}
    status = "ambiguous" if len(refs) > 1 or len(native.get("orig_seqs", [])) > 1 else "unresolved"
    result = {"status": status, "message_id": None, "source_account_id": account,
              "conversation_id": f"qidian:{account}:{table}", "native_reference": native}
    if "text" in native:
        result["text"] = native["text"]
    return result


def _classify_extension(kind, value):
    """Return NON-SECRET classification, never TD buffers or protobuf values."""
    item = {"source_type": kind, "byte_length": len(value),
            "classification": "unknown_content_or_extension", "trusted_metadata": False}
    if kind == 14 and not value:
        # Both pinned renderers ignore tag14, which does NOT prove metadata.
        # An empty tag can still represent a semantic event. Keep partial.
        item.update(classification="empty_extension_unverified", body_bytes_present=False)
    elif kind == 0:
        trusted = _sequence_metadata(value)
        item.update(classification="sequence_metadata" if trusted else "td_metadata_unverified",
                    trusted_metadata=trusted)
    elif kind == 18:
        fields = list(_tlvs(value))
        if len(fields) == 1 and fields[0][0] in (1, 2):
            try:
                fields[0][1].decode("utf-16le", errors="strict")
            except UnicodeError:
                return item
            item.update(classification="nickname_metadata", trusted_metadata=True)
    elif kind == 2:
        fields = list(_tlvs(value))
        ids = [raw for tag, raw in fields if tag == 1]
        item["classification"] = "face_content_unrendered"
        if len(ids) == 1 and 1 <= len(ids[0]) <= 4:
            item["face_id"] = int.from_bytes(ids[0], "big")
        # A face is message content. Its absence from text is not metadata-only.
    elif kind == 25:
        nested = list(_tlvs(value))
        if len(nested) != 1 or nested[0][0] != 1:
            return item
        fields = list(_protobuf_fields(nested[0][1]))
        item.update(classification="protobuf_extension_unverified",
                    protobuf_fields=sorted({field for field, _, _ in fields}))
        if any(field == 45 and wire == 2 for field, wire, _ in fields):
            item["classification"] = "reply_reference_unresolved"
        elif len(fields) == 1 and fields[0][:2] == (25, 2):
            # IMMsgBody_CrmElem: 1=crm_buf, 2=msg_resid, 3=qidian_flag,
            # 4=push_flag, 5=count_flag. Do not confuse outer TLV25 with
            # protobuf field25, or assume the CRM buffer is harmless text-wise.
            crm = list(_protobuf_fields(fields[0][2]))
            item.update(classification="crm_payload_unverified", classification_source=CRM_PROTO_SOURCE)
            if any(f == 2 and w == 2 and v for f, w, v in crm):
                item["classification"] = "crm_message_reference_unresolved"
            valid = lambda f, w, v: ((f in (3, 4, 5) and w == 0 and v < 1 << 32)
                                     or (f in (1, 2) and w == 2 and not v))
            item["blocking_fields"] = sorted({f for f, w, v in crm if not valid(f, w, v)})
            if (crm and len({f for f, _, _ in crm}) == len(crm)
                    and all(valid(f, w, v) for f, w, v in crm)):
                item.update(classification="crm_flags_metadata", trusted_metadata=True)
        elif len(fields) == 1 and fields[0][:2] == (37, 2):
            flags = list(_protobuf_fields(fields[0][2]))
            long_text = any((field == 6 and wire == 0 and val != 0) or
                            (field == 7 and wire == 2 and bool(val)) for field, wire, val in flags)
            item["classification"] = "long_text_reference_unresolved" if long_text else "general_flags_unverified"
            # MiraiGo GeneralFlags: style/identity scalar fields are metadata;
            # nonempty reserved bytes, unknown fields and long-text references
            # must not be promoted to complete text.
            scalar = {1, 2, 3, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17}
            empty_bytes = {4, 7, 14, 18, 19}
            item["blocking_fields"] = sorted({f for f, w, v in flags
                if not ((f in scalar and w == 0) or (f in empty_bytes and w == 2 and not v))
                or (f == 6 and w == 0 and v != 0)})
            if (flags and not long_text and len({f for f, _, _ in flags}) == len(flags)
                    and all((f in scalar and w == 0) or (f in empty_bytes and w == 2 and not v)
                            for f, w, v in flags)):
                item.update(classification="general_flags_metadata", trusted_metadata=True)
    return item


def decode_message(blob: bytes) -> dict:
    """Strict nested text TLV parsing; never salvage arbitrary UTF-16 runs.

    Unknown elements stay visible as unsupported; reply/nickname metadata is
    never spliced into the sender's message text. Preserve whitespace/NULs.
    """
    if not isinstance(blob, bytes) or not blob.startswith(b"MSG\0"):
        raise CaptureError("unsupported_message_payload")
    if not 28 <= len(blob) <= 16 * 1024 * 1024:
        raise CaptureError("message_header_invalid")
    font_bytes = struct.unpack_from("<H", blob, 24)[0]
    start = 28 + font_bytes
    if font_bytes % 2 or start > len(blob):
        raise CaptureError("message_header_invalid")
    segments, unknown, texts, classifications = [], [], [], []
    references, sequences = [], []
    image_index = 0
    for kind, value in _tlvs(blob[start:]):
        if kind == 1:
            nested = list(_tlvs(value))  # Validate even the trailing TLVs.
            parts = [raw for tag, raw in nested if tag == 1]
            if len(parts) != 1:
                raise CaptureError("text_field_missing_or_ambiguous")
            try:
                text = parts[0].decode("utf-16le", errors="strict")
            except UnicodeError:
                raise CaptureError("text_encoding_invalid") from None
            texts.append(text)
            segments.append({"type": "text", "text": text})
            if any(tag != 1 for tag, _ in nested):
                unknown.append(1)
                classifications.append({"source_type": 1, "trusted_metadata": False,
                                        "classification": "text_extension_unverified"})
        elif kind in (3, 6):
            list(_tlvs(value))
            segments.append({"type": "image", "image_index": image_index})
            image_index += 1
        else:
            try:
                detail = _classify_extension(kind, value)
            except CaptureError:
                detail = {"source_type": kind, "byte_length": len(value),
                          "classification": "extension_structure_invalid", "trusted_metadata": False}
            classifications.append(detail)
            if kind == 0 and detail["trusted_metadata"]:
                # Exact single-field TD already validated above; pinned reader
                # TryGetTxUInt32 uses little-endian for these four-byte types.
                sequences.append(struct.unpack_from("<I", value, len(value) - 4)[0])
            if kind == 25:
                reference_start = len(references)
                try:
                    nested = list(_tlvs(value))
                    if len(nested) == 1 and nested[0][0] == 1:
                        for field, wire, raw in _protobuf_fields(nested[0][1]):
                            if field == 45:
                                references.append(_source_message(raw) if wire == 2 else {
                                    "namespace": "qidian_windows_source_msg", "structure_valid": False,
                                    "reason": "reply_wire_invalid"})
                except CaptureError:
                    # Invalidate any partial reference preceding corrupt bytes.
                    # A broken unrelated extension is not evidence of a reply.
                    for reference in references[reference_start:]:
                        reference.update(structure_valid=False, reason="reply_envelope_invalid")
            if not detail["trusted_metadata"]:
                unknown.append(kind)
                segments.append({"type": "unsupported", "source_type": kind})
    return {"text": "".join(texts), "segments": segments,
            "image_count": image_index, "unsupported_types": sorted(set(unknown)),
            "element_classifications": classifications,
            "native_reply_references": references, "native_message_sequences": sequences,
            "fully_text": any(texts) and not unknown and image_index == 0}


def _uint_id(value, *, signed=False):
    if type(value) is not int:
        raise CaptureError("source_identity_invalid")
    if signed and -(1 << 31) <= value < 0:
        value += 1 << 32  # Reader's documented unchecked(uint) SenderUin.
    if not 0 < value < 1 << 32:
        raise CaptureError("source_identity_invalid")
    return str(value)


def _account_id(account_dir):
    name = Path(account_dir).name
    if not re.fullmatch(r"[1-9][0-9]*", name):
        raise CaptureError("account_directory_identity_unverified")
    return _uint_id(int(name))


def _reason(exc):
    value = str(exc)
    return value if re.fullmatch(r"[a-z][a-z0-9_]{0,159}", value) else "native_read_failed"


def _parse_own_trader_uins(own_trader_uins=None) -> frozenset[str]:
    raw = own_trader_uins if own_trader_uins is not None else os.environ.get("OWN_TRADER_UINS", "")
    if isinstance(raw, str):
        items = re.split(r"[,，;\s]+", raw)
    elif isinstance(raw, (list, tuple, set, frozenset)):
        items = raw
    else:
        return frozenset()
    return frozenset(str(x or "").strip() for x in items if str(x or "").strip())


def normalize_row(account_dir, table, row, read_images, *, captured_at, historical, own_trader_uins=None):
    account = _account_id(account_dir)
    match = _TABLE.fullmatch(table)
    if match is None:
        raise CaptureError("source_table_invalid")
    peer = _uint_id(int(match[2]))
    rowid, sent, rand, sender, content, info = row
    if (type(rowid) is not int or rowid <= 0 or type(sent) is not int
            or not 0 < sent < 1 << 32 or sent > captured_at + 300
            or type(rand) is not int or not -(1 << 31) <= rand < 1 << 32):
        raise CaptureError("message_metadata_invalid")
    sender_id = _uint_id(sender, signed=True)
    if match[1] == "buddy" and sender_id not in (account, peer):
        raise CaptureError("private_sender_peer_mismatch")
    parsed = decode_message(content)
    descriptors = image_descriptors(content)
    if len(descriptors) != parsed["image_count"]:
        raise CaptureError("image_count_mismatch")
    images = read_images(account_dir, descriptors)
    digest = _digest(content)
    # Immutable source row identity, not inferred sender/person or capture time.
    # Replacement of a row with different metadata/body is a distinct event.
    mid = _row_message_id(account, table, row)
    transport_direction = "sent" if sender_id == account else "received"
    own_uins = _parse_own_trader_uins(own_trader_uins)
    if sender_id == account:
        direction = "sent"
        sender_party_role = "own_trader"
    elif sender_id in own_uins:
        direction = "sent"
        sender_party_role = "own_colleague"
    else:
        direction = "received"
        sender_party_role = "counterparty"
    kind = "mixed" if parsed["text"] and images else "image" if images else "text"
    status = "partial" if parsed["unsupported_types"] or any(
        image["status"] != "available" for image in images) else "decoded"
    if not parsed["segments"]:
        status = "unsupported"
    partial_reasons = sorted({f"tag_{detail['source_type']}:{detail['classification']}"
        for detail in parsed["element_classifications"] if not detail["trusted_metadata"]}
        | {"image:" + image.get("reason", "original_unverified")
           for image in images if image["status"] != "available"})
    message = {"message_id": mid, "source": "qidian_native",
            "source_account_id": account, "sender_id": sender_id,
            "peer": peer, "peer_id_kind": "group_internal_id" if match[1] == "group" else "uin",
            "conversation_type": "group" if match[1] == "group" else "private",
            "conversation_id": f"qidian:{account}:{table}",
            "direction": direction, "transport_direction": transport_direction,
            "sender_party_role": sender_party_role,
            "time": sent, "sent_at": datetime.fromtimestamp(sent, timezone.utc).isoformat(),
            "historical": historical, "capture_mode": "historical_bootstrap" if historical else "since_snapshot",
            "message_type": kind, "text": parsed["text"], "segments": parsed["segments"],
            "images": images, "decode_status": status, "unsupported_types": parsed["unsupported_types"],
            "fully_text": parsed["fully_text"], "element_classifications": parsed["element_classifications"],
            "partial_reasons": partial_reasons,
            "source_evidence": {"table": table, "rowid": rowid, "Time": sent,
                "Rand": rand, "SenderUin": sender, "payload_sha256": digest,
                "info_sha256": _digest(info) if isinstance(info, bytes) else None,
                "identity_scheme": "qidian-row-v1", "layout_source": LAYOUT_SOURCE,
                "protobuf_classification_source": PROTO_SOURCE}}
    reference = _reply_reference(parsed, account, table)
    if reference is not None:
        message["reply_reference"] = reference
    return message


def _row_message_id(account, table, row):
    rowid, sent, rand, sender, content, _info = row
    return _identity(["qidian-row-v1", account, table, rowid, sent, rand,
                      _uint_id(sender, signed=True), _digest(content)])


def _resolve_references(db, messages):
    """Bounded read-only lookup on the caller-owned snapshot connection.

    Same table/account, exact sender/time, then exact trusted TD dwMsgSeq.
    An incomplete candidate scan cannot establish uniqueness. No image IO,
    recursive reference resolution, schema writes or text/sequence guesses.
    """
    budget = {"bytes": REFERENCE_LOOKUP_MAX_BYTES, "steps": REFERENCE_LOOKUP_MAX_STEPS}

    def progress():
        budget["steps"] -= 1000
        return int(budget["steps"] <= 0)

    for message in messages:
        reference = message.get("reply_reference")
        if not reference or reference["status"] != "unresolved":
            continue
        native = reference["native_reference"]
        sequences = native.get("orig_seqs", [])
        sender, stamp = native.get("sender_uin"), native.get("time")
        if (not native.get("structure_valid") or len(sequences) != 1 or sequences[0] <= 0
                or not isinstance(sender, str) or not re.fullmatch(r"[1-9][0-9]*", sender)
                or not 0 < int(sender) < 1 << 32 or type(stamp) is not int
                or not 0 < stamp <= message["time"]):
            continue
        if budget["steps"] <= 0 or budget["bytes"] <= 0:
            native["lookup_status"] = "budget_exhausted"
            continue
        if message["conversation_type"] == "private" and "to_uin" in native:
            recipient = message["peer"] if sender == message["source_account_id"] else message["source_account_id"]
            if native["to_uin"] != recipient:
                native["lookup_status"] = "recipient_mismatch"
                continue
        table = message["source_evidence"]["table"]
        sender_num = int(sender)
        signed_sender = sender_num - (1 << 32) if sender_num >= 1 << 31 else sender_num
        matches = []
        try:
            db.set_progress_handler(progress, 1000)
            rows = db.execute(
                f'SELECT rowid,Time,Rand,SenderUin,length(MsgContent) FROM "{table}" '
                'WHERE Time=? AND SenderUin IN (?,?) AND rowid != ? ORDER BY rowid LIMIT ?',
                (stamp, sender_num, signed_sender, message["source_evidence"]["rowid"],
                 REFERENCE_LOOKUP_MAX_ROWS + 1)).fetchall()
            if len(rows) > REFERENCE_LOOKUP_MAX_ROWS:
                native["lookup_status"] = "candidate_limit"
                continue
            for rowid, sent, rand, stored_sender, size in rows:
                if type(size) is not int or not 28 <= size <= budget["bytes"]:
                    raise CaptureError("reference_lookup_byte_limit")
                budget["bytes"] -= size
                content = db.execute(f'SELECT MsgContent FROM "{table}" WHERE rowid=?', (rowid,)).fetchone()[0]
                parsed = decode_message(content)
                if (len(parsed["native_message_sequences"]) > 1
                        or any(c["source_type"] == 0 and not c["trusted_metadata"]
                               for c in parsed["element_classifications"])):
                    raise CaptureError("reference_candidate_sequence_unverified")
                if parsed["native_message_sequences"] != sequences:
                    continue
                if (type(rand) is not int or not -(1 << 31) <= rand < 1 << 32
                        or rowid <= 0 or (message["conversation_type"] == "private"
                            and sender not in (message["source_account_id"], message["peer"]))):
                    raise CaptureError("reference_row_metadata_invalid")
                matches.append(_row_message_id(message["source_account_id"], table,
                    (rowid, sent, rand, stored_sender, content, None)))
            native["lookup_status"] = "unique_match" if len(matches) == 1 else "multiple_matches" if matches else "no_match"
            if len(matches) == 1:
                reference.update(status="resolved", message_id=matches[0])
                message["reply_to_message_id"] = matches[0]
            elif len(matches) > 1:
                reference["status"] = "ambiguous"
        except (CaptureError, sqlite3.Error) as exc:
            native["lookup_status"] = _reason(exc) if isinstance(exc, CaptureError) else "query_incomplete"
        finally:
            db.set_progress_handler(None, 0)
