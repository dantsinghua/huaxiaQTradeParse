"""旧表命令行只复用测试台已认定的身份、分段和原始输入。"""
import pytest

from scripts.run_terminal_batch import BatchError, Tester as BatchClient


def _batch():
    rows = []
    details = {}
    for n, (session, index) in enumerate([("a", 1), ("b", 1), ("a", 2)], 1):
        key = f"m{n}"
        row = dict(key=key, group=session, seq=index, state="done", sender="A", receiver="B",
                   text=str(n), time="2025-07-01T01:02:03+08:00")
        run = f"run{n}"
        sent = index == 1
        msg = dict(message_id="batch-" + key, conversation_id=session, source_sequence=index,
                   raw_text=row["text"], message_time=row["time"], message_direction="sent" if sent else "received",
                   our_trader_name="A" if sent else "B", counterparty_name="B" if sent else "A")
        turn = dict(session_id=session, turn_no=index, message=msg, workflow_run_id=run,
                    execution_engine="dify-http:" + run, workflow_id="wf", domain="spot_bond", business_rows=[])
        details[key] = dict(row=row, run_id=run, workflow_id="wf", turn=turn)
        rows.append(row)
    obj = dict(id="batch", rows=rows, mode="raw", workflow_id="wf", version=1, metrics={"sessions": 2})
    client = BatchClient("http://127.0.0.1", "spot_bond", 30, legacy_six=True)
    client.request = lambda path, **kwargs: details[path.rsplit("/", 1)[1]]
    return obj, details, client


def test_six_is_explicit_and_keeps_each_turn():
    snapshot, _, client = _batch()
    client.verify(snapshot)
    with pytest.raises(BatchError, match="INVALID_ROW"):
        BatchClient("http://127.0.0.1", "spot_bond", 30).verify(snapshot)


@pytest.mark.parametrize("key", ["conversation_id", "source_sequence", "message_direction", "raw_text",
                                  "message_time", "our_trader_name", "counterparty_name"])
def test_six_rejects_mismatched_input_evidence(key):
    obj, items, client = _batch()
    items["m3"]["turn"]["message"][key] = "changed"
    with pytest.raises(BatchError):
        client.verify(obj)


def test_six_rejects_rows_associated_with_another_group():
    obj, items, client = _batch()
    record = items["m3"]["turn"]
    record["session_id"] = record["message"]["conversation_id"] = "b"
    with pytest.raises(BatchError):
        client.verify(obj)


@pytest.mark.parametrize("key,value", [("group", ""), ("terminal", True), ("seq", False), ("receiver", "")])
def test_six_rejects_incomplete_or_mixed_layouts(key, value):
    obj, _, client = _batch()
    obj["rows"][0][key] = value
    with pytest.raises(BatchError):
        client.verify(obj)


@pytest.mark.parametrize("bad", ["mode", "count", "timestamp", "sequence", "turn_no"])
def test_six_does_not_accept_inconsistent_retrieved_batches(bad):
    obj, items, client = _batch()
    turn = items["m1"]["turn"]
    if bad == "mode":
        obj["mode"] = "gold"
    elif bad == "count":
        obj["metrics"]["sessions"] = 1
    elif bad == "timestamp":
        turn["message"]["message_time"] = "2025-07-02T01:02:03+08:00"
    elif bad == "sequence":
        turn["message"]["source_sequence"] = True
    else:
        turn["turn_no"] = True
    with pytest.raises(BatchError):
        client.verify(obj)


def test_six_rejects_before_start_and_does_not_reinterpret_layout(tmp_path):
    snap, _, client = _batch()
    snap.update(id="a" * 32, phase="ready", engine="dify", version=1)
    snap["metrics"].update(total=3, completed=0, failed=0)
    path = tmp_path / "source.xlsx"
    path.write_bytes(b"input")
    calls = []

    def receive(suffix, **kwargs):
        calls.append(suffix)
        return snap

    client.request = receive
    snap["rows"][2]["terminal"] = True
    with pytest.raises(BatchError, match="LEGACY_SIX_WORKBOOK_REQUIRED"):
        client.import_batch(path)
    assert len(calls) == 1 and calls[0].startswith("import?")
