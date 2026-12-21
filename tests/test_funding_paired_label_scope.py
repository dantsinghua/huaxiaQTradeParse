"""资金改户的相对角色和单独转发本方模板，候选与修改目标须一致。"""
import pytest

from huaxia.context_amendments import am_account_assignments, am_account_role_supported
from huaxia.workflow_candidates import _query_spans


def _message(text):
    return {"message_direction": "received", "raw_text": text, "conversation_type": "single"}


def _queries(msg):
    return [(kind, word) for kind, _, word in _query_spans(msg["raw_text"], "money_market", msg)]


@pytest.mark.parametrize("other", ["对方户", "你方账户", "对手方产品户"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("separator", ["，", "\n"])
def test_received_paired_labels_override_brand_for_both_orders(other, reverse, separator):
    ours, theirs = "云杉试验85号", "华夏合盈87号"
    labels = [f"{other}改为{ours}", f"本方户改为{theirs}"]
    msg = _message(separator.join(reversed(labels) if reverse else labels))
    assert _queries(msg) == [("plan", ours)]
    record = {"fields": {"funding_direction": "借"}}
    assert am_account_role_supported("our_account_raw", ours, msg, record)
    assert am_account_role_supported("counterparty_account_raw", theirs, msg, record)
    assert not am_account_role_supported("our_account_raw", theirs, msg, record)
    ops = am_account_assignments(msg, record, {})
    assert {op["field"]: op["value"] for op in ops} == {
        "our_account_raw": ours, "counterparty_account_raw": theirs,
    }


@pytest.mark.parametrize("product,local", [("华夏合盈87号", True), ("云杉试验85号", False)])
def test_lone_benfang_label_needs_own_evidence(product, local):
    msg = _message(f"本方户改为{product}")
    record = {"fields": {"funding_direction": "借"}}
    assert _queries(msg) == ([("plan", product)] if local else [])
    assert am_account_role_supported("our_account_raw", product, msg, record) == local
    assert am_account_role_supported("counterparty_account_raw", product, msg, record) != local
