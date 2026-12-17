"""独立合成的行方逐消息核对用例，不得把核对规则作为解析提示。"""

from copy import deepcopy

from scripts.spot_eval.bank_review import FEEDBACK_TYPES, adjudicate, is_bank_feedback
from scripts.spot_eval.original import compare_messages
from scripts.spot_eval.scoring import score_message, score_rows, summary

MARKET, CARRY, REOFFER = FEEDBACK_TYPES


def test_only_explicit_phrases_or_scoped_feedback_enable_review():
    assert not is_bank_feedback("无需识别该价格")
    assert is_bank_feedback(" 上一句已给价格, 应该解析。")
    assert adjudicate([{"reason": "清算另核"}], [], direction="received") is None
    assert adjudicate([{"bank_feedback": "清算另核"}], [], direction="received")["status"] == "passed"
    error = adjudicate([{"bank_feedback": ""}], [], direction="received", failed=True)
    assert error["status"] == "passed" and error["observed_bad"] == ["解析失败"]


def test_bond_only_has_to_suppress_market_intent_even_with_no_prices():
    mark = {"code": "750001", "bank_feedback": MARKET}
    identity = {"code": "750001.IB", "name": "样本甲", "intent": "券信息"}
    recheck = adjudicate([mark], [identity], direction="sent")
    assert recheck["status"] == "failed" and recheck["recovered"]
    assert not adjudicate([mark], [identity], direction="received")["recovered"]
    for extra in ({"intent": "行情"}, {"bid": 0}, {"ofr_qty": 200}, {"quote_id": "q1"}):
        assert not adjudicate([mark], [{**identity, **extra}], direction="sent")["recovered"]
    # 附加本方价差异应在原业务字段核对中保留，不能把它算作对手行情。
    result = adjudicate([{**mark, "own_price": 1.8}], [identity], direction="sent")
    assert result["status"] == "failed" and result["recovered"]


def test_previous_price_must_be_on_right_leg_and_same_bond():
    mark = {"bank_feedback": CARRY, "name": "样本甲", "code": "750001.IB", "ofr": "1.680"}
    actual = {"intent": "询价", "name": "样本甲", "code": "750001.IB", "own_price": 1.68, "ofr_qty": 500}
    assert adjudicate([mark], [actual], direction="received")["observed_bad"] == ["市场ofr"]
    for change in ({"code": "750002.IB"}, {"code": "750001.SH"}):
        wrong = {**actual, **change, "ofr": 1.68}
        assert not adjudicate([mark], [wrong], direction="received")["recovered"]
    recheck = adjudicate([mark], [{**actual, "ofr": 1.68}], direction="received")
    assert recheck["status"] == "failed" and recheck["recovered"]


def test_reoffer_cannot_use_incidental_equal_number_or_reuse_success():
    mark = {"intent": "询价", "bank_feedback": REOFFER, "code": "750002", "own_price": 1.725}
    actual = {"intent": "询价", "code": "750002", "side": "ofr", "own_price": 1.725}
    recheck = adjudicate([mark], [actual], direction="sent")
    assert recheck["status"] == "failed" and recheck["recovered"]
    assert not adjudicate([mark, mark], [actual], direction="sent")["recovered"]
    assert not adjudicate([mark], [{**actual, "own_price": None, "ofr": 1.725}], direction="sent")["recovered"]
    no_price = {"intent": "询价", "bank_feedback": REOFFER, "code": "750002"}
    assert not adjudicate([no_price], [actual], direction="sent")["recovered"]


def test_one_feedback_count_per_message_preserves_pair_differences():
    item = {"mid": "m1", "session": "s1", "text": "合成试算", "tab": 0, "direction": "sent"}
    marks = [
        {"intent": "询价", "code": code, "own_price": 1.88, "bank_feedback": REOFFER}
        for code in ("750001", "750002")
    ]
    outputs = [{"intent": "询价", "code": g["code"], "own_price": 1.86} for g in marks]
    label = {"index": 1, "mid": "m1", "session": "s1", "gold": marks}
    stored = deepcopy((item, label, outputs))
    detail, totals = compare_messages([item], {"m1": outputs}, [label])
    assert totals["bank_failed"] == totals["bank_counted"] == 1
    assert totals["different_fields"] == 2 and detail[0]["bad"] == ["own_price"]
    scored = score_message({**item, "gold": marks}, {"records": outputs})
    result = summary(scored)
    assert result["bank_failed"] == result["bank_counted"] == 1
    assert result["failed"] == 2 and result["failed_fields"] == 2
    assert (item, label, outputs) == stored


def test_ordinary_review_preserves_original_exclusion_behavior():
    item = {
        "mid": "m1",
        "text": "合成试算",
        "tab": 0,
        "direction": "sent",
        "gold": [{"intent": "询价", "own_price": 1.8, "code": "750003"}],
    }
    event = {"records": [{"intent": "询价", "code": "750003", "own_qty": 500}]}
    raw = score_message(item, event, review={"m1/1": "已确认标注错误"})
    assert raw[0]["status"] == "excluded"
    assert "bank_accuracy" not in summary(raw)
    feedback = score_message(item, event, review={"m1/1": REOFFER})
    assert feedback[0]["status"] == "failed" and feedback[0]["reason"] == REOFFER
    assert feedback[0]["bank_review"]["status"] == "failed"


def test_fixed_bank_verdict_is_independent_of_field_accuracy_and_empty_labels():
    items = [
        {"mid": f"m{i}", "text": "合成试算", "tab": 0, "direction": "sent",
         "gold": [{"intent": "询价", "code": "750001", "own_price": 1.8}] if i < 3 else []}
        for i in (1, 2, 3)
    ]
    results = {
        "m1": {"records": [{"intent": "询价", "code": "750001", "own_price": 1.8}]},
        "m2": {"records": [{"intent": "询价", "code": "750001", "own_price": 1.9}]},
        "m3": {"records": []},
    }
    rows = score_rows(items, results, bank_feedback={"m1": REOFFER, "m2": "其他核对意见"})
    assert [(d["status"], d["bank_review"]["status"]) for d in rows] == [
        ("passed", "failed"), ("failed", "passed"), ("extra", "passed")
    ]
    assert summary(rows)["bank_accuracy"] == 2 / 3
    assert "bank_accuracy" not in summary(score_rows(items, results))
