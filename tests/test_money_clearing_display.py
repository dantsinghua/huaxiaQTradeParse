"""清算速度相同，日期不同的两笔不应在右侧详情中显示为相同清算。"""
from huaxia.msg_receiver_service import build_money_ui_view, build_spot_ui_view


def test_show_each_settlement_basis_without_borrowing_the_focus_date():
    message = dict(message_id="m3", message_direction="received", message_time="2026-12-21T09:20:00+08:00",
                   raw_text="两笔分别核对清算", conversation_id="session-1")
    inquiries, trades = [], []
    for idx, (word, date) in enumerate([("今天+0", "2026-12-21"), ("明天+0", "2026-12-22")], 1):
        fields = dict(funding_direction="借", tenor="7D", rate_pct=1.7, amount_wan=idx * 500,
                      settlement_speed="T+0", settlement_raw=word, settlement_base_date=date)
        inquiries.append(dict(inquiry_id=f"i{idx}", status="confirmed", fields=fields))
        trades.append(dict(inquiry_id=f"i{idx}", deal_id=f"d{idx}", status="confirmed", fields=fields))
    result = dict(current_results=inquiries, deal_results=trades, money_rows=[],
                  state=dict(inquiries=inquiries, deals=trades, focus_id="i2"))
    view = build_money_ui_view(message, result, 8)
    for key in ("money_inquiries", "repo_deals"):
        assert [(item["settlement_speed"], item["settlement_raw"], item["settlement_base_date"])
                for item in view[key]] == [
                    ("T+0", "今天+0", "2026-12-21"), ("T+0", "明天+0", "2026-12-22")]
    focus = next(item for item in inquiries if item["inquiry_id"] == view["inquiry_id"])
    assert view["settlement_base_date"] == focus["fields"]["settlement_base_date"]
    assert view["settlement_raw"] == focus["fields"]["settlement_raw"]


def test_old_settlement_speed_stays_valid_without_date():
    message = dict(message_id="m2", message_direction="sent", raw_text="交割", conversation_id="s")
    inquiry = dict(inquiry_id="i1", fields={"settlement_speed": "T+1"})
    view = build_money_ui_view(message, dict(current_results=[inquiry], money_rows=[]), 1)
    assert view["settlement_speed"] == "T+1"
    assert not view.get("settlement_base_date") and not view.get("settlement_raw")


def test_empty_entity_projection_must_not_claim_a_local_master_source():
    message = dict(message_id="m1", message_direction="sent", raw_text="早", conversation_id="s")
    for render in (build_spot_ui_view, build_money_ui_view):
        view = render(message, {"money_rows": []}, 1)
        assert view["es_entities"]["driver"] == "raw"
        assert not view["es_entities"]["items"]
        for driver in ("es-http", "workflow-snapshot", "es-local-index"):
            actual = render(message, {"money_rows": []}, 1, es_entities={"driver": driver, "count": 0})
            assert actual["es_entities"]["driver"] == driver
