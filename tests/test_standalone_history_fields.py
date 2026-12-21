"""独立脚本再次投送同一份消息时，历史列与跑批页面一致。"""
from huaxia.terminal_messages import history_message
from scripts.run_money_batch import _core_message


def test_receiver_envelope_keeps_timestamp_and_only_money_route_metadata():
    route = dict(domain="money_market", target_parser="repo_parser", matched_layer="L1_EXPLICIT",
                 confidence=1, signals=[], reason="test", collector_id="local")
    message = dict(message_id="one", source_account_id="self", conversation_id="dm", sender_id="self",
                   raw_text="我方借 7D", message_time="2025-07-01T09:00:00+08:00", message_direction="sent",
                   send_time_ms=1751331600000, route_decision=route)
    filtered = _core_message(dict(message, expected={"v": 2}, route_decision=dict(route, gold=True)))
    assert filtered == message
    other = _core_message(dict(message, route_decision=dict(route, domain="spot_bond")))
    assert "route_decision" not in other


def test_historical_projection_keeps_link_not_other_columns_or_originals():
    data = dict(message_id="two", source_account_id="self", conversation_id="dm", sender_id="self",
                raw_text="说明", message_time="2025-07-01T09:05:00+08:00", message_direction="sent",
                content_type="mixed", conversation_type="single", source_text_complete=True,
                reply_to_message_id="one", route_decision={}, original_images=[{}], expected={"v": 2})
    assert history_message(data, legacy=True) == history_message(data)
    assert history_message({"raw_text": "说明", "expected": {}}, legacy=True) == {"raw_text": "说明"}
