"""现券跨轮验收。全部消息和标准预期由匿名合成数据构造。"""

import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import parse_market_quotes

A = "968101.IB 26澄星甲01"
B = "968102.IB 26涟川乙02"
C = "968103.IB 26清溪丙03"
D = "968104.IB 26远林丁04"


def code(bond):
    return bond.partition(".")[0]


def offer(bond, price, qty):
    return f"1.23Y {bond} ofr {price} {qty}万"


def ticket(bond, price, qty):
    return f"1) {bond} {price} {qty} 12.17+0 买入 匿名卖方 出给 匿名买方"


class SessionTest(unittest.TestCase):
    """每个用例都从空会话开始，只通过消息入口推进状态。"""

    def setUp(self):
        self.state = None
        self.turn = 0

    def send(self, text, *, ours=False, **links):
        self.turn += 1
        msg = {
            "message_id": f"life-{self.turn}",
            "conversation_id": "synthetic-lifecycle",
            "message_direction": "sent" if ours else "received",
            "sender_id": "self" if ours else "peer",
            "message_time": f"2026-12-15 09:30:{self.turn:02d}",
            "raw_text": text,
            **links,
        }
        result = process_spot_message(msg, self.state)
        self.state = result["state"]
        return result

    def inquiry(self, iid):
        return next(
            item for item in self.state["inquiries"] if item["inquiry_id"] == iid
        )

    def targets(self, result):
        return [
            self.inquiry(iid)
            for iid in result["message_analysis"]["target_inquiry_ids"]
        ]

    def active(self, bond):
        return [
            item
            for item in self.state["inquiries"]
            if item["fields"]["bond_code"] == code(bond)
            and item["status"] not in ("cancelled", "expired", "filled")
            and not item.get("deal_locked")
        ]


def terms(row):
    fields = row["fields"]
    return (
        fields["bond_code"],
        fields["our_direction"],
        fields["yield_pct"],
        fields["volume_wan"],
    )


def buy(bond, price, qty):
    return code(bond), "bid", price, qty


def order(bond, price, qty):
    return f"{bond} bid {price} {qty}"


def levels(*quotes):
    return "\n".join(offer(*q) for q in quotes)


class BatchLifecycleTest(SessionTest):
    """批量承接以本轮有指向的报价为准，后续单券动作不得扩散到其他询价。"""

    def take_pair(self):
        result = self.send(levels((A, 2.43, 2100), (B, 2.34, 3200)))
        taken = self.send("这两只都收了", ours=True)
        self.assertCountEqual(
            [terms(q) for q in self.targets(taken)],
            [buy(A, 2.43, 2100), buy(B, 2.34, 3200)],
        )
        return {
            q["fields"]["bond_code"]: q["quote_id"] for q in result["quote_results"]
        }

    def close_pair(self):
        self.take_pair()
        self.send(ticket(A, 2.43, 2100))
        self.send(ticket(B, 2.34, 3200))
        self.assertEqual(
            [item["status"] for item in self.state["inquiries"]], ["filled", "filled"]
        )

    def test_done_after_a_real_batch_settles_both_inquiries_only_once(self):
        self.take_pair()
        done = self.send("done")
        self.assertCountEqual(
            [terms(d) for d in done["deal_results"]],
            [buy(A, 2.43, 2100), buy(B, 2.34, 3200)],
        )
        first_ids = {d["deal_id"] for d in done["deal_results"]}
        self.assertEqual(len(first_ids), 2)
        self.send("done")
        self.assertCountEqual([d["deal_id"] for d in self.state["deals"]], first_ids)

    def test_recent_single_quotes_replace_an_already_filled_batch(self):
        self.close_pair()
        self.send(offer(C, 2.19, 4300))
        self.send(offer(D, 2.08, 5400))
        taken = self.send("这两只都收了", ours=True)
        self.assertCountEqual(
            [terms(i) for i in self.targets(taken)],
            [buy(C, 2.19, 4300), buy(D, 2.08, 5400)],
        )

    def test_new_batch_done_must_not_replay_a_previous_oral_deal(self):
        self.take_pair()
        first = self.send("done")
        old_ids = {d["deal_id"] for d in first["deal_results"]}
        self.assertEqual(len(old_ids), 2)
        self.send(offer(C, 2.19, 4300))
        self.send(offer(D, 2.08, 5400))
        self.send("这两只都收了", ours=True)
        second = self.send("done")
        self.assertCountEqual(
            [terms(d) for d in second["deal_results"]],
            [buy(C, 2.19, 4300), buy(D, 2.08, 5400)],
        )
        self.assertTrue(
            old_ids.isdisjoint(d["deal_id"] for d in second["deal_results"])
        )
        self.assertEqual(len(self.state["deals"]), 4)

    def test_refreshed_same_bond_uses_new_quantity_and_does_not_revive_its_old_neighbor(
        self,
    ):
        self.close_pair()
        old = {d["deal_id"]: terms(d) for d in self.state["deals"]}
        self.send(offer(A, 2.19, 4300))
        self.send(offer(C, 2.08, 5400))
        self.send("这两只都收了", ours=True)
        second = self.send("done")
        self.assertCountEqual(
            [terms(d) for d in second["deal_results"]],
            [buy(A, 2.19, 4300), buy(C, 2.08, 5400)],
        )
        self.assertEqual(
            {
                d["deal_id"]: terms(d)
                for d in self.state["deals"]
                if d["deal_id"] in old
            },
            old,
        )

    def test_single_new_order_breaks_old_batch_confirmation_scope(self):
        self.take_pair()
        new_order = self.send(order(C, 2.19, 4300), ours=True)
        (current,) = self.targets(new_order)
        done = self.send("done")
        self.assertEqual(
            [(d["inquiry_id"], terms(d)) for d in done["deal_results"]],
            [(current["inquiry_id"], buy(C, 2.19, 4300))],
        )

    def test_named_done_only_confirms_the_named_bond(self):
        self.take_pair()
        result = self.send(f"{A} done")
        self.assertEqual(
            [terms(d) for d in result["deal_results"]], [buy(A, 2.43, 2100)]
        )
        self.assertEqual([terms(i) for i in self.active(B)], [buy(B, 2.34, 3200)])

    def test_quote_reference_wins_over_a_pending_batch(self):
        ids = self.take_pair()
        result = self.send("done", target_quote_id=ids[code(A)])
        self.assertEqual(
            [(d["quote_id"], terms(d)) for d in result["deal_results"]],
            [(ids[code(A)], buy(A, 2.43, 2100))],
        )
        self.assertEqual([terms(i) for i in self.active(B)], [buy(B, 2.34, 3200)])

    def test_message_reply_wins_over_a_more_recent_quote_and_batch(self):
        first = self.send(offer(A, 2.43, 2100))
        self.send(offer(B, 2.34, 3200))
        self.send("这两只都收了", ours=True)
        result = self.send("done", reply_to_message_id=first["message_id"])
        self.assertEqual(
            [terms(d) for d in result["deal_results"]], [buy(A, 2.43, 2100)]
        )

    def test_cancel_one_batch_member_then_confirm_only_the_remaining_bond(self):
        ids = self.take_pair()
        self.send("撤单", ours=True, target_quote_id=ids[code(A)])
        result = self.send("done")
        self.assertEqual(
            [terms(d) for d in result["deal_results"]], [buy(B, 2.34, 3200)]
        )
        self.assertFalse(self.active(A))

    def test_reply_to_older_order_cancels_it_without_changing_newer_order(self):
        old = self.send(order(A, 2.43, 2100), ours=True)
        new = self.send(order(B, 2.34, 3200), ours=True)
        (current,) = self.targets(new)
        result = self.send("撤单", ours=True, reply_to_message_id=old["message_id"])
        self.assertEqual(
            [(terms(i), i["status"]) for i in self.targets(result)],
            [(buy(A, 2.43, 2100), "cancelled")],
        )
        self.assertEqual(
            [(q["inquiry_id"], terms(q)) for q in self.active(B)],
            [(current["inquiry_id"], buy(B, 2.34, 3200))],
        )


class QuoteVolumeTest(SessionTest):
    """买卖交错的盘口以各侧有效分笔为准，占位、收益率和清算日期均不计入量。"""

    def market(self, body):
        rows, tail = parse_market_quotes(f"1.23Y {A} {body}")
        self.assertEqual(len(rows), 1)
        self.assertFalse(tail.strip())
        return rows[0]

    def assert_book(self, row, bid_qty, ofr_qty):
        self.assertEqual((row["bid_yield_pct"], row["bid_volume_wan"]), (2.43, bid_qty))
        self.assertEqual((row["ofr_yield_pct"], row["ofr_volume_wan"]), (2.34, ofr_qty))

    def test_leading_empty_lot_on_either_side_keeps_all_real_quantities(self):
        for index, body in enumerate(
            (
                "2.43 --*+2100* / 2.34 3200",
                "2.43 2100 / 2.34 --*+3200*",
                "2.43 --+2100 / 2.34 1100+--+2100",
            )
        ):
            with self.subTest(index=index):
                self.assert_book(self.market(body), 2100, 3200)

    def test_starred_empty_lots_can_precede_separate_and_follow_real_lots(self):
        row = self.market(
            "2.43* --*+1k*+--*+1100* / 2.34* --*+--*+2k*+1200*+--* 12.17+1"
        )
        self.assert_book(row, 2100, 3200)
        self.assertEqual(row["bid_volume_parts_wan"], [1000, 1100])
        self.assertEqual(row["ofr_volume_parts_wan"], [2000, 1200])
        self.assertEqual(row["settlement_raw"], "12.17+1")

    def test_all_empty_lots_are_missing_and_never_take_a_quantity_from_the_other_side(
        self,
    ):
        for index, (body, bid_qty, ofr_qty) in enumerate(
            (
                ("2.43 -- / 2.34 3200", None, 3200),
                ("2.43 2100 / 2.34 --", 2100, None),
                ("2.43 --*+--* / 2.34 --*+--*", None, None),
            )
        ):
            with self.subTest(index=index):
                self.assert_book(self.market(body), bid_qty, ofr_qty)

    def test_regular_interleaved_and_separate_price_volume_pairs_stay_equivalent(self):
        for index, body in enumerate(
            (
                "2.43 2100 / 2.34 3200 12.17+1",
                "2.43/2.34 --*+2100*/1100*+2100* 12.17+1",
            )
        ):
            with self.subTest(index=index):
                row = self.market(body)
                self.assert_book(row, 2100, 3200)
                self.assertEqual(row["settlement_raw"], "12.17+1")

    def test_declared_prices_keep_reference_yields_and_separate_lot_sizes(self):
        row = self.market(
            "99.43元(2.43%净价) --*+2100* / 101.34元(2.34%全价) --*+3200*"
        )
        for side, amount, reference, qty in (
            ("bid", 99.43, 2.43, 2100),
            ("ofr", 101.34, 2.34, 3200),
        ):
            with self.subTest(side=side):
                leg = row["market_prices"][side]
                self.assertEqual(
                    (leg["value"], leg["ref_yield_pct"]), (amount, reference)
                )
                self.assertEqual(leg["kind"], "N" if side == "bid" else "F")
                self.assertIsNone(row[side + "_yield_pct"])
                self.assertEqual(row[side + "_volume_wan"], qty)

    def test_mixed_net_and_yield_book_sums_all_nonempty_lots_and_preserves_clearing(
        self,
    ):
        row = self.market(
            "99.43元(2.43%净价) --*+1k*+1100* / 101.34元(2.34%) --*+2k*+1200* 12.17+1"
        )
        self.assertEqual((row["bid_volume_wan"], row["ofr_volume_wan"]), (2100, 3200))
        self.assertEqual(row["market_prices"]["bid"]["value"], 99.43)
        self.assertIsNone(row["bid_yield_pct"])
        self.assertEqual(row["ofr_yield_pct"], 2.34)
        self.assertEqual(row["settlement_raw"], "12.17+1")

    def test_existing_buy_inquiry_keeps_our_terms_and_takes_only_the_offer(self):
        self.check_counter_terms("bid", (2.34, 3200))

    def test_existing_sell_inquiry_keeps_our_terms_and_takes_only_the_bid(self):
        self.check_counter_terms("ofr", (2.43, 2100))

    def check_counter_terms(self, side, expected):
        first = self.send(f"{A} {side} 2.38 2500", ours=True)
        (inquiry,) = self.targets(first)
        self.send(f"1.23Y {A} 2.43* --*+2100* / 2.34* --*+3200* 12.17+1")
        updated = self.inquiry(inquiry["inquiry_id"])
        self.assertEqual(terms(updated), (code(A), side, 2.38, 2500))
        fields = updated["fields"]
        self.assertEqual(
            (fields["counter_yield_pct"], fields["counter_volume_wan"]), expected
        )
        self.assertEqual(
            (
                fields["counter_market_bid_volume_wan"],
                fields["counter_market_ofr_volume_wan"],
            ),
            (2100, 3200),
        )


class WrappedInquiryTest(SessionTest):
    """单券换行排版不能拆掉标的与本方报价的关联。"""

    def test_new_bond_with_price_direction_on_the_next_line_cannot_reprice_the_old_inquiry(
        self,
    ):
        previous = self.send(f"{B} ofr 2.34 3200", ours=True)
        (old,) = self.targets(previous)
        result = self.send(f"1.76Y {A}\n2.43 bid", ours=True)
        self.assertEqual(
            terms(self.inquiry(old["inquiry_id"])), (code(B), "ofr", 2.34, 3200)
        )
        self.assertEqual([terms(i) for i in self.targets(result)], [buy(A, 2.43, None)])

    def test_quoted_bond_header_and_buy_price_are_one_inquiry_even_without_history(
        self,
    ):
        result = self.send(f"1.76Y {A}\n2.43 bid", ours=True)
        self.assertEqual([terms(i) for i in self.targets(result)], [buy(A, 2.43, None)])

    def test_wrapped_sell_price_does_not_borrow_the_previous_bonds_quantity(self):
        first = self.send(order(C, 2.19, 4300), ours=True)
        (old,) = self.targets(first)
        result = self.send(f"1.76Y {A}\n2.34 ofr", ours=True)
        self.assertEqual(
            [terms(i) for i in self.targets(result)], [(code(A), "ofr", 2.34, None)]
        )
        self.assertEqual(terms(self.inquiry(old["inquiry_id"])), buy(C, 2.19, 4300))


class SameBondLevelTest(SessionTest):
    """同券独立档位、单笔续报和明确修改分别核对。"""

    def two_orders(self):
        self.send(f"{order(A, 2.43, 2100)}\n{order(A, 2.34, 3200)}", ours=True)
        self.assertCountEqual(
            [terms(i) for i in self.active(A)], [buy(A, 2.43, 2100), buy(A, 2.34, 3200)]
        )
        return {i["fields"]["yield_pct"]: i["inquiry_id"] for i in self.active(A)}

    def take_levels(self):
        market = self.send(levels((A, 2.43, 2100), (A, 2.34, 3200)))
        result = self.send("这两只都收了", ours=True)
        self.assertCountEqual(
            [terms(i) for i in self.targets(result)],
            [buy(A, 2.43, 2100), buy(A, 2.34, 3200)],
        )
        return {
            q["fields"]["ofr_yield_pct"]: q["quote_id"] for q in market["quote_results"]
        }

    def test_a_single_followup_quote_with_a_unique_target_updates_the_original_order(
        self,
    ):
        first = self.send(order(A, 2.43, 2100), ours=True)
        (old,) = self.targets(first)
        self.send(order(A, 2.34, 3200), ours=True)
        self.assertEqual(
            [(i["inquiry_id"], terms(i)) for i in self.active(A)],
            [(old["inquiry_id"], buy(A, 2.34, 3200))],
        )

    def test_explicit_price_then_size_correction_stays_on_one_order(self):
        first = self.send(order(A, 2.43, 2100), ours=True)
        (old,) = self.targets(first)
        self.send("改价2.38", ours=True)
        self.assertEqual(terms(self.inquiry(old["inquiry_id"])), buy(A, 2.38, 2100))
        self.send("量改为2500", ours=True)
        self.assertEqual(
            [(i["inquiry_id"], terms(i)) for i in self.active(A)],
            [(old["inquiry_id"], buy(A, 2.38, 2500))],
        )

    def test_explicit_correction_in_second_line_does_not_create_a_new_level(self):
        self.send(f"{order(A, 2.43, 2100)}\n{A} 改价2.38 改量2500", ours=True)
        self.assertEqual([terms(i) for i in self.active(A)], [buy(A, 2.38, 2500)])

    def test_same_message_identical_price_and_size_still_describes_two_independent_orders(
        self,
    ):
        line = order(A, 2.43, 2100)
        result = self.send(f"{line}\n{line}", ours=True)
        targets = self.targets(result)
        self.assertEqual([terms(i) for i in targets], [buy(A, 2.43, 2100)] * 2)
        self.assertEqual(len({i["inquiry_id"] for i in targets}), 2)

    def test_independent_levels_survive_when_the_bond_has_an_existing_inquiry(self):
        self.send(order(A, 2.43, 2100), ours=True)
        result = self.send(
            f"{order(A, 2.43, 2100)}\n{order(A, 2.34, 3200)}\n{order(B, 2.19, 4300)}",
            ours=True,
        )
        self.assertCountEqual(
            [terms(i) for i in self.targets(result)],
            [buy(A, 2.43, 2100), buy(A, 2.34, 3200), buy(B, 2.19, 4300)],
        )
        self.assertEqual(len(self.active(A)), 2)
        self.assertEqual([terms(i) for i in self.active(B)], [buy(B, 2.19, 4300)])

    def test_existing_inquiry_does_not_collapse_two_received_levels_into_one_transaction(
        self,
    ):
        self.send(order(A, 2.43, 2100), ours=True)
        self.send(levels((A, 2.43, 2100), (A, 2.34, 3200)))
        self.send("这两只都收了", ours=True)
        done = self.send("done")
        self.assertCountEqual(
            [terms(d) for d in done["deal_results"]],
            [buy(A, 2.43, 2100), buy(A, 2.34, 3200)],
        )
        self.assertEqual(len({d["inquiry_id"] for d in done["deal_results"]}), 2)

    def test_repeated_fresh_book_keeps_exactly_the_two_current_levels(self):
        book = levels((A, 2.43, 2100), (A, 2.34, 3200))
        self.send(book)
        fresh = self.send(book)
        self.send("这两只都收了", ours=True)
        done = self.send("done")
        self.assertCountEqual(
            [terms(d) for d in done["deal_results"]],
            [buy(A, 2.43, 2100), buy(A, 2.34, 3200)],
        )
        self.assertCountEqual(
            [d["quote_id"] for d in done["deal_results"]],
            [q["quote_id"] for q in fresh["quote_results"]],
        )

    def test_repeated_standalone_quote_does_not_duplicate_a_unique_inquiry(self):
        before = self.send(order(A, 2.38, 2500), ours=True)
        (old,) = self.targets(before)
        self.send(offer(A, 2.43, 2100))
        self.send(offer(A, 2.43, 2100))
        (current,) = self.active(A)
        self.assertEqual(current["inquiry_id"], old["inquiry_id"])
        self.assertEqual(terms(current), buy(A, 2.38, 2500))
        self.assertEqual(
            (
                current["fields"]["counter_yield_pct"],
                current["fields"]["counter_volume_wan"],
            ),
            (2.43, 2100),
        )

    def test_quantity_change_at_a_stated_price_keeps_the_other_level_intact(self):
        ids = self.two_orders()
        self.send(f"{A} 2.43 量改为2500", ours=True)
        self.assertEqual(terms(self.inquiry(ids[2.43])), buy(A, 2.43, 2500))
        self.assertEqual(terms(self.inquiry(ids[2.34])), buy(A, 2.34, 3200))

    def test_referenced_correction_can_change_only_one_level(self):
        ids = self.take_levels()
        result = self.send("改价2.38 改量2500", ours=True, target_quote_id=ids[2.43])
        self.assertEqual([terms(i) for i in self.targets(result)], [buy(A, 2.38, 2500)])
        self.assertCountEqual(
            [terms(i) for i in self.active(A)], [buy(A, 2.38, 2500), buy(A, 2.34, 3200)]
        )

    def test_cancel_by_price_and_zero_volume_leaves_other_levels_live(self):
        ids = self.two_orders()
        self.send(f"{A} bid 2.43 0", ours=True)
        self.assertEqual(self.inquiry(ids[2.43])["status"], "cancelled")
        self.assertEqual(
            [(i["inquiry_id"], terms(i)) for i in self.active(A)],
            [(ids[2.34], buy(A, 2.34, 3200))],
        )

    def test_cancel_by_quote_reference_preserves_the_unaddressed_level(self):
        ids = self.take_levels()
        self.send("撤单", ours=True, target_quote_id=ids[2.43])
        self.assertEqual([terms(i) for i in self.active(A)], [buy(A, 2.34, 3200)])
        self.assertEqual(
            [q["quote_id"] for q in self.state["quotes"] if q["status"] == "active"],
            [ids[2.34]],
        )

    def test_done_by_quote_reference_can_confirm_one_of_two_same_bond_levels(self):
        ids = self.take_levels()
        result = self.send("done", target_quote_id=ids[2.43])
        self.assertEqual(
            [(d["quote_id"], terms(d)) for d in result["deal_results"]],
            [(ids[2.43], buy(A, 2.43, 2100))],
        )
        self.assertEqual([terms(i) for i in self.active(A)], [buy(A, 2.34, 3200)])

    def test_partial_fill_is_charged_to_the_matching_level_and_not_the_latest_one(self):
        ids = self.two_orders()
        result = self.send(ticket(A, 2.43, 1100))
        (deal,) = result["deal_results"]
        self.assertEqual(deal["inquiry_id"], ids[2.43])
        # 2026-12-23 裁决：现券按实成量一次结案，不挂余量，原报量保留在成交前快照。
        self.assertEqual(deal["proposal_before_confirmation"]["volume_wan"], 2100)
        partial = self.inquiry(ids[2.43])
        self.assertEqual(partial["status"], "filled")
        self.assertEqual(
            (
                partial["fields"]["filled_volume_wan"],
                partial["fields"]["remaining_volume_wan"],
            ),
            (1100, 0),
        )
        self.assertEqual(self.inquiry(ids[2.34])["fields"]["filled_volume_wan"], 0)

    def test_interleaved_partial_fills_do_not_overfill_or_cross_link_levels(self):
        ids = self.two_orders()
        self.send(ticket(A, 2.43, 1100))
        self.send(ticket(A, 2.34, 3200))
        self.send(ticket(A, 2.43, 1000))
        # 2026-12-23 裁决：首笔 1100 结案 2.43 档，后续独立回单 1000 不再复挂已结案询价、也不跨档串挂 2.34 档。
        self.assertCountEqual(
            [(d["inquiry_id"], d["fields"]["volume_wan"]) for d in self.state["deals"]],
            [(ids[2.43], 1100), (ids[2.34], 3200), (None, 1000)],
        )
        first = next(d for d in self.state["deals"] if d["inquiry_id"] == ids[2.43])
        self.assertEqual(first["proposal_before_confirmation"]["volume_wan"], 2100)
        for price, qty in ((2.43, 1100), (2.34, 3200)):
            row = self.inquiry(ids[price])
            self.assertEqual(row["status"], "filled")
            self.assertEqual(
                (
                    row["fields"]["filled_volume_wan"],
                    row["fields"]["remaining_volume_wan"],
                ),
                (qty, 0),
            )

    def test_ticket_amendment_recomputes_only_the_referenced_fills(self):
        ids = self.two_orders()
        self.send(ticket(A, 2.43, 2100))
        original = self.send(ticket(A, 2.34, 3200))
        (target,) = original["deal_results"]
        self.send(
            "改成交量为1000", ours=True, reply_to_message_id=original["message_id"]
        )
        deals = {d["deal_id"]: d for d in self.state["deals"]}
        self.assertEqual(len(deals), 2)
        self.assertEqual(terms(deals[target["deal_id"]]), buy(A, 2.34, 1000))
        self.assertEqual(self.inquiry(ids[2.43])["fields"]["filled_volume_wan"], 2100)
        # 2026-12-23 裁决：改量只更新该笔成交与实核量，不能重新打开已结案询价（status 保持 filled，余量为 0）。
        changed = self.inquiry(ids[2.34])
        self.assertEqual(changed["status"], "filled")
        self.assertTrue(changed["deal_locked"])
        self.assertEqual(
            (
                changed["fields"]["filled_volume_wan"],
                changed["fields"]["remaining_volume_wan"],
            ),
            (1000, 0),
        )


class DealIdentityTest(SessionTest):
    """辨别消息重放、同笔确认和新的标准化成交单。"""

    def test_replayed_message_id_cannot_charge_a_partial_fill_twice(self):
        first = self.send(order(A, 2.43, 2200), ours=True)
        (current,) = self.targets(first)
        text = ticket(A, 2.43, 1100)
        original = self.send(text)
        (deal,) = original["deal_results"]
        replay = self.send(text, message_id=original["message_id"])
        self.assertFalse(replay["deal_results"])
        self.assertEqual([d["deal_id"] for d in self.state["deals"]], [deal["deal_id"]])
        # 2026-12-23 裁决：单笔一次结案（filled=1100, remaining=0），原量 2200 留存成交前快照，重放不二次核销。
        self.assertEqual(deal["proposal_before_confirmation"]["volume_wan"], 2200)
        row = self.inquiry(current["inquiry_id"])
        self.assertEqual(row["status"], "filled")
        fields = row["fields"]
        self.assertEqual(
            (fields["filled_volume_wan"], fields["remaining_volume_wan"]), (1100, 0)
        )

    def test_identical_broker_tickets_with_different_message_ids_count_once(
        self,
    ):
        result = self.send(order(A, 2.43, 2200), ours=True)
        (current,) = self.targets(result)
        text = ticket(A, 2.43, 1100)
        self.send(text)
        first = self.state['deals'][0]
        self.send(text)
        deals = self.state["deals"]
        self.assertEqual(len({d["deal_id"] for d in deals}), 1)
        self.assertEqual(deals, [first])
        self.assertEqual(first['inquiry_id'], current['inquiry_id'])
        # 2026-12-23 裁决：单笔一次结案（status='filled', remaining=0），原量 2200 留存成交前快照，重复回单只计一次。
        self.assertEqual(first["proposal_before_confirmation"]["volume_wan"], 2200)
        row = self.inquiry(current["inquiry_id"])
        self.assertEqual(row["status"], "filled")
        self.assertEqual(
            (row["fields"]["filled_volume_wan"], row["fields"]["remaining_volume_wan"]),
            (1100, 0),
        )

    def test_first_matching_broker_ticket_confirms_the_oral_deal_without_creating_another(
        self,
    ):
        self.send(order(A, 2.43, 2100), ours=True)
        (oral,) = self.send("done")["deal_results"]
        self.send(ticket(A, 2.43, 2100))
        self.assertEqual(
            [(d["deal_id"], terms(d)) for d in self.state["deals"]],
            [(oral["deal_id"], buy(A, 2.43, 2100))],
        )
        self.assertEqual(
            self.inquiry(oral["inquiry_id"])["fields"]["filled_volume_wan"], 2100
        )

    def test_second_round_same_bond_complete_order_has_its_own_inquiry_and_deal(self):
        self.send(order(A, 2.43, 2100), ours=True)
        (old,) = self.send(ticket(A, 2.43, 2100))["deal_results"]
        (new,) = self.targets(self.send(order(A, 2.34, 3200), ours=True))
        self.assertNotEqual(new["inquiry_id"], old["inquiry_id"])
        (second,) = self.send("done")["deal_results"]
        self.assertEqual(second["inquiry_id"], new["inquiry_id"])
        self.assertNotEqual(old["deal_id"], second["deal_id"])
        self.assertCountEqual(
            [terms(d) for d in self.state["deals"]],
            [buy(A, 2.43, 2100), buy(A, 2.34, 3200)],
        )

    def test_cancelling_second_round_does_not_withdraw_first_deal_or_another_bond(self):
        self.send(order(A, 2.43, 2100), ours=True)
        (old,) = self.send(ticket(A, 2.43, 2100))["deal_results"]
        new = self.send(order(A, 2.34, 3200), ours=True)
        self.send(order(C, 2.19, 4300), ours=True)
        self.send("撤单", ours=True, reply_to_message_id=new["message_id"])
        self.assertFalse(self.active(A))
        self.assertEqual([terms(i) for i in self.active(C)], [buy(C, 2.19, 4300)])
        self.assertEqual(
            [(d["deal_id"], d["status"], terms(d)) for d in self.state["deals"]],
            [(old["deal_id"], "confirmed", buy(A, 2.43, 2100))],
        )

    def test_referenced_deal_quantity_change_keeps_other_bond_and_locked_fields_unchanged(
        self,
    ):
        self.send(order(A, 2.43, 2100), ours=True)
        first = self.send(ticket(A, 2.43, 2100))
        self.send(order(B, 2.34, 3200), ours=True)
        second = self.send(ticket(B, 2.34, 3200))
        self.send("改成交量为1000", ours=True, reply_to_message_id=first["message_id"])
        first_id = first["deal_results"][0]["deal_id"]
        second_id = second["deal_results"][0]["deal_id"]
        self.assertCountEqual(
            [(d["deal_id"], terms(d)) for d in self.state["deals"]],
            [(first_id, buy(A, 2.43, 1000)), (second_id, buy(B, 2.34, 3200))],
        )


class LevelSelectionTest(SessionTest):
    """同券定档优先使用明确引用，并区分方向、价格与可成交余量。"""

    def test_ticket_with_same_price_can_identify_the_exact_remaining_quantity(self):
        self.send(f"{order(A, 2.43, 2100)}\n{order(A, 2.43, 3200)}", ours=True)
        rows = self.active(A)
        self.assertCountEqual(
            [terms(i) for i in rows], [buy(A, 2.43, 2100), buy(A, 2.43, 3200)]
        )
        selected = next(i for i in rows if i["fields"]["volume_wan"] == 2100)
        (deal,) = self.send(ticket(A, 2.43, 2100))["deal_results"]
        self.assertEqual(deal["inquiry_id"], selected["inquiry_id"])
        self.assertEqual([terms(i) for i in self.active(A)], [buy(A, 2.43, 3200)])

    def test_equal_price_and_size_do_not_override_the_ticket_direction(self):
        self.send(f"{order(A, 2.43, 2100)}\n{A} ofr 2.43 2100", ours=True)
        rows = self.active(A)
        self.assertCountEqual(
            [terms(i) for i in rows], [buy(A, 2.43, 2100), (code(A), "ofr", 2.43, 2100)]
        )
        selected = next(i for i in rows if i["fields"]["our_direction"] == "bid")
        (deal,) = self.send(ticket(A, 2.43, 2100))["deal_results"]
        self.assertEqual(deal["inquiry_id"], selected["inquiry_id"])
        self.assertEqual(
            [terms(i) for i in self.active(A)], [(code(A), "ofr", 2.43, 2100)]
        )

    def test_ambiguous_same_price_partial_fill_does_not_charge_an_arbitrary_level(self):
        self.send(f"{order(A, 2.43, 2100)}\n{order(A, 2.43, 3200)}", ours=True)
        self.assertEqual(len(self.active(A)), 2)
        (deal,) = self.send(ticket(A, 2.43, 1000))["deal_results"]
        self.assertEqual(terms(deal), buy(A, 2.43, 1000))
        self.assertIsNone(deal.get("inquiry_id"))
        self.assertEqual(
            [i["fields"]["filled_volume_wan"] for i in self.state["inquiries"]], [0, 0]
        )

    def test_unmatched_price_ticket_does_not_fill_an_existing_level_or_the_other_bond(
        self,
    ):
        self.send(
            f"{order(A, 2.43, 2100)}\n{order(A, 2.34, 3200)}\n{order(B, 2.19, 4300)}",
            ours=True,
        )
        self.assertEqual(len(self.state["inquiries"]), 3)
        (deal,) = self.send(ticket(A, 2.19, 1000))["deal_results"]
        self.assertEqual(terms(deal), buy(A, 2.19, 1000))
        self.assertIsNone(deal.get("inquiry_id"))
        self.assertEqual(
            [i["fields"]["filled_volume_wan"] for i in self.state["inquiries"]],
            [0, 0, 0],
        )

    def test_reference_beats_the_other_levels_current_price_when_amending(self):
        market = self.send(levels((A, 2.43, 2100), (A, 2.34, 3200)))
        self.send("这两只都收了", ours=True)
        selected = next(
            q for q in market["quote_results"] if q["fields"]["ofr_yield_pct"] == 2.43
        )
        before = {i["fields"]["yield_pct"]: i["inquiry_id"] for i in self.active(A)}
        self.assertEqual(set(before), {2.43, 2.34})
        self.send("改价2.34 改量2500", ours=True, target_quote_id=selected["quote_id"])
        self.assertEqual(terms(self.inquiry(before[2.43])), buy(A, 2.34, 2500))
        self.assertEqual(terms(self.inquiry(before[2.34])), buy(A, 2.34, 3200))

    def test_size_correction_without_a_level_does_not_pick_the_last_order(self):
        self.send(f"{order(A, 2.43, 2100)}\n{order(A, 2.34, 3200)}", ours=True)
        before = {i["inquiry_id"]: terms(i) for i in self.active(A)}
        self.assertCountEqual(before.values(), [buy(A, 2.43, 2100), buy(A, 2.34, 3200)])
        self.send(f"{A} 量改为2500", ours=True)
        self.assertEqual({i["inquiry_id"]: terms(i) for i in self.active(A)}, before)

    def test_cancellation_referencing_closed_order_does_not_cancel_a_later_order_for_same_bond(
        self,
    ):
        old = self.send(order(A, 2.43, 2100), ours=True)
        self.send(ticket(A, 2.43, 2100))
        self.assertEqual(self.state["inquiries"][0]["status"], "filled")
        (fresh,) = self.targets(self.send(order(A, 2.34, 3200), ours=True))
        self.send("撤单", ours=True, reply_to_message_id=old["message_id"])
        self.assertEqual(
            [(i["inquiry_id"], terms(i)) for i in self.active(A)],
            [(fresh["inquiry_id"], buy(A, 2.34, 3200))],
        )


class FractionalVolumeTest(unittest.TestCase):
    """分离式数量里的斜杠与小数点不是日期，真正的到期日和清算日也不能计入数量。"""

    def test_fractional_offer_lots_do_not_disappear_next_to_a_four_digit_bid_size(self):
        for index, sizes in enumerate(("2100/0.2亿*+1200*", "2100 / 0.2亿*+1200*")):
            with self.subTest(index=index):
                rows, _ = parse_market_quotes(
                    f"1.23Y {A} 2.43*/2.34* {sizes} 到期日2035/04/19 12.17+1"
                )
                self.assertEqual(len(rows), 1)
                fields = rows[0]
                self.assertEqual(
                    (fields["bid_volume_wan"], fields["ofr_volume_wan"]), (2100, 3200)
                )
                self.assertEqual(
                    (fields["bid_yield_pct"], fields["ofr_yield_pct"]), (2.43, 2.34)
                )
                self.assertEqual(fields["settlement_raw"], "12.17+1")

    def test_fractional_sizes_keep_net_and_full_prices_and_the_real_settlement(self):
        rows, _ = parse_market_quotes(
            f"1.23Y {A} 99.43元(2.43%净价)/101.34元(2.34%全价) 2100/1.2亿 12.17+1"
        )
        self.assertEqual(len(rows), 1)
        fields = rows[0]
        self.assertEqual(
            (fields["bid_volume_wan"], fields["ofr_volume_wan"]), (2100, 12000)
        )
        self.assertEqual(fields["market_prices"]["bid"]["value"], 99.43)
        self.assertEqual(fields["market_prices"]["ofr"]["value"], 101.34)
        self.assertEqual(fields["settlement_raw"], "12.17+1")


class BookRefreshTest(SessionTest):
    """同券行情单档重报不能覆盖另一档，明确引用也应同步到对应询价。"""

    def setUp(self):
        super().setUp()
        opening = self.send(levels((A, 2.43, 2100), (A, 2.34, 3200)))
        self.ids = {
            q["fields"]["ofr_yield_pct"]: q["quote_id"]
            for q in opening["quote_results"]
        }
        self.assertEqual(set(self.ids), {2.43, 2.34})
        self.assertEqual(len(set(self.ids.values())), 2)

    def book(self):
        return {
            q["quote_id"]: (q["fields"]["ofr_yield_pct"], q["fields"]["ofr_volume_wan"])
            for q in self.state["quotes"]
            if q["status"] == "active"
        }

    def test_repeating_first_level_preserves_the_second_level_through_batch_done(self):
        self.send(offer(A, 2.43, 2100))
        self.assertCountEqual(self.book().values(), [(2.43, 2100), (2.34, 3200)])
        self.assertEqual(self.book()[self.ids[2.34]], (2.34, 3200))
        self.send("这两只都收了", ours=True)
        done = self.send("done")
        self.assertCountEqual(
            [terms(d) for d in done["deal_results"]],
            [buy(A, 2.43, 2100), buy(A, 2.34, 3200)],
        )

    def test_ambiguous_unreferenced_refresh_cannot_overwrite_the_last_level(self):
        before = self.book()
        self.send(offer(A, 2.38, 2500))
        for quote_id, original in before.items():
            self.assertEqual(self.book().get(quote_id), original)

    def test_explicit_quote_id_maps_changed_price_and_size_to_the_addressed_level(self):
        self.send(offer(A, 2.38, 2500), target_quote_id=self.ids[2.43])
        self.assertEqual(
            self.book(), {self.ids[2.43]: (2.38, 2500), self.ids[2.34]: (2.34, 3200)}
        )

    def test_referenced_market_refresh_changes_only_the_related_counter_terms(self):
        taken = self.send("这两只都收了", ours=True)
        inquiry_ids = {
            i["fields"]["yield_pct"]: i["inquiry_id"] for i in self.targets(taken)
        }
        self.assertEqual(set(inquiry_ids), {2.43, 2.34})
        self.send(offer(A, 2.38, 2500), target_quote_id=self.ids[2.43])
        for price, qty, expected in (
            (2.43, 2100, (2.38, 2500)),
            (2.34, 3200, (2.34, 3200)),
        ):
            with self.subTest(targeted=price == 2.43):
                row = self.inquiry(inquiry_ids[price])
                self.assertEqual(terms(row), buy(A, price, qty))
                fields = row["fields"]
                self.assertEqual(
                    (fields["counter_yield_pct"], fields["counter_volume_wan"]),
                    expected,
                )
