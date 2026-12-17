"""反向发言与双方同时有报价的独立资金展示补测。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from playwright.sync_api import expect

from .browser import browser
from .checks import Checks
from .live import wait_record
from .local import history, parties
from .money import table
from .sandbox import sandbox
from .uploader import event, invoke


def verify(c, root, turn, amount, tenor, direction, own_rate, our_size, other_rate, other_size, account, tag):
    get = root.locator
    target = get("#mm-inquiries-tbody tr").filter(has=c.p.locator(f'td[data-label="期限"]:text-is("{tenor}")'))
    expect(target).to_have_count(1)
    target.click()
    iid = target.get_attribute("data-inquiry-id")
    expect(get("#mm-inquiry-id")).to_have_text(iid)
    expect(get("#mm-amount")).to_have_text(str(amount) + " 万")
    expect(get("#mm-repo-dir")).to_contain_text(direction)
    rows = table(root)
    assert len(rows) == 1
    row = rows[0]
    observed = [
        row[x] for x in ("期限", "交易方向", "我方报价", "我方报量", "对方报价", "对方报量", "本方户", "对方户")
    ]
    expected = [tenor, direction, own_rate, our_size, other_rate, other_size, "—", account]
    assert observed == expected
    assert row["发送方"] == "对方" and row["接收方"] == "我方"
    assert json.loads(get("#mm-raw-json").text_content()) == turn["engine_result"]
    if account != "—":
        expect(get("#mm-accounts")).to_contain_text(account)
        expect(get("#mm-accounts")).not_to_contain_text("本方: " + account)
    get(".money-jumps button").filter(has_text="量价").click()
    get("#mm-result-table").evaluate("e=>e.scrollIntoView({block:'end'})")
    assert get("#mm-result-table .money-scroll").evaluate("""s=>{
      const cells=s.querySelector('tbody tr').cells;
      return cells[11].getBoundingClientRect().left >= cells[0].getBoundingClientRect().right-1 &&
             cells[12].getBoundingClientRect().right <= s.getBoundingClientRect().right+1;
    }""")
    c.log("funding-side", expected=expected, actual=observed, inquiry=iid, tag=tag)
    c.shot(tag + "-terms")
    get(".money-jumps button").filter(has_text="成交").click()
    c.shot(tag + "-accounts")


def run(c, app):
    msg = "晴川1号借7D 4100万 1.53%\n瑞谷2号出14D 5200万 1.69%"
    p = c.p
    with c.case("F01", "对方发送同条两产品 → 分别点击两笔 → 核对本方反向、对方价量和对方户"):
        c.ready("#money")
        parties(c, sid="F01")
        c.send(msg, role="peer")
        turn = history(app, "money_market", "F01")[0]
        verify(c, p, turn, 4100, "7D", "出", "—", "—", "1.53%", "4100", "晴川1号", "F01-out")
        verify(c, p, turn, 5200, "14D", "借", "—", "—", "1.69%", "5200", "瑞谷2号", "F01-in")
        c.click("#btn-focus-all-money")
        assert len(table(p)) == 2
    with c.case("F02", "我方连续两笔 → 对方只改第一笔利率 → 宽表分列双方报价 → 再选第二笔"):
        parties(c, sid="F02")
        c.send("我方借7D 5100万 1.61%", role="our")
        c.send("我方借14D 6200万 1.72%", role="our")
        c.send("第一笔利率改为1.65%", role="peer")
        turn = history(app, "money_market", "F02")[2]
        verify(c, p, turn, 5100, "7D", "借", "1.61%", "5100", "1.65%", "—", "—", "F02-negotiated")
        c.get("#mm-inquiries-tbody tr").nth(1).click()
        untouched = table(p)[0]
        assert [untouched[k] for k in ("期限", "我方报价", "我方报量", "对方报价", "对方报量")] == [
            "14D",
            "1.72%",
            "6200",
            "—",
            "—",
        ]
        c.shot("F02-other")
    with c.case("F03", "联网 POST 对方发言 → 选择第二笔 → 390 像素宽度下定位对方实际报价与报量"):
        c.click("#live-enter")
        view = p.locator("#live-host")
        expect(view.locator("#live-lock")).to_have_text("仅对新消息生效")
        ack = invoke(app, event("F03", msg, sent=False))
        turn = wait_record(app, ack)["turn"]
        expect(view.locator("#mm-inquiries-tbody tr")).to_have_count(2, timeout=12000)
        p.set_viewport_size({"width": 390, "height": 844})
        verify(c, view, turn, 5200, "14D", "借", "—", "—", "1.69%", "5200", "瑞谷2号", "F03-narrow")
        view.locator("#live-exit").click()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    out = parser.parse_args().out
    out.mkdir(exist_ok=False, parents=True)
    with sandbox(out) as app, browser() as client:
        p = client.new_page(viewport={"width": 1536, "height": 1024}, locale="zh-CN")
        run(Checks(p, app.url, out), app)
        p.close()


if __name__ == "__main__":
    main()
