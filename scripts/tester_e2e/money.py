"""以独立合成预期核对询价列表、正文来源、上方详情、下方宽表、业务行及原始 JSON。"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace

from playwright.sync_api import expect

from .live import wait_record
from .local import history, parties
from .uploader import event, invoke


@dataclass(frozen=True)
class Expected:
    term: str
    amount: int
    rate: str
    direction: str = "借"
    account: str = ""
    version: int = 1

    @property
    def repo(self):
        return "正回购" if self.direction == "借" else "逆回购"

    @property
    def text(self):
        return f"{self.account or '我方'}{self.direction}{self.term} {self.amount}万 {self.rate}%"


DIFFERENT = [
    Expected("7D", 5100, "1.61"),
    Expected("14D", 6200, "1.72", "出"),
    Expected("21D", 7300, "1.83"),
]
PAIR = [Expected("7D", 4100, "1.53", account="春和一号"), Expected("14D", 5200, "1.69", account="秋实二号")]
SAME_TERM = [
    replace(exp, term="7D", direction="借", account=name)
    for exp, name in zip(DIFFERENT, ("青云稳健21号", "星河稳健22号", "晨光稳健23号"), strict=True)
]
TWO = "\n".join(r.text for r in PAIR)
DOMAIN = "money_market"


def table(root):
    return root.locator("#mm-result-table").evaluate("""panel => {
        const labels = Array.from(panel.querySelectorAll('thead th'), x=>x.textContent);
        return [...panel.querySelectorAll('tbody tr[data-kind=actual]')].map(row =>
          Object.fromEntries(Array.from(row.cells,(td, i)=>[labels[i],td.textContent])));
    }""")


def select(c, root, expected, source, *, by_keyboard=False, lower=False, screen=None):
    get = root.locator
    # 使用独立预期的金额定位，禁止用前端列表下标推断后端顺序。
    row = get("#mm-inquiries-tbody tr").filter(
        has=c.p.locator(f'td[data-label="金额(万)"]:text-is("{expected.amount}")')
    )
    expect(row).to_have_count(1)
    ident = row.get_attribute("data-inquiry-id")
    assert ident
    if lower:
        get(f'#mm-result-table tr[data-owner="{ident}"]').first.press("Enter")
    elif by_keyboard:
        row.locator("button").press("Enter")
    else:
        row.locator('td[data-label="方向"]').click()
    expect(get("#mm-inquiries-tbody tr.focused")).to_have_count(1)
    expect(row.locator("button")).to_have_attribute("aria-pressed", "true")
    expect(get("#btn-focus-all-money")).to_have_attribute("aria-pressed", "false")
    expect(get("#mm-inquiry-id")).to_have_text(ident)
    expect(get("#mm-tenor")).to_have_text(expected.term)
    expect(get("#mm-repo-dir")).to_contain_text(expected.repo)
    expect(get("#mm-amount")).to_have_text(f"{expected.amount} 万")
    expect(get("#mm-rate")).to_have_text(expected.rate + "%")
    expect(get("#mm-intent-cn")).to_have_text("v" + str(expected.version))
    expect(get("#mm-inquiry-source")).to_contain_text("#" + str(source["turn_no"]))
    expect(get("#mm-turn-indicator")).to_contain_text("详情来源 #" + str(source["turn_no"]))
    expect(get("#mm-json-title")).to_contain_text("来源消息 #" + str(source["turn_no"]))
    assert get("#mm-result-table").get_attribute("data-scope") == ident
    linked = source["ui_view"]["money_row_links"]
    original = source["ui_view"]["money_rows"]
    assert len(linked) == len(original)
    reference = [rec for rec, link in zip(original, linked, strict=True) if link["inquiry_id"] == ident]
    visible = table(root)
    assert len(visible) == len(reference) == 1
    data = visible[0]
    assert len(data) == 23
    assert data["发送方"] == "我方" and data["接收方"] == "对方"
    assert data["序号"] == str(source["turn_no"])
    assert data["消息内容"] == source["message"]["raw_text"]
    assert data["期限"] == expected.term and data["交易方向"] == expected.direction
    assert data["回购方向"] == expected.repo
    assert data["我方报价"] == expected.rate + "%" and data["我方报量"] == str(expected.amount)
    assert data["对方报价"] == data["对方报量"] == "—"
    assert data["本方户"] == (expected.account or "—")
    if expected.account:
        expect(get("#mm-accounts")).to_contain_text(expected.account)
    # 核对所有 23 列显示值的来源，额外独立校验价格、方向、数量和账户。
    for label, actual in data.items():
        value = reference[0][label]
        normal = "—" if value is None or value == "" else str(value)
        if isinstance(value, (float, int)):
            normal = f"{value:g}"
        if normal != "—" and label in ("我方报价", "对方报价", "成交价格", "折扣"):
            normal += "%"
        assert actual == normal, label
    original_json = json.loads(get("#mm-raw-json").text_content())
    assert original_json == source["engine_result"]
    assert original_json["message_id"] == source["message"]["message_id"]
    c.log(
        "inquiry",
        source_turn=source["turn_no"],
        inquiry=ident,
        fields=len(data),
        tenor=data["期限"],
        direction=data["交易方向"],
        rate=data["我方报价"],
        amount=data["我方报量"],
        version=expected.version,
        json_match=True,
        picture=screen or "",
    )
    expected_rows = [r for r in (source.get("business_rows") or []) if r.get("inquiry_id") == ident]
    actual_rows = get("#mm-biz-tbody tr")
    assert actual_rows.count() == len(expected_rows)
    for biz in actual_rows.all():
        expect(biz).to_contain_text(ident)
        expect(biz).to_contain_text(expected.term)
    for cell in row.locator('td[data-label="方向"],td[data-label="利率"],td[data-label="金额(万)"]').all():
        assert cell.evaluate("""td=>{const r=document.createRange();r.selectNodeContents(td);
            return r.getClientRects().length===1 && td.scrollWidth<=td.clientWidth+1;}""")
    if screen:
        get("#mm-inquiry-detail").evaluate("x=>x.scrollIntoView({block:'start'})")
        c.shot(screen + "-top")
        for label, suffix in [("量价", "price"), ("成交", "accounts")]:
            get(".money-jumps button").filter(has_text=label).click()
            get("#mm-result-table").evaluate("x=>x.scrollIntoView({block:'end'})")
            if label == "量价":
                assert get("#mm-result-table .money-scroll").evaluate("""s=>{
                  const cells = s.querySelector('tbody tr').cells;
                  return cells[9].getBoundingClientRect().left >= cells[0].getBoundingClientRect().right - 1 &&
                    cells[10].getBoundingClientRect().right <= s.getBoundingClientRect().right + 1;
                }""")
            c.shot(screen + "-" + suffix)
        if expected_rows:
            get("#mm-biz-card").evaluate("x=>x.scrollIntoView({block:'center'})")
            c.shot(screen + "-business")
    return ident


def run(c, app):
    p = c.p
    c.ready("#money")
    c.get("#auto-flip-role").uncheck()

    def series(sid, values):
        parties(c, sid=sid)
        for exp in values:
            c.send(exp.text, role="our")
        snapshots = history(app, DOMAIN, sid)
        assert len(snapshots) == len(values)
        expect(c.get("#mm-inquiries-tbody tr")).to_have_count(len(values))
        return snapshots

    with c.case("M01", "三轮各一笔 → 正逆回购交替 → 点击 2、1、3 → 对齐 23 列、业务行、来源与整轮 JSON"):
        snaps = series("M01", DIFFERENT)
        before = c.requests["POST", "/api/messages/parse"]
        for index in (1, 0, 2):
            select(c, p, DIFFERENT[index], snaps[index], by_keyboard=not index, screen="M01-" + str(index + 1))
            expect(c.get("#chat-list .bond-focused")).to_have_count(1)
            expect(c.get("#chat-list .bond-focused .msg-bubble")).to_have_text(DIFFERENT[index].text)
        c.click("#btn-focus-all-money")
        expect(c.get("#mm-inquiries-tbody .focused")).to_have_count(0)
        assert table(p)[0]["序号"] == "3"
        assert c.requests["POST", "/api/messages/parse"] == before
    with c.case("M02", "同一条两笔不同产品 → 下表回车反向定位第 2 笔 → 第 1 笔 → 恢复两笔"):
        parties(c, sid="M02")
        c.send(TWO, role="our")
        snap = history(app, DOMAIN, "M02")[0]
        expect(c.get("#mm-inquiries-tbody tr")).to_have_count(2)
        assert len(table(p)) == 2
        c.shot("M02-both")
        b = select(c, p, PAIR[1], snap, lower=True, screen="M02-second")
        a = select(c, p, PAIR[0], snap, screen="M02-first")
        assert a != b
        c.get("#mm-inquiries-tbody tr.focused").click()
        assert len(table(p)) == 2
        expect(c.get("#btn-focus-all-money")).to_have_attribute("aria-pressed", "true")
    with c.case("M03", "只改第一笔 → 第一笔 v2、第二笔 v1 → 回看原消息 → 第一笔原量 v1"):
        c.send("第一笔改到4600万", role="our")
        modified = history(app, DOMAIN, "M02")[1]
        assert select(c, p, replace(PAIR[0], amount=4600, version=2), modified, screen="M03-modified") == a
        assert select(c, p, PAIR[1], snap) == b
        expect(c.get("#mm-amend-card")).to_be_hidden()
        c.get("#chat-list .msg-row").first.click()
        assert select(c, p, PAIR[0], snap, screen="M03-historical") == a
        expect(c.get("#mm-inquiries-tbody")).not_to_contain_text("4600")
    with c.case("M04", "三个同为 7D 的产品 → 修改第二笔 → 按完整编号内外核对 → 再点首末两笔"):
        snaps = series("M04", SAME_TERM)
        c.send("第二笔改为6800万", role="our")
        update = history(app, DOMAIN, "M04")[-1]
        key = select(c, p, replace(SAME_TERM[1], amount=6800, version=2), update, screen="M04-middle")
        assert key == snaps[1]["ui_view"]["inquiry_id"]
        for n in (0, 2):
            assert select(c, p, SAME_TERM[n], snaps[n]) == snaps[n]["ui_view"]["inquiry_id"]
    with c.case("M05", "三笔中的 14D 单独验券 → 选择 7D 隐藏无关券 → 回到 14D 显示对应券 → 返回本轮"):
        snaps = series("M05", DIFFERENT)
        c.send("14D那笔验券 110066.IB", role="our")
        expect(c.get("#mm-collateral-card")).to_be_visible()
        select(c, p, DIFFERENT[0], snaps[0])
        expect(c.get("#mm-collateral-card")).to_be_hidden()
        expect(c.get("#mm-collateral-tbody")).to_be_empty()
        c.get("#mm-inquiries-tbody tr").nth(1).click()
        expect(c.get("#mm-collateral-card")).to_be_visible()
        expect(c.get("#mm-collateral-tbody")).to_contain_text("110066")
        rows = table(p)
        assert len(rows) == 1 and rows[0]["期限"] == "14D" and rows[0]["债券代码"] == "110066.IB"
        c.get("#mm-collateral-card").scroll_into_view_if_needed()
        c.shot("M05-collateral")
        c.click("#btn-focus-all-money")
        assert table(p) == rows
    with c.case("M06", "联网连续三笔 → 选择第二笔暂停跟随 → 另一笔更新不抢焦点 → 定位最新和历史"):
        c.click("#live-enter")
        view = p.locator("#live-host")
        get = view.locator
        expect(get("#live-mode-money_market")).to_be_enabled()
        packets = [invoke(app, event(f"mm-{n}", exp.text, seq=n)) for n, exp in enumerate(DIFFERENT, 1)]
        current = [wait_record(app, ack)["turn"] for ack in packets]
        expect(get("#mm-inquiries-tbody tr")).to_have_count(3, timeout=12000)
        select(c, view, DIFFERENT[1], current[1], screen="M06-live")
        expect(get("#live-follow")).to_have_attribute("aria-pressed", "true")
        effect = invoke(app, event("mm-4", "第三笔改为7600万", seq=4))
        changed = wait_record(app, effect)
        fourth = get('[data-message-id="mm-4"]')
        expect(fourth).to_have_attribute("data-sequence", str(changed["seq"]), timeout=10000)
        expect(get("#chat-list .bond-dim")).to_have_count(3)
        assert table(view)[0]["我方报量"] == "6200"
        expect(get("#live-selected")).to_contain_text("mm-3")
        c.shot("M06-still-second")
        get("#live-follow").click()
        expect(get("#live-selected")).to_contain_text("mm-4")
        assert table(view)[0]["我方报量"] == "7600"
        get('[data-message-id="mm-3"]').click()
        select(c, view, DIFFERENT[2], current[2], screen="M06-earlier")
        get("#live-exit").click()
    with c.case("M07", "切换窄屏 → 逐笔选择 → 账户、押券、量价横向定位 → 清空不留历史"):
        parties(c, sid="M01")
        snapshots = history(app, DOMAIN, "M01")
        for width in (390, 1366, 1920):
            p.set_viewport_size({"width": width, "height": 900})
            select(c, p, DIFFERENT[1], snapshots[1], screen="M07-" + str(width))
            c.click("#btn-focus-all-money")
            assert c.get("#mm-inquiries-wrap .table-scroll").evaluate("e=>e.scrollWidth<=e.clientWidth+1")
        c.click("#btn-reset")
        expect(c.get("#mm-inquiries-wrap")).to_be_hidden()
        expect(c.get("#mm-result-table")).to_have_count(0)
        expect(c.get("#mm-inquiry-id")).to_have_text("—")
    with c.case("M08", "一条两产品一借一出 → 逐笔切换 → 仅出资一笔满足本地默认条件 → 核对关联成交与对方空值"):
        p.set_viewport_size({"width": 1440, "height": 960})
        parties(c, sid="M08")
        pair = [Expected("7D", 4100, "1.53", account="晴川1号"), Expected("14D", 5200, "1.69", "出", "瑞谷2号")]
        c.send("\n".join(i.text for i in pair), role="our")
        origin = history(app, DOMAIN, "M08")[0]
        assert [r["期限"] for r in table(p)] == ["7D", "14D"]
        assert [r["意图"] for r in table(p)] == ["询价", "成交"]
        expect(c.get("#chat-list")).to_contain_text("本轮 2 笔询价")
        expect(c.get("#mm-intent-cn")).not_to_contain_text("DEAL_CONFIRMED")
        expect(c.get("#mm-missing-hint")).not_to_contain_text("[object Object]")
        select(c, p, pair[0], origin, screen="M08-borrow")
        expect(c.get("#mm-deal-card")).to_be_hidden()
        expect(c.get("#mm-repo-deals-card")).to_be_hidden()
        assert table(p)[0]["成交价格"] == "—"
        picked = select(c, p, pair[1], origin, screen="M08-lend")
        expect(c.get("#mm-deal-tbody")).to_contain_text(picked)
        assert table(p)[0]["成交价格"] == "1.69%"
        assert table(p)[0]["成交量"] == "5200"
        for entry in c.get("#mm-biz-tbody tr").all():
            assert entry.locator("td").nth(3).inner_text().replace(" ", "").replace("\n", "") == "--/--"
        c.get("#mm-deal-card").scroll_into_view_if_needed()
        c.shot("M08-only-linked-deal")
        c.click("#btn-focus-all-money")
        assert len(table(p)) == 2
    with c.case("M09", "无户行情与正式询价分层 → 单行两档、先价后量、多种分隔、反向报价 → 验证原有顺序"):
        for i, (text, expected) in enumerate(
            [
                ("我方出14D 6200万 1.72% 7D 3800万 1.58%", ("出", "出")),
                ("我方出14D 1.72% 6200万，7D 1.58% 3800万", ("出", "出")),
                ("我方出14D 6200万 1.72%\n我方借7D 3800万 1.58%", ("出", "借")),
            ]
        ):
            parties(c, sid="M09-" + str(i))
            c.send(text, role="our")
            actual = table(p)
            assert [r["期限"] for r in actual] == ["14D", "7D"]
            assert [r["我方报价"] for r in actual] == ["1.72%", "1.58%"]
            assert [r["我方报量"] for r in actual] == ["6200", "3800"]
            assert tuple(r["交易方向"] for r in actual) == expected
            expect(c.get("#mm-inquiries-wrap")).to_be_hidden()
            expect(c.get("#mm-quotes-tbody tr")).to_have_count(2)
            c.get(".money-jumps button").filter(has_text="量价").click()
            c.shot("M09-quotes-" + str(i))
    with c.case("M10", "首行给出唯一产品和方向 → 其余行补期限价量 → 同户三档彼此独立"):
        parties(c, sid="M10")
        c.send("春和一号借7D 4100万 1.53%\n借14D 5200万 1.69%\n21D 8300万 1.79%", role="our")
        origin = history(app, DOMAIN, "M10")[0]
        assert len(table(p)) == 3
        select(c, p, replace(PAIR[1], account="春和一号"), origin, screen="M10-shared")
        expect(c.get("#mm-inquiries-tbody tr")).to_have_count(3)
