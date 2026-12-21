"""当轮提示使用工作流已返回的数据，不从历史询价补取。"""
from pathlib import Path
import shutil
import subprocess
import textwrap

import pytest

from huaxia.tester_ui_assets import render_batch_page


ROOT = Path(__file__).resolve().parents[1]


def _views():
    base = ROOT / "huaxia"
    main = (base / "tester_ui.html").read_bytes()
    yield main.decode()
    yield render_batch_page((base / "tester_batch_ui.html").read_bytes(), main).decode()
    yield (ROOT / "frontend/js/app.js").read_text(encoding="utf-8")


def _renderer(source):
    start = source.index("function renderTurnNotices(")
    end = source.index("function renderTurnResult(", start)
    return textwrap.dedent(source[source.rfind("\n", 0, start) + 1:end]).strip()


def test_turn_notices_use_one_presentation_contract():
    sources = list(_views())
    assert len({_renderer(source) for source in sources}) == 1
    for source in sources:
        assert "renderTurnNotices(turn, prefix," in source.split("function renderTurnResult(", 1)[1]
    for markup in [*sources[:2], (ROOT / "frontend/index.html").read_text(encoding="utf-8")]:
        for domain in ("spot", "mm"):
            assert markup.count(f'id="{domain}-notices"') == 1


def test_product_names_keep_spacing_in_deal_cards():
    sources = list(_views())
    for source in [*sources[:2], (ROOT / "frontend/css/aurora.css").read_text(encoding="utf-8")]:
        rule = source.split(".spot-deals-stack .meta-box-value {", 1)[1].split("}", 1)[0]
        assert "white-space: pre-wrap" in rule
        assert "overflow-wrap: anywhere" in rule


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_notices_show_affected_object_and_clear_on_turn_change():
    program = """
        const assert = require('node:assert/strict');
        class Element {
          constructor() { this.children = []; this.textContent = ''; }
          set innerHTML(_) { throw Error('raw markup'); }
          append(...items) { this.children.push(...items); }
          replaceChildren(...items) { this.children = [...items]; }
          text() { return this.textContent + this.children.map(n => n.text()).join(''); }
        }
        const boxes = {'spot-notices': new Element(), 'mm-notices': new Element()};
        const document = {createElement: () => new Element()};
        const root = {getElementById: id => boxes[id]};
        const issue = {reason:'<plain>', code:'NOTICE', target_ref:'one'};
        const items = [issue, issue, {...issue, target_ref:'two'}, 'note', null, {}, 123];
        renderTurnNotices({engine_result:{issues:items, processing_status:'needs_clarification'}}, 'spot', root);
        const txt = boxes['spot-notices'].text();
        for (const s of ['one','two','待澄清','note','NOTICE']) assert(txt.includes(s));
        assert.equal(txt.split('<plain>').length, 3);
        assert(!txt.includes('[object Object]'));
        const noReason = {code:'DEAL_VOLUME_CONFLICT', deal_id:'three'};
        renderTurnNotices({engine_result:{issues:[noReason]}}, 'spot', root);
        assert(boxes['spot-notices'].text().includes('成交量有冲突'));
        assert(boxes['spot-notices'].text().includes('three'));
        assert(!boxes['spot-notices'].text().includes('one'));
        renderTurnNotices({ui_view:{issues:['fallback']}}, 'mm', root);
        assert(boxes['mm-notices'].text().includes('fallback'));
        renderTurnNotices({engine_result:{issues:[]},ui_view:{issues:['stale']}}, 'spot', root);
        assert.equal(boxes['spot-notices'].text(), '');
        renderTurnNotices({}, 'mm', root);
        assert.equal(boxes['mm-notices'].text(), '');
    """
    subprocess.run(
        ["node", "-e", _renderer(next(_views())) + "\n" + program],
        check=True, capture_output=True, timeout=15,
    )
