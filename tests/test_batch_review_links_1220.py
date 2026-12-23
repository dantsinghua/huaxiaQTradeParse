"""复核链接只接受已存在的批次编号和可选消息键。"""
from pathlib import Path
import shutil
import subprocess

import pytest

from huaxia.tester_ui_assets import render_batch_page


def _extract_batch_review_link_fn(code: str) -> str:
    start = code.index("function batchReviewLink(")
    brace_start = code.index("{", start)
    depth = 0
    for idx in range(brace_start, len(code)):
        ch = code[idx]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return code[start : idx + 1]
    raise AssertionError("未能解析 batchReviewLink 函数体")


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_batch_review_link_layout_and_keys():
    ui = Path(__file__).resolve().parents[1] / "huaxia"
    code = render_batch_page(
        (ui / "tester_batch_ui.html").read_bytes(), (ui / "tester_ui.html").read_bytes(),
    ).decode()
    parser = _extract_batch_review_link_fn(code)
    tests = """
    const assert = require('node:assert/strict');
    const id = '0123456789abcdef'.repeat(2);
    for (const hash of ['', '#money', '#es', '#spot', '#unknown']) {
      assert.equal(batchReviewLink(hash), null);
    }
    const invalidTails = ['', id.slice(1), id + '0', id + '/m0', id + '/m-1', id + '/m01', id + '/extra/m2'];
    function checkKind(res, type) {
      assert.ok(res && typeof res === 'object', 'expected object for ' + type);
      if ('money' in res) assert.equal(res.money, type === 'money');
      if ('es' in res) assert.equal(res.es, type === 'es');
      if ('fuzzy' in res) assert.equal(res.fuzzy, type === 'es');
      if ('type' in res) assert.equal(res.type, type);
      if ('kind' in res) assert.equal(res.kind, type);
      if ('tab' in res) assert.equal(res.tab, type);
      if ('domain' in res) {
        const domainMap = {spot: ['spot', 'spot_bond'], money: ['money', 'money_market'], es: ['es', 'fuzzy', 'es_fuzzy']};
        assert.ok(domainMap[type].includes(res.domain), 'unexpected domain: ' + res.domain);
      }
    }
    for (const type of ['spot', 'money']) {
      const head = '#' + type + '/';
      const base = batchReviewLink(head + id);
      checkKind(base, type);
      assert.equal(base.id, id);
      assert.equal(base.key, null);
      const withKey = batchReviewLink(head + id + '/m1377');
      checkKind(withKey, type);
      assert.equal(withKey.id, id);
      assert.equal(withKey.key, 'm1377');
      for (const tail of invalidTails) {
        const bad = batchReviewLink(head + tail);
        checkKind(bad, type);
        assert.equal(bad.id, null);
        assert.equal(bad.key, null);
      }
    }
    const esBase = batchReviewLink('#es/' + id);
    checkKind(esBase, 'es');
    assert.equal(esBase.id, id);
    assert.equal(esBase.key, null);
    assert.ok(
      esBase.type === 'es' || esBase.kind === 'es' || esBase.tab === 'es' ||
      esBase.es === true || esBase.fuzzy === true ||
      ['es', 'fuzzy', 'es_fuzzy'].includes(esBase.domain),
      'es review link must explicitly identify es/fuzzy domain: ' + JSON.stringify(esBase)
    );
    const esWithKey = batchReviewLink('#es/' + id + '/m12');
    checkKind(esWithKey, 'es');
    assert.equal(esWithKey.id, id);
    assert.equal(esWithKey.key, 'm12');
    for (const tail of invalidTails) {
      const badEs = batchReviewLink('#es/' + tail);
      checkKind(badEs, 'es');
      assert.equal(badEs.id, null);
      assert.equal(badEs.key, null);
    }
    assert.notDeepEqual(batchReviewLink('#spot/' + id), batchReviewLink('#money/' + id));
    assert.notDeepEqual(batchReviewLink('#spot/' + id), batchReviewLink('#es/' + id));
    assert.notDeepEqual(batchReviewLink('#money/' + id), batchReviewLink('#es/' + id));
    """
    subprocess.run(["node", "-e", parser + "\n" + tests], check=True, capture_output=True, timeout=15)
