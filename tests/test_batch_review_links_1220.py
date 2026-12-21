"""复核链接只接受已存在的批次编号和可选消息键。"""
from pathlib import Path
import shutil
import subprocess

import pytest

from huaxia.tester_ui_assets import render_batch_page


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_batch_review_link_layout_and_keys():
    ui = Path(__file__).resolve().parents[1] / "huaxia"
    code = render_batch_page(
        (ui / "tester_batch_ui.html").read_bytes(), (ui / "tester_ui.html").read_bytes(),
    ).decode()
    start = code.index("function batchReviewLink(")
    parser = code[start:code.index("const initialReview", start)]
    tests = """
    const assert = require('node:assert/strict');
    const id = '0123456789abcdef'.repeat(2);
    for (const hash of ['', '#money', '#es', '#spot', '#unknown']) {
      assert.equal(batchReviewLink(hash), null);
    }
    for (const type of ['spot', 'money']) {
      const head = '#' + type + '/';
      const money = type === 'money';
      assert.deepEqual(batchReviewLink(head + id), {id,money,key:null});
      assert.deepEqual(batchReviewLink(head + id + '/m1377'), {id,money,key:'m1377'});
      for (const tail of ['', id.slice(1), id+'0', id+'/m0', id+'/m-1', id+'/m01', id+'/extra/m2']) {
        assert.deepEqual(batchReviewLink(head + tail), {money,id:null,key:null});
      }
    }
    """
    subprocess.run(["node", "-e", parser + tests], check=True, capture_output=True, timeout=15)
