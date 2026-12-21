"""长会话分页与现行会话段、业务域、运行编号绑定。"""
from pathlib import Path
import shutil
import subprocess
import textwrap

import pytest

from huaxia.persistence import UnifiedRelationalStore


@pytest.fixture
def store(tmp_path):
    db = UnifiedRelationalStore.from_sqlite(tmp_path / "history.sqlite3")
    try:
        yield db
    finally:
        db.close()


def _write(store, n, *, sid="s", domain="spot_bond", epoch="", drafts=None):
    timestamp = "2025-09-01T12:00:00+08:00"
    message = dict(message_id=f"m{n}", message_time=timestamp, raw_text=str(n),
                   message_direction="received", conversation_id=sid)
    run_id = f"r-{sid}-{domain}-{n}"
    store.record_turn_and_outbox(
        session_id=sid, domain=domain, session_epoch=epoch, turn_no=n, total_turns=n, state={},
        our_party="A", counterparty="B", history=[], states_by_date={}, histories_by_date={},
        created_at=timestamp, updated_at=timestamp, execution_engine="dify-http:" + run_id,
        message=message, ui_view={"turn_no": n}, engine_result={"business_rows": []},
        parser_trace={"workflow_run_id": run_id, "workflow_id": "test-flow"},
        outbox_drafts=drafts,
    )


def test_earlier_turns_keep_every_run_id_and_stable_boundaries(store):
    for i in range(1, 404):
        _write(store, i)
    newest = store.load_session("spot_bond", "s")
    turns = newest["turns"]
    assert len(turns) == 200 and turns[0]["turn_no"] == 204
    _write(store, 404)
    for count, more in [(100, True), (100, True), (3, False)]:
        page = store.load_earlier_turns("spot_bond", "s", "", turns[0]["turn_no"])
        assert page["has_earlier"] is more and len(page["turns"]) == count
        assert page["turns"][-1]["turn_no"] + 1 == turns[0]["turn_no"]
        turns = page["turns"] + turns
    assert [t["turn_no"] for t in turns] == list(range(1, 404))
    assert [t["workflow_run_id"] for t in turns] == [f"r-s-spot_bond-{i}" for i in range(1, 404)]
    assert all(t["ui_view"]["turn_no"] == t["turn_no"] for t in turns)
    assert store.load_session("spot_bond", "s")["total_turns"] == 404


def test_equal_time_drafts_keep_source_order_in_recent_and_earlier_pages(store):
    order = ["z", "a", "p"]
    for n in (1, 2):
        _write(store, n, drafts=[
            dict(delivery_id=f"out-{n}-{k}", route="deal", status="recorded_dry_run", payload={"key": k})
            for k in order
        ])
    recent = store.load_session("spot_bond", "s")
    previous = store.load_earlier_turns("spot_bond", "s", "", 2)
    for turn in [*recent["turns"], *previous["turns"]]:
        assert [item["payload"]["key"] for item in turn["downstream_deliveries"]] == order


@pytest.mark.parametrize("domain", ["spot_bond", "money_market"])
def test_earlier_turns_never_cross_reset_or_another_session(store, domain):
    for sid in ("s", "other"):
        for n in (1, 2):
            _write(store, n, sid=sid, domain=domain)
    assert store.load_earlier_turns(domain, "absent", "", 2) is None
    assert store.load_earlier_turns(domain, "s", "old", 2) is None
    assert store.load_earlier_turns(domain, "s", "", 3) is None
    assert store.reset_session(domain, "s", "1234abcd", purge=False)
    for n in (1, 2):
        _write(store, n, domain=domain, epoch="1234abcd")
    assert store.load_earlier_turns(domain, "s", "", 2) is None
    page = store.load_earlier_turns(domain, "s", "1234abcd", 2)
    assert page["session_id"] == "s" and page["domain"] == domain
    assert page["session_epoch"] == "1234abcd" and not page["has_earlier"]
    only, = page["turns"]
    assert only["session_id"] == "s" and only["session_epoch"] == "1234abcd"
    assert store.load_earlier_turns(domain, "other", "", 2)["turns"][0]["session_id"] == "other"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_browser_prepend_keeps_selection_and_ignores_a_late_page():
    code = []
    for filename in ("huaxia/tester_ui.html", "frontend/js/app.js"):
        source = (Path(__file__).resolve().parents[1] / filename).read_text(encoding="utf-8")
        end = source.index("async function loadSessionHistory()")
        start = source.rindex("\n", 0, source.index("function validHistoryPage("))
        code.append(textwrap.dedent(source[start:end]).strip())
    assert code[0] == code[1]
    checks = """
    const assert = require('node:assert/strict');
    const button = {}, box = {scrollTop:5, scrollHeight:30};
    const controls = {'history-earlier':button, 'session-id':{value:'s'}, 'chat-list':box, 'send-hint':{}};
    const document = {getElementById: k => controls[k]};
    const currentDomain = 'spot_bond', loadedSessionKey = 'spot_bond::s', isBusy = false;
    let loadSeq = 2, selectedTurnIdx = 1;
    const mk = n => ({message:{message_id:'m'+n},domain:currentDomain,session_id:'s',session_epoch:'',turn_no:n});
    const sessionTurns = [mk(3), mk(4)], first = sessionTurns[0], selected = sessionTurns[1];
    const data = {domain:currentDomain, session_id:'s', session_epoch:'', turns:[mk(1),mk(2)], has_earlier:false};
    for (const change of [{session_id:'other'},{domain:'money_market'},{session_epoch:'new'},
      {has_earlier:true},{turns:[]},{turns:[mk(1),mk(1)]},{turns:[mk(2),mk(1)]},
      {turns:[mk(1),{...mk(2),session_id:'x'}]},
      {turns:[mk(1),{...mk(2),session_epoch:'x'}]}]) {
      assert.equal(validHistoryPage({...data,...change}, first),false);
    }
    let answer, requests = 0;
    function fetchEarlierTurns() { requests++; return new Promise(resolve=>{answer=resolve;}); }
    function renderChatList() { box.scrollHeight += 50; }
    async function check() {
      const late=loadEarlierTurns();
      await loadEarlierTurns();
      assert.equal(requests,1);
      ++loadSeq;
      answer({ok:true,data});await late;
      assert.equal(sessionTurns.length,2);
      const overlap=loadEarlierTurns();
      answer({ok:true,data:{...data,turns:[mk(1),{...mk(2),message:mk(4).message}]}});
      await overlap;
      assert.equal(sessionTurns.length,2);
      const load=loadEarlierTurns();
      answer({ok:true,data});await load;
      assert.deepEqual(sessionTurns.map(t=>t.turn_no),[1,2,3,4]);
      assert.equal(sessionTurns[selectedTurnIdx],selected);
      assert.equal(box.scrollTop,55);
      assert(button.hidden && !button.disabled);
    }
    check().catch(()=>process.exitCode=1);
    """
    subprocess.run(["node", "-e", code[0] + "\n" + checks], check=True, capture_output=True, timeout=15)
