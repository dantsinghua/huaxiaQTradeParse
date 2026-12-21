"""旧跑批模板、模拟四列和终端八列的独立兼容性验收，全部用例临时合成。"""

from io import BytesIO
import json
from pathlib import Path
import re
import shutil
import subprocess
import threading
import unittest

from openpyxl import Workbook

from huaxia.corpus_io import decode_uploaded_messages
from huaxia.money_fields import MONEY_HEADERS
from huaxia.terminal_messages import TERMINAL_HEADERS
from huaxia.tester_batch import BatchJob, ReceiverReplayParser
from huaxia.tester_batch_io import import_workbook
from scripts.spot_eval.fields import BATCH_FIELDS


_FIVE = ("发送方", "接收方", "序号", "消息时间", "消息内容")
_SIX = (*_FIVE, "会话")
_FOUR = ("消息角色", "我方", "对方", "消息内容")
_LATE = "2026-09-11 15:22:03"
_EARLY = "2026-09-11 09:10:04"
_ROWS = (
    ("我方", "对方", 4, _LATE, "  第一段\n第一轮  ", "a"),
    ("对方", "我方", 1, _EARLY, "第二段", "b"),
    ("对方", "我方", 5, _EARLY, "第一段后续", "a"),
    ("我方", "对方", 1, _LATE, "序号重新开始", "a"),
)
_REF_HEADER = (*_SIX, "引用序号", "引用档位")
_REF_ROWS = (
    ("我方", "对方", 1, _EARLY, "段一的两档", "a", None, None),
    ("我方", "对方", 1, _EARLY, "段二的两档", "b", None, None),
    ("对方", "我方", 2, _LATE, "引用第一段的第二档", "a", 1, 2),
    ("对方", "我方", 2, _LATE, "引用第二段的第一档", "b", 1, 1),
)


def _book(*tables):
    wb = Workbook()
    for i, (header, rows) in enumerate(tables):
        ws = wb.active if not i else wb.create_sheet()
        ws.append(header)
        for row in rows:
            ws.append(row)
    buf = BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _decode(blob, domain="spot_bond", **kwargs):
    return decode_uploaded_messages("synthetic.xlsx", blob, domain=domain, **kwargs)


class TestLegacyWorkbook(unittest.TestCase):
    def test_old_six_preserves_segments_file_order_and_exact_turn_inputs(self):
        raw = _book((_SIX, _ROWS))
        for domain in ("spot_bond", "money_market"):
            with self.subTest(domain=domain):
                messages = _decode(raw, domain)
                mode, batch = import_workbook("synthetic.xlsx", raw, domain=domain)
                self.assertEqual(mode, "raw")
                self.assertEqual(len(messages), 4)
                self.assertEqual([m["raw_text"] for m in messages], [v[4] for v in _ROWS])
                self.assertEqual([m["role"] for m in messages], ["sent", "received", "received", "sent"])
                self.assertEqual([m["source_sequence"] for m in messages], [4, 1, 5, 1])
                self.assertEqual(len({m["session_id"] for m in messages}), 3)
                self.assertEqual(messages[0]["session_id"], messages[2]["session_id"])
                for item, msg in zip(batch, messages, strict=True):
                    self.assertTrue(msg["legacy_batch_import"])
                    self.assertEqual((msg["our_party"], msg["counterparty"]), (item["our"], item["peer"]))
                    self.assertEqual(msg["message_time"], item["time"])
                    self.assertEqual(msg["raw_text"], item["text"])
                    self.assertEqual(msg["role"], item["direction"])
                    self.assertNotEqual(msg["session_id"], item["session"])
                    self.assertNotIn("message_id", msg)

    def test_old_identifier_stable_per_message_projection_and_isolated_across_files(self):
        raw = _book((_SIX, _ROWS))
        altered = list(_ROWS)
        altered[0] = (*altered[0][:4], "另一个任务", "a")

        def ids(data):
            return [v["session_id"] for v in _decode(data)]

        base = ids(raw)
        self.assertEqual(base, ids(_book((_SIX, _ROWS))))
        self.assertTrue(set(base).isdisjoint(ids(_book((_SIX, altered)))))
        self.assertTrue(set(base).isdisjoint(ids(_book((_SIX, _ROWS[::-1])))))
        self.assertTrue(all(0 < len(s) <= 180 and not re.fullmatch(r"s\d+", s) for s in base))

    def test_both_legacy_templates_ignore_continuation_labels_and_gold_text(self):
        for domain, header in (("spot_bond", BATCH_FIELDS), ("money_market", MONEY_HEADERS)):
            with self.subTest(domain=domain):
                rows = [(*_ROWS[0][:5], "隐藏答案一"), (None, None, None, None, None, "隐藏答案二")]
                data = _decode(_book((header, rows)), domain)
                self.assertEqual(len(data), 1)
                self.assertEqual(data[0]["raw_text"], _ROWS[0][4])
                self.assertNotIn("隐藏答案", json.dumps(data, ensure_ascii=False))
                self.assertNotIn("gold", data[0])

    def test_empty_first_sheet_does_not_hide_legacy_sections(self):
        messages = _decode(_book(((), ()), (_SIX, _ROWS[:1]), (_SIX, _ROWS[:1])))
        self.assertEqual(len(messages), 2)
        self.assertNotEqual(messages[0]["session_id"], messages[1]["session_id"])
        self.assertEqual([m["source_sequence"] for m in messages], [4, 4])

    def test_older_sender_only_sequence_template_still_recovers_both_parties(self):
        header = ("发送方", "序号", "消息时间", "消息内容")
        rows = [("我方", 1, _LATE, "先发"), ("测试客甲", 2, _EARLY, "后收")]
        messages = _decode(_book((header, rows)))
        self.assertEqual([m["role"] for m in messages], ["sent", "received"])
        self.assertEqual([m["raw_text"] for m in messages], ["先发", "后收"])
        self.assertEqual({m["counterparty"] for m in messages}, {"测试客甲"})
        self.assertEqual({m["our_party"] for m in messages}, {"我方"})

    def test_configured_trader_and_explicit_institutions_project_in_both_directions(self):
        profile = {"own_traders": [{"uin": "5512001", "name": "合成甲", "enabled": True, "is_test": False}]}
        raw = _book(
            (_SIX, [("合成甲", "合成乙", 1, _EARLY, "一", "c"), ("合成乙", "合成甲", 2, _LATE, "二", "c")])
        )
        messages = _decode(raw, identity_profile=profile)
        self.assertEqual([m["role"] for m in messages], ["sent", "received"])
        self.assertEqual({m["our_party"] for m in messages}, {"合成甲"})
        header = (*_SIX, "发送方机构", "接收方机构")
        rows = [
            ("合成甲", "合成乙", 1, _EARLY, "一", "c", "华夏理财", "样本证券"),
            ("合成乙", "合成甲", 2, _LATE, "二", "c", "样本证券", "华夏理财"),
        ]
        messages = _decode(_book((header, rows)), identity_profile=profile)
        self.assertEqual([m["role"] for m in messages], ["sent", "received"])
        self.assertEqual({m["our_institution"] for m in messages}, {"华夏理财"})
        self.assertEqual({m["counterparty_institution"] for m in messages}, {"样本证券"})

    def test_invalid_legacy_input_never_falls_back_to_manual_columns(self):
        with self.assertRaises(ValueError):
            _decode(_book((_SIX, [("合成甲", "合成乙", 1, _EARLY, "示意", "a")])), "money_market")
        with self.assertRaises(ValueError):
            _decode(_book((_SIX, [("我方", "对方", "错序号", _EARLY, "示意", "a")])))
        with self.assertRaises(ValueError):
            _decode(
                _book((_SIX, _ROWS[:1]), (TERMINAL_HEADERS, [("发送", "甲", "", "乙", "", "", _EARLY, "一")]))
            )

    def test_original_dialogue_four_and_terminal_eight_keep_their_own_contract(self):
        plain = _book((_FOUR, [("我方", "合成甲", "合成乙", "对话一"), ("对方", "合成甲", "合成乙", "对话二")]))
        old = decode_uploaded_messages("test.xlsx", plain)
        self.assertEqual([m["role"] for m in old], ["我方", "对方"])
        self.assertEqual([m["raw_text"] for m in old], ["对话一", "对话二"])
        self.assertEqual([m["session_id"] for m in old], ["合成甲-合成乙"] * 2)
        self.assertFalse(any(m.get("legacy_batch_import") for m in old))
        data = _book(
            (
                TERMINAL_HEADERS,
                [
                    ("发送", "合成甲", "QT用户", "合成乙", "", "", _LATE, "晚"),
                    ("接收", "合成甲", "QT用户", "合成乙", "", "", _EARLY, "早"),
                ],
            )
        )
        for side in ("spot_bond", "money_market"):
            with self.subTest(domain=side):
                self.assertEqual(_decode(plain, side), old)
                messages = _decode(data, side)
                self.assertEqual([v["raw_text"] for v in messages], ["早", "晚"])
                self.assertEqual([v["source_sequence"] for v in messages], [1, 2])
                self.assertTrue(all(m["terminal_import"] for m in messages))
                self.assertFalse(any(m.get("legacy_batch_import") for m in messages))

    def test_funding_references_are_source_sequences_not_reused_message_ids(self):
        messages = _decode(_book((_REF_HEADER, _REF_ROWS)), "money_market")
        self.assertEqual([m["source_sequence"] for m in messages], [1, 1, 2, 2])
        self.assertEqual([m.get("reply_source_sequence") for m in messages], [None, None, 1, 1])
        self.assertEqual([m.get("target_ordinal") for m in messages], [None, None, 2, 1])
        self.assertFalse(any("reply_to_message_id" in m for m in messages))
        self.assertNotEqual(messages[0]["session_id"], messages[1]["session_id"])
        self.assertEqual([m["session_id"] for m in messages[:2]], [m["session_id"] for m in messages[2:]])

    def test_funding_invalid_reference_cannot_cross_sessions_or_point_forward(self):
        for target, slot in ((1, 1), (3, 1), (None, 1), (1, 0)):
            with self.subTest(target=target, slot=slot):
                rows = [_REF_ROWS[0], ("对方", "我方", 2, _LATE, "不同组的回复", "b", target, slot)]
                with self.assertRaises(ValueError):
                    _decode(_book((_REF_HEADER, rows)), "money_market")


class TestLegacyPlaybackProtocol(unittest.TestCase):
    def test_batch_replay_forwards_the_same_sequence_and_local_reference(self):
        sent = []

        class Echo:
            def call(self, method, path, request, **kwargs):
                if request["action"] == "begin":
                    return 200, {"handle": "local", "timeout": 1}
                if request["action"] == "close":
                    return 200, {}
                msg = request["message"]
                sent.append(msg)
                turn = dict(
                    domain="money_market",
                    message=msg,
                    session_id=msg["session_id"],
                    workflow_id="unit",
                    workflow_run_id=msg["message_id"],
                    business_rows=[],
                )
                return 200, {"turn": turn}

        raw = _book((_REF_HEADER, _REF_ROWS))
        mode, items = import_workbook("unit.xlsx", raw, domain="money_market")
        job = BatchJob(mode, items, domain="money_market")
        job.start(lambda: ReceiverReplayParser(Echo(), "money_market"), threading.Semaphore(1))
        self.assertTrue(job.finished_event.wait(5))
        self.assertEqual((job.finished, job.failed), (4, 0))
        keyed = {p["message_id"]: p for p in sent}
        for source in items:
            with self.subTest(mid=source["mid"]):
                p = keyed[job.id + "-" + source["mid"]]
                self.assertEqual(p.get("source_sequence"), source["seq"])
                self.assertEqual(p["raw_text"], source["text"])
                if "reply_mid" in source:
                    original = keyed[p["reply_to_message_id"]]
                    self.assertEqual(original["session_id"], p["session_id"])
                    self.assertEqual(original["message_id"], job.id + "-" + source["reply_mid"])
                    self.assertEqual(p["target_ordinal"], source["reply_slot"])

    @unittest.skipUnless(shutil.which("node"), "需要 Node 验证模拟播放中的实际消息编号")
    def test_each_page_remaps_reply_to_its_own_accepted_turn(self):
        # 两段语料均从序号 1 开始。将已受理的服务端编号作为唯一合法的引用目标。
        messages = []
        for sender, _, number, _, content, room, reference, slot in _REF_ROWS:
            msg = dict(
                legacy_batch_import=True,
                source_sequence=number,
                session_id="test-" + room,
                our_party="甲方",
                counterparty="乙方",
                raw_text=content,
                role="sent" if sender == "我方" else "received",
                message_time="2026-09-11T10:00:00+08:00",
            )
            if reference:
                msg.update(reply_source_sequence=reference, target_ordinal=slot)
            messages.append(msg)
        base = Path(__file__).resolve().parents[1]
        for name, indent in [("huaxia/tester_ui.html", "    "), ("frontend/js/app.js", "")]:
            with self.subTest(script=name):
                source = (base / name).read_text(encoding="utf8")
                functions = []
                for fn in ("messageMetadata", "playMessagesSequentially"):
                    target = re.search(
                        "^" + indent + r"(?:async )?function " + fn + r"\(.*?^" + indent + r"\}",
                        source,
                        re.M | re.S,
                    )
                    self.assertIsNotNone(target)
                    functions.append(target.group())
                program = (
                    """
                  const list=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
                  const no=()=>{}, yes=async()=>true;
                  const currentDomain='money_market', playback={stepDelayMs:0};
                  const buttons={}, sent=[], resets=[];
                  const document={
                    getElementById(k){return buttons[k]??={value:'',style:{},classList:{add:no,remove:no}}},
                    querySelectorAll(){return [{dataset:{messageField:'message_time'}}]},
                  };
                  let loadedSessionKey='', loadSeq=0, sessionTurns=[], isBusy=false;
                  const saveCurrentPartyInputs=no, displaySession=no, loadSessionHistory=yes;
                  const waitPlaybackStep=no, selectComposerRole=no, appendPendingBubble=no;
                  const displayParsedTurn=no, completeParse=no, showAcceptedTurn=yes;
                  const pendingGuard=()=>false, setBusy=no, checkBackendHealth=no, refreshDeliveries=no;
                  const showParseError=e=>{throw e}, alert=e=>{throw Error('unexpected dialog')};
                  const resetForPlayback=async(d,k)=>{resets.push(k);return true};
                  const resetSessionChecked=async(k)=>{resets.push(k);return true};
                  const submitTurn=async m=>{
                    const id=m.message_id || 'accepted-'+(sent.length+1);
                    sent.push({...m,expected:id});
                    return {message:{...m,message_id:id},message_id:id,session_id:m.session_id,
                            domain:currentDomain,turn_no:sent.length,ui_view:{elapsed_ms:1}};
                  };
                  const api={parseMessage:async m=>({ok:true,data:await submitTurn(m)})};
                """
                    + "\n".join(functions)
                    + """
                  playMessagesSequentially(list,{domain:currentDomain}).then(()=>{
                    process.stdout.write(JSON.stringify({sent,resets}));
                  }).catch(()=>{process.exitCode=1});
                """
                )
                run = subprocess.run(
                    ["node", "-e", program],
                    input=json.dumps(messages),
                    capture_output=True,
                    text=True,
                    timeout=15,
                    cwd=base,
                )
                self.assertEqual(run.returncode, 0)
                proof = json.loads(run.stdout)
                submitted = proof["sent"]
                self.assertEqual(len(submitted), 4)
                self.assertEqual(proof["resets"], ["test-a", "test-b"])
                self.assertEqual([m["source_sequence"] for m in submitted], [1, 1, 2, 2])
                self.assertEqual(len({m["expected"] for m in submitted}), 4)
                for idx, slot in enumerate((2, 1)):
                    origin, reply = submitted[idx], submitted[idx + 2]
                    self.assertEqual(reply["session_id"], origin["session_id"])
                    self.assertEqual(reply.get("reply_to_message_id"), origin["expected"])
                    self.assertEqual(reply.get("target_ordinal"), slot)


class TestLegacyDirectDispatch(unittest.TestCase):
    @staticmethod
    def _hub(calls, resets):
        from types import SimpleNamespace
        from huaxia.msg_receiver_service import SessionEngineHub

        class Dispatcher:
            def run_batch(self, messages, *, session_key_fn):
                calls.extend(messages)
                return [{"result": {"id": msg["message_id"]}} for msg in messages]

            def stats(self):
                return dict(max_workers=1, peak_parallel_sessions=1, max_intra_session_concurrency=1,
                            intra_session_violations=0)

        return SimpleNamespace(
            _dispatcher=Dispatcher(),
            normalize_inbound_message=lambda msg: SessionEngineHub.normalize_inbound_message(None, msg),
            reset_session=lambda dom, sid: resets.append((dom, sid)),
        )

    def test_direct_batch_uses_new_target_ids_for_each_import(self):
        from huaxia.msg_receiver_service import SessionEngineHub

        rows = _decode(_book((_REF_HEADER, _REF_ROWS)), "money_market")
        known = set()
        for _ in range(2):
            calls, resets = [], []
            SessionEngineHub.parse_batch(self._hub(calls, resets), rows, default_domain="money_market",
                                         reset_before=True)
            self.assertEqual(len(resets), 2)
            self.assertEqual(len(set(resets)), 2)
            self.assertEqual([c["raw_text"] for c in calls], [x[4] for x in _REF_ROWS])
            self.assertEqual([c["source_sequence"] for c in calls], [1, 1, 2, 2])
            for idx, ordinal in enumerate((2, 1)):
                source, reply = calls[idx], calls[idx + 2]
                self.assertEqual(source["session_id"], reply["session_id"])
                self.assertEqual(source["message_id"], reply["reply_to_message_id"])
                self.assertEqual(reply["target_ordinal"], ordinal)
            fresh = {c["message_id"] for c in calls}
            self.assertEqual(len(fresh), 4)
            self.assertTrue(known.isdisjoint(fresh))
            known.update(fresh)

    def test_dangling_reference_is_rejected_before_reset_or_dispatch(self):
        from huaxia.msg_receiver_service import SessionEngineHub

        rows = _decode(_book((_REF_HEADER, _REF_ROWS)), "money_market")
        calls, resets = [], []
        with self.assertRaises(ValueError):
            SessionEngineHub.parse_batch(self._hub(calls, resets), [rows[0], rows[3]],
                                         default_domain="money_market", reset_before=True)
        self.assertFalse(calls)
        self.assertFalse(resets)

    def test_raw_template_typo_never_posts_header_as_message(self):
        from huaxia.corpus_io import parse_four_column_text
        for index in (3, 4):
            header = list(_SIX)
            header[index] = "非标准列"
            blob = _book((header, _ROWS))
            text = "\n".join("\t".join(map(str, line)) for line in (header, *_ROWS))
            for channel in ("xlsx", "paste"):
                with self.subTest(column=index, channel=channel):
                    with self.assertRaises(ValueError):
                        if channel == "xlsx":
                            _decode(blob)
                        else:
                            parse_four_column_text(text, domain="spot_bond")
