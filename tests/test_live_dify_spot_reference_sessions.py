"""真实 Dify 工作流 + 真实大模型端到端测试：外部 IM 采集端单条消息事件逐条推送到 POST /v1/messages。

默认跳过。设置 HUAXIA_LIVE_DIFY=1 后读取 msg_receiver.env（或 HUAXIA_LIVE_DIFY_ENV 指定的文件）里的
DIFY_SPOT_BOND_BASE_URL / DIFY_SPOT_BOND_API_KEY，接收服务以 dify 模式运行（不回退本地 DSL）。
跑之前先用 scripts/publish_spot_bond_workflow.py 把当前 dify/huaxia-spot-bond-context.yml 发布到该 Dify。
"""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.msg_receiver_service import (  # noqa: E402
    LiveDify118Client,
    SessionEngineHub,
    ThreeRouteDownstreamPusher,
    _parse_env_value,
)
from huaxia.persistence import UnifiedRelationalStore  # noqa: E402
from tests.test_im_public_api import (  # noqa: E402
    MOCK,
    MOCK_FILES,
    SESSIONS,
    ImHarness,
    SessionChecker,
    dataset_events,
    im_session_id,
    inquiry_view,
    mock_events,
    run_dataset_session,
)

LIVE = os.environ.get('HUAXIA_LIVE_DIFY', '').strip() in ('1', 'true', 'yes')


def _load_env(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw in path.read_text(encoding='utf-8-sig').splitlines():
        line = raw.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        k, _, v = line.partition('=')
        out[k.strip()] = _parse_env_value(v)
    return out


@unittest.skipUnless(LIVE, 'HUAXIA_LIVE_DIFY 未开启：跳过真实 Dify + 大模型端到端测试')
class LiveDifyImMessagesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        env_path = Path(os.environ.get('HUAXIA_LIVE_DIFY_ENV') or (ROOT / 'msg_receiver.env'))
        cfg = _load_env(env_path)
        cls.base_url = cfg.get('DIFY_SPOT_BOND_BASE_URL') or ''
        cls.api_key = cfg.get('DIFY_SPOT_BOND_API_KEY') or ''
        if not cls.base_url or not cls.api_key:
            raise unittest.SkipTest(f'{env_path} 未配置 DIFY_SPOT_BOND_BASE_URL / DIFY_SPOT_BOND_API_KEY')
        cls.workflow_name = (cfg.get('DIFY_SPOT_BOND_WORKFLOW_NAME') or '').strip() or '华夏现券多券上下文识别'
        info = LiveDify118Client(cls.base_url, cls.api_key, workflow_name=cls.workflow_name, timeout=30).probe_info()
        if not info['name_matched']:
            raise AssertionError(f'Dify 应用名不匹配：{info}')
        cls.run_tag = f'-live-{int(time.time())}'

    def setUp(self) -> None:
        env = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '1', 'SPOT_VISION': 'auto', 'IM_REORDER_WINDOW_MS': '0'})
        env.start()
        self.addCleanup(env.stop)
        tmp = tempfile.TemporaryDirectory(prefix='hx-live-dify-', ignore_cleanup_errors=True)
        self.addCleanup(tmp.cleanup)
        hub = SessionEngineHub(
            engine_mode='dsl',
            spot_mode='dify',
            spot_dify_url=self.base_url,
            spot_dify_key=self.api_key,
            spot_workflow_name=self.workflow_name,
            spot_timeout=180,
            money_mode='dsl',
            max_workers=4,
            pusher=ThreeRouteDownstreamPusher(timeout=2),
            db_store=UnifiedRelationalStore.from_sqlite(Path(tmp.name) / 'live.sqlite3'),
        )
        self.h = ImHarness(self, hub=hub)
        self.checker = SessionChecker(self)
        self.llm_calls = 0

    def _assert_live_turn(self, turn: dict) -> None:
        if turn.get('execution_engine') == 'attachment-only':
            return
        self.assertTrue(str(turn.get('execution_engine') or '').startswith('dify-http:'), turn.get('execution_engine'))
        if (turn.get('engine_result') or {}).get('message_analysis', {}).get('llm_invoked'):
            self.llm_calls += 1

    def test_live_reference_sessions(self) -> None:
        for sid, session in SESSIONS.items():
            with self.subTest(session=sid):
                vis = session.get('env', {}).get('SPOT_VISION')
                with patch.dict(os.environ, {'SPOT_VISION': vis} if vis else {}):
                    run_dataset_session(self, self.h, session, self.checker, run_tag=self.run_tag, on_turn=self._assert_live_turn, drain_timeout=300)
        # 证明确实调用了真实大模型（询价/议价类消息会进入 Qwen 事件节点）
        self.assertGreater(self.llm_calls, 0)

    def test_live_two_sessions_parallel_consumption(self) -> None:
        a, b = SESSIONS['iso-anchor-201'], SESSIONS['iso-anchor-280']
        tag = self.run_tag + '-par'
        for x, y in zip(dataset_events(self.h, a, run_tag=tag), dataset_events(self.h, b, run_tag=tag)):
            self.assertEqual(self.h.post_event(x)[0], 200)
            self.assertEqual(self.h.post_event(y)[0], 200)
        self.h.hub._bg_coordinator.start()
        self.addCleanup(self.h.hub._bg_coordinator.stop)
        deadline = time.time() + 300
        while time.time() < deadline:
            if len(self.h.turns(im_session_id(a, tag))) == 2 and len(self.h.turns(im_session_id(b, tag))) == 2:
                break
            time.sleep(0.5)
        ta, tb = self.h.turns(im_session_id(a, tag)), self.h.turns(im_session_id(b, tag))
        for t in [*ta.values(), *tb.values()]:
            self._assert_live_turn(t)
        ra = inquiry_view(ta[f'{im_session_id(a, tag)}:m2']['engine_result'])['23国开1']
        rb = inquiry_view(tb[f'{im_session_id(b, tag)}:m2']['engine_result'])['25光创Y1']
        self.assertEqual((ra['counter_yield_pct'], rb['counter_yield_pct']), (1.95, 2.95))

    def test_live_batch_quote_message_and_unparsed_attachment(self) -> None:
        ev = mock_events('batch_quote_message')[0]
        ev['self_id'] = 'live' + self.run_tag
        self.assertEqual(self.h.post_event(ev)[0], 200)
        pdf = self.h.upload((MOCK_FILES / 'files' / 'term_sheet.pdf').read_bytes(), name='term_sheet.pdf')
        # 接收端默认 IM_ATOMIC_FILE_CHECK=1（文件+消息原子退回屏障）：消息引用的附件必须先经 POST /v1/files 转存，
        # 否则整条消息 424 退回。与离线版 tests/test_im_public_api.py 一致，amr 也先上传拿真实 file_id（不再用假 id）。
        amr = self.h.upload((MOCK_FILES / 'files' / 'voice.amr').read_bytes(), name='voice.amr')
        att = mock_events('attachments_not_parsed', {'term_sheet.pdf': pdf['file_id'], 'voice.amr': amr['file_id']})
        for i, e in enumerate(att, 2):
            e['self_id'] = ev['self_id']
            e['message_seq'] = i
            self.assertEqual(self.h.post_event(e)[0], 200)
        self.h.drain(300)
        sid = f"{ev['self_id']}:private:20002"
        turns = self.h.turns(sid)
        t = turns[f'{sid}:b-001']
        self._assert_live_turn(t)
        self.assertEqual(len(t['engine_result']['quote_results']), MOCK['scenarios']['batch_quote_message']['expect_quote_count'])
        batch = [d for d in t['downstream_deliveries'] if d['route'] == 'batch_quote']
        self.assertEqual(batch[0]['payload']['quote_count'], 25)
        t_file = turns[f'{sid}:a-001']
        self._assert_live_turn(t_file)
        self.assertNotEqual(t_file['engine_result']['processing_status'], 'error')
        self.assertIn('ATTACHMENT_NOT_PARSED', [n['code'] for n in t_file['engine_result']['message_analysis']['notices']])
        self.assertEqual(turns[f'{sid}:a-002']['engine_result']['message_intents'], ['ATTACHMENT_ONLY'])


if __name__ == '__main__':
    unittest.main()
