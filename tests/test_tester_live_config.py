"""机房保留旧 env 时，预检必须识别出端口、目录和来源冲突。"""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]


class TestTesterDeploy(unittest.TestCase):
    def setUp(self):
        base = TemporaryDirectory()
        self.addCleanup(base.cleanup)
        self.tmp = Path(base.name)
        self.env = {k: v for k, v in os.environ.items() if k in (
            'SystemRoot', 'PATH', 'TEMP', 'TMP', 'LANG', 'LD_LIBRARY_PATH')}
        self.env.update({
            'ENGINE_MODE':'dsl', 'LLM_ENABLED':'0', 'DB_BACKEND':'memory',
            'MSG_RECEIVER_DATA_DIR':str(self.tmp/'ordinary'),
            'MSG_RECEIVER_LOG_DIR':str(self.tmp/'log'),
            'MSG_TESTER_DATA_DIR':str(self.tmp/'test'),
            'MSG_TESTER_INTERNAL_PORT':'28185',
            'MSG_TESTER_INTERNAL_KEY':uuid4().hex,
            'MSG_TESTER_LIVE_COLLECTORS':'qa',
            'COLLECTOR_API_KEYS_JSON':json.dumps({'qa':uuid4().hex}),
        })

    def check(self, exe, **changes):
        return subprocess.run([sys.executable,'-I','-S','-B',str(ROOT / 'huaxia' / exe),
                               '--env-file',str(self.tmp/'empty.env'),'--check-config'],
                              cwd=self.tmp,env={**self.env,**changes},capture_output=True,timeout=40)

    def test_bad_source_key_and_directory_do_not_pass_preflight(self):
        for overrides in ({'MSG_TESTER_INTERNAL_KEY':''},
                          {'MSG_TESTER_LIVE_COLLECTORS':'unregistered'},
                          {'MSG_TESTER_DATA_DIR':self.env['MSG_RECEIVER_DATA_DIR']},
                          {'MSG_TESTER_INTERNAL_PORT':'18181'},
                          {'MSG_TESTER_LIVE_INITIAL_MODE':'auto'}):
            with self.subTest(option=next(iter(overrides))):
                self.assertNotEqual(self.check('msg_receiver_service.py',**overrides).returncode,0)
        self.assertFalse((self.tmp/'test').exists())

    def test_private_target_overrides_old_web_env_and_requires_its_own_key(self):
        cmd = self.check('msg_tester_web.py',MSG_RECEIVER_URL='http://127.0.0.1:18181',
                         AUTO_BIND_SPOT_DOWNSTREAM='true')
        self.assertEqual(cmd.returncode,0)
        self.assertNotIn(self.env['MSG_TESTER_INTERNAL_KEY'].encode(),cmd.stdout)
        self.assertEqual(json.loads(cmd.stdout)['receiver_url'],'http://127.0.0.1:28185')
        self.assertFalse(json.loads(cmd.stdout)['config']['auto_bind_spot_downstream'])
        self.assertNotEqual(self.check('msg_tester_web.py',MSG_TESTER_INTERNAL_KEY='').returncode,0)
