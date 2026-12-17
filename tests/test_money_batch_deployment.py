"""两种离线交付方式必须带齐资金模板、资金工作流和三页共享脚本。"""
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest import TestCase
from zipfile import ZipFile

from scripts.build_pure_offline_delivery import build_module_02_tester_web
from scripts.build_services_offline import install_services


class MoneyPackaging(TestCase):
    def _check(self, root):
        self.assertTrue((root / 'huaxia/tester_money.js').is_file())
        self.assertTrue((root / 'dify/huaxia-context.yml').is_file())
        code = """import sys;sys.path.insert(0,'.')
from huaxia.tester_batch import BatchError, MoneyWorkflowParser, _LocalDslClient, configured_parser
from huaxia.tester_batch_io import template_bytes
from scripts.spot_eval.fields import message
try:
    configured_parser(domain='money_market')
    raise AssertionError('dsl mode must be forbidden')
except BatchError as exc:
    assert exc.status == 503
p=MoneyWorkflowParser(_LocalDslClient('money_market'))
rows,run=p(message('one','s','我方','我方','对方','sent','','借隔夜1000万',1))
assert not run and rows and rows[0]['intent']=='询价'
inquiries,_=p(message('two','s','对方','我方','对方','received','','再借隔夜3000万',2))
assert any(record['intent']=='询价' for record in inquiries)
assert template_bytes('gold',domain='money_market').startswith(b'PK')
"""
        safe_env = {k:v for k,v in os.environ.items() if k in ('PATH','LD_LIBRARY_PATH','TEMP','SystemRoot','LANG')}
        result = subprocess.run([sys.executable,'-I','-S','-B','-c',code],cwd=root,
                                env={**safe_env,'MSG_TESTER_BATCH_MODE':'dsl'},capture_output=True,timeout=40)
        self.assertEqual(result.returncode,0)

    def test_dual_service_source_closure(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            install_services(root)
            self._check(root)

    def test_standalone_web_zip_is_self_contained(self):
        with tempfile.TemporaryDirectory() as d:
            base=Path(d)
            (base/'python').mkdir()
            module=build_module_02_tester_web(base,base/'python')
            with ZipFile(module['zip']) as book:
                book.extractall(base/'unpacked')
            self._check(next((base/'unpacked').iterdir()))
