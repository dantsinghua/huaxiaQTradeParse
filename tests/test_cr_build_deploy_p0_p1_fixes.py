"""A 域工作流构建、离线打包与运维部署 P0/P1/P2 修复回归测试套件。

覆盖项：
1. P0-A1: deploy/offline_services/manager.py 拆包后薄门面+子包双验真，及 selftest.py 源码指纹自检；
2. P1-A1: build_services_offline.py / build_pure_offline_delivery.py / deploy/intranet/packaging/build.py
          纳入 compact-bank/*.yml、bank_model.json、rebind_dify_model.py 与 README 指引；
3. P1-A2: structured_output.schema 与 model_json_check.py 4 处 nullable 一致性及 _checker 自测；
4. P1-A3: build_context_workflow.py 动态读取 INLINE_MODULES + build_workflow.prune_unused_top_level 加固；
5. P1-A4: Dify manifest 补齐 ocr_normalize.py / compact-bank / compact-shim / bank_model.json 等追踪项及顺序；
6. P1-A5: 已清理未跟踪遗留热修脚本 deploy/offline_services/hotfix_20261224.sh；
7. P1-A6: trace_ast_closure 递归追踪 scripts.<subpkg> 目录包、手册去 --mode local、运维脚本统一 pwd -P 与纯 LF；
8. P2: spot_badcase code_fingerprint 聚合子包、checkpoint 原子写 fsync+清 tmp、rebind_dify_model --config、
       bootstrap-mysql.sh --use-mysql-cli 禁 shell source 防注入。
"""
from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
from unittest.mock import patch

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.offline_services import manager, selftest  # noqa: E402
from huaxia.model_json_check import check_json  # noqa: E402
from scripts import build_context_workflow as bc  # noqa: E402
from scripts import build_pure_offline_delivery as bp  # noqa: E402
from scripts import build_services_offline as bso  # noqa: E402
from scripts import build_shim_workflows as bshim  # noqa: E402
from scripts import build_spot_bond_workflow as bs  # noqa: E402
from scripts import build_workflow as bw  # noqa: E402
from scripts import rebind_dify_model as rebind  # noqa: E402
from scripts.spot_badcase import constants as badcase_const  # noqa: E402
from scripts.spot_batch import checkpoint as spot_ckpt  # noqa: E402


def _make_fake_proc(tmp: Path, pid: int, cwd: Path, argv: list[str], birth: int = 987654) -> Path:
    proc_root = tmp / 'proc'
    pdir = proc_root / str(pid)
    pdir.mkdir(parents=True, exist_ok=True)
    # /proc/<pid>/stat: pid (comm) state ppid ... field[19] (0-indexed after ')') = starttime
    stat_fields = ['S'] + ['0'] * 18 + [str(birth), '0']
    (pdir / 'stat').write_text(f'{pid} (python3.12) ' + ' '.join(stat_fields) + '\n', encoding='utf-8')
    (pdir / 'exe').symlink_to(Path('/usr/bin/python3.12'))
    (pdir / 'cwd').symlink_to(cwd)
    (pdir / 'cmdline').write_bytes(b'\0'.join(s.encode('utf-8') for s in argv) + b'\0')
    return proc_root


# ---------------------------------------------------------------------------
# 1. P0-A1: manager.identify() 薄门面 + 子包双验真 & selftest.py 源码指纹自检
# ---------------------------------------------------------------------------
class TestP0A1ManagerIdentifyAndSelftest:
    def test_verify_service_signature_passes_on_current_split_repo(self):
        assert manager.verify_service_signature('receiver', ROOT, ROOT / 'huaxia/msg_receiver_service.py')
        assert manager.verify_service_signature('web', ROOT, ROOT / 'huaxia/msg_tester_web.py')
        # 互验：不能交叉误认
        assert not manager.verify_service_signature('receiver', ROOT, ROOT / 'huaxia/msg_tester_web.py')
        assert not manager.verify_service_signature('web', ROOT, ROOT / 'huaxia/msg_receiver_service.py')

    def test_identify_accepts_split_facade_and_legacy_monolith_and_rejects_spoof(self, tmp_path: Path):
        fake_pid = 424242

        # (1) 当前仓库拆包结构：receiver 薄门面 + huaxia/msg_receiver/{http_server,runtime}.py
        proc_split = _make_fake_proc(
            tmp_path / 'case_repo_recv',
            fake_pid,
            ROOT,
            ['/opt/python3.12', '-I', '-S', '-B', 'huaxia/msg_receiver_service.py'],
            birth=11111,
        )
        with patch.object(manager, 'PROC', proc_split), patch.object(manager, 'parents', return_value={1}):
            proc = manager.identify('receiver', fake_pid)
        assert proc == manager.Process(fake_pid, 11111, ROOT.resolve())

        # (2) 当前仓库 web
        proc_web = _make_fake_proc(
            tmp_path / 'case_repo_web',
            fake_pid,
            ROOT,
            ['/opt/python3.12', '-m', 'huaxia.msg_tester_web'],
            birth=22222,
        )
        with patch.object(manager, 'PROC', proc_web), patch.object(manager, 'parents', return_value={1}):
            proc = manager.identify('web', fake_pid)
        assert proc == manager.Process(fake_pid, 22222, ROOT.resolve())

        # (3) 未来 web 也拆为薄门面 + 子包时可无缝识别
        future_root = tmp_path / 'future_web_split'
        (future_root / 'huaxia/msg_tester_web').mkdir(parents=True)
        (future_root / 'huaxia/__init__.py').write_text('', encoding='utf-8')
        (future_root / 'msg_tester_web.env.example').write_text('MSG_TESTER_PORT=18182\n', encoding='utf-8')
        (future_root / 'huaxia/msg_tester_web.py').write_text(
            'from huaxia.msg_tester_web.http_server import TesterWebHTTPServer\n', encoding='utf-8'
        )
        (future_root / 'huaxia/msg_tester_web/http_server.py').write_text(
            'class TesterWebHTTPServer:\n    pass\n', encoding='utf-8'
        )
        (future_root / 'huaxia/msg_tester_web/runtime.py').write_text(
            'PORT = int(os.environ.get("MSG_TESTER_PORT", "18182"))\n', encoding='utf-8'
        )
        proc_future = _make_fake_proc(
            tmp_path / 'case_future_web',
            fake_pid,
            future_root,
            ['/opt/python3.12', 'huaxia/msg_tester_web.py'],
            birth=33333,
        )
        with patch.object(manager, 'PROC', proc_future), patch.object(manager, 'parents', return_value={1}):
            assert manager.identify('web', fake_pid) == manager.Process(fake_pid, 33333, future_root.resolve())

        # (4) 伪造入口缺少 MsgReceiverHTTPServer 符号，即使子包完好也必须拒绝
        spoof_root = tmp_path / 'spoof_recv'
        (spoof_root / 'huaxia/msg_receiver').mkdir(parents=True)
        (spoof_root / 'huaxia/__init__.py').write_text('', encoding='utf-8')
        (spoof_root / 'msg_receiver.env.example').write_text('MSG_RECEIVER_PORT=18181\n', encoding='utf-8')
        (spoof_root / 'huaxia/msg_receiver_service.py').write_text('print("unrelated script")\n', encoding='utf-8')
        (spoof_root / 'huaxia/msg_receiver/http_server.py').write_text('class MsgReceiverHTTPServer:\n    pass\n', encoding='utf-8')
        (spoof_root / 'huaxia/msg_receiver/runtime.py').write_text('KEY = "MSG_RECEIVER_PORT"\n', encoding='utf-8')
        proc_spoof = _make_fake_proc(
            tmp_path / 'case_spoof',
            fake_pid,
            spoof_root,
            ['/opt/python3.12', 'huaxia/msg_receiver_service.py'],
            birth=44444,
        )
        with patch.object(manager, 'PROC', proc_spoof), patch.object(manager, 'parents', return_value={1}):
            assert manager.identify('receiver', fake_pid) is None

        # (5) 子包缺少端口键时必须拒绝
        (spoof_root / 'huaxia/msg_receiver_service.py').write_text('from huaxia.msg_receiver.http_server import MsgReceiverHTTPServer\n', encoding='utf-8')
        (spoof_root / 'huaxia/msg_receiver/runtime.py').write_text('KEY = "OTHER"\n', encoding='utf-8')
        with patch.object(manager, 'PROC', proc_spoof), patch.object(manager, 'parents', return_value={1}):
            assert manager.identify('receiver', fake_pid) is None

    def test_selftest_verifies_manager_service_signatures(self, tmp_path: Path):
        selftest.verify_manager_service_signatures(ROOT, manager)

        broken = tmp_path / 'broken_pkg'
        (broken / 'huaxia').mkdir(parents=True)
        (broken / 'huaxia/__init__.py').write_text('', encoding='utf-8')
        (broken / 'msg_receiver.env.example').write_text('MSG_RECEIVER_PORT=18181\n', encoding='utf-8')
        (broken / 'msg_tester_web.env.example').write_text('MSG_TESTER_PORT=18182\n', encoding='utf-8')
        (broken / 'huaxia/msg_receiver_service.py').write_text('pass\n', encoding='utf-8')
        (broken / 'huaxia/msg_tester_web.py').write_text('pass\n', encoding='utf-8')
        with pytest.raises(RuntimeError, match='manager_signature_mismatch:receiver'):
            selftest.verify_manager_service_signatures(broken, manager)


# ---------------------------------------------------------------------------
# 2. P1-A1: 离线打包纳入 compact-bank/*.yml、bank_model.json 与 rebind_dify_model.py
# ---------------------------------------------------------------------------
class TestP1A1BankReleasePackaging:
    def test_build_services_offline_includes_compact_bank_and_keeps_top_level_two_yml(self, tmp_path: Path):
        root = tmp_path / 'huaxia-services'
        bso.install_services(root)
        # 顶层 dify/*.yml 严格保持 2 份（不破坏现有校验与本地 DifyDslNodeExecutor）
        assert sorted(p.name for p in (root / 'dify').glob('*.yml')) == [
            'huaxia-context.yml',
            'huaxia-spot-bond-context.yml',
        ]
        # 行内发布版放入 dify/compact-bank/
        for name in ('huaxia-context.yml', 'huaxia-spot-bond-context.yml'):
            dst = root / 'dify/compact-bank' / name
            assert dst.is_file()
            assert dst.read_bytes() == (ROOT / 'examples/dify/compact-bank' / name).read_bytes()
        assert (root / 'deploy/dify/bank_model.json').is_file()
        assert (root / 'scripts/rebind_dify_model.py').is_file()
        bso.check_layout(root)

        # 缺失行内发布版时 check_layout 必须报错
        (root / 'dify/compact-bank/huaxia-context.yml').unlink()
        with pytest.raises(ValueError, match='BANK_WORKFLOW_COUNT'):
            bso.check_layout(root)

    def test_pure_offline_delivery_module_05_includes_compact_bank_and_readme_guidance(self, tmp_path: Path):
        mod_dir = bp.build_module_05_dify_dsl(tmp_path)
        assert (mod_dir / 'compact-bank/huaxia-spot-bond-context.yml').is_file()
        assert (mod_dir / 'compact-bank/huaxia-context.yml').is_file()
        assert (mod_dir / 'bank_model.json').is_file()
        assert (mod_dir / 'rebind_dify_model.py').is_file()
        readme = (mod_dir / 'README-dify-1.18-workflow-import.md').read_text(encoding='utf-8')
        assert 'compact-bank/huaxia-spot-bond-context.yml' in readme
        assert 'compact-bank/huaxia-context.yml' in readme
        assert 'rebind_dify_model.py' in readme
        assert '无需手工下拉切换模型' in readme
        assert 'compact-bank/huaxia-spot-bond-context.yml' in bp.TOP_MANUAL_CONTENT
        assert 'compact-bank/huaxia-context.yml' in bp.TOP_MANUAL_CONTENT
        assert bp.audit_zero_secrets_cdn_and_ascii_names(tmp_path) > 0

    def test_intranet_packaging_build_and_guides_include_compact_bank(self):
        pkg_dir = ROOT / 'deploy/intranet/packaging'
        build_src = (pkg_dir / 'build.py').read_text(encoding='utf-8')
        assert 'examples/dify/compact-bank/huaxia-context.yml' in build_src
        assert 'examples/dify/compact-bank/huaxia-spot-bond-context.yml' in build_src
        assert 'dify/compact-bank/huaxia-context.yml' in build_src
        assert 'dify/compact-bank/huaxia-spot-bond-context.yml' in build_src
        assert 'deploy/dify/bank_model.json' in build_src
        assert 'scripts/rebind_dify_model.py' in build_src
        for doc_name in ('receiver-guide.md', '部署说明.md'):
            txt = (pkg_dir / doc_name).read_text(encoding='utf-8')
            assert 'dify/compact-bank/huaxia-context.yml' in txt
            assert 'bank_model.json' in txt
            assert 'rebind_dify_model.py' in txt


# ---------------------------------------------------------------------------
# 3. P1-A2: structured_output.schema 与 model_json_check.py nullable 对齐
# ---------------------------------------------------------------------------
class TestP1A2StructuredOutputNullableAlignment:
    def test_spot_schema_nullable_fields_match_check_json_and_shim_checker(self):
        doc = bs.build_015()
        ev_nodes = [
            n for n in doc['workflow']['graph']['nodes']
            if n['data'].get('type') == 'llm' and n['id'] != 'ocr'
        ]
        assert len(ev_nodes) == 2
        for node in ev_nodes:
            schema = node['data']['structured_output']['schema']
            assert schema['properties']['entity_type_hints']['type'] == ['array', 'null']
            ev_props = schema['properties']['events']['items']['properties']
            assert ev_props['attribution_level']['type'] == ['string', 'null']
            assert None in ev_props['attribution_level']['enum']
            assert ev_props['fields']['type'] == ['object', 'null']
            # _checker 构建期沙箱自检必须 100% 通过
            bshim._checker(schema, 'spot-' + node['id'])
            # 显式验证 null 值合法、必填非空字段传 null 被拒
            valid_payload = json.dumps({
                'events': [{'intent': ev_props['intent']['enum'][0], 'attribution_level': None, 'fields': None}],
                'entity_type_hints': None,
            })
            assert check_json(valid_payload, schema)['ok'] == 'yes'
            assert check_json(json.dumps({'events': [{'intent': None}]}), schema)['ok'] == 'no'

    def test_money_collateral_schema_nullable_fields_match_check_json_and_shim_checker(self):
        doc = bc.build()
        col_nodes = [
            n for n in doc['workflow']['graph']['nodes']
            if n['data'].get('type') == 'llm' and 'collateral' in n['id']
        ]
        assert len(col_nodes) == 2
        for node in col_nodes:
            schema = node['data']['structured_output']['schema']
            col_schema = schema['properties']['collateral_items']
            assert col_schema['type'] == ['array', 'null']
            item_props = col_schema['items']['properties']
            assert item_props['evidence_text'] == {'type': ['string', 'null']}
            bond_props = item_props['bond_items']['items']['properties']
            assert bond_props['evidence_text'] == {'type': ['string', 'null']}
            bshim._checker(schema, 'money-' + node['id'])
            assert check_json('{"events":[],"collateral_items":null}', schema)['ok'] == 'yes'
            assert check_json(
                json.dumps({
                    'events': [],
                    'collateral_items': [{'kind': 'BOND_LIST', 'evidence_text': None, 'bond_items': [{'evidence_text': None}]}],
                }),
                schema,
            )['ok'] == 'yes'
            assert check_json('{"events":null}', schema)['ok'] == 'no'

    def test_shim_contract_rejects_nullable_enum_mismatch(self):
        bad_schema = {
            'type': 'object',
            'properties': {
                'events': {
                    'type': 'array',
                    'items': {
                        'type': 'object',
                        'properties': {'kind': {'type': ['string', 'null'], 'enum': ['A']}},
                        'required': ['kind'],
                        'additionalProperties': False,
                    },
                }
            },
            'required': ['events'],
            'additionalProperties': False,
        }
        with pytest.raises(ValueError, match='NULLABLE_ENUM_MISMATCH'):
            bshim._contract(bad_schema)


# ---------------------------------------------------------------------------
# 4. P1-A3: 资金拆包动态读取 INLINE_MODULES + prune_unused_top_level 加固
# ---------------------------------------------------------------------------
class TestP1A3DynamicInlineModulesAndPrunerHardening:
    def test_money_split_packages_reads_inline_modules_dynamically(self):
        from huaxia import funding_blocks_pkg, money_amendments, money_workflow

        assert bc._money_split_packages() == (
            ('huaxia/money_amendments', tuple(money_amendments.INLINE_MODULES)),
            ('huaxia/funding_blocks_pkg', tuple(funding_blocks_pkg.INLINE_MODULES)),
            ('huaxia/money_workflow', tuple(money_workflow.INLINE_MODULES)),
        )
        with patch.object(money_amendments, 'INLINE_MODULES', ('targets.py', 'extra_dynamic.py')):
            pkgs = dict(bc._money_split_packages())
            assert pkgs['huaxia/money_amendments'] == ('targets.py', 'extra_dynamic.py')

    def test_prune_collects_identifier_strings_in_tuple_list_set_and_handles_try_fallbacks(self):
        src = (
            'def _h_tuple():\n    return 1\n'
            'def _h_list():\n    return 2\n'
            'def _h_set():\n    return 4\n'
            'def _dead_helper():\n    return 999\n'
            'try:\n'
            '    from huaxia.fake_mod import fallback_fn\n'
            'except ImportError:\n'
            '    def fallback_fn(x):\n'
            '        return x + 10\n'
            'try:\n'
            '    from huaxia.fake_mod import unused_fallback\n'
            'except ImportError:\n'
            '    def unused_fallback():\n'
            '        return -1\n'
            'try:\n'
            '    SAFE_VAL = 5\n'
            'except KeyError:\n'
            '    from huaxia.fake_mod import SAFE_VAL\n'
            'else:\n'
            '    ELSE_VAL = 3\n'
            'def main():\n'
            '    total = 0\n'
            '    for k in ("_h_tuple",):\n'
            '        total += globals()[k]()\n'
            '    for k in ["_h_list"]:\n'
            '        total += globals()[k]()\n'
            '    for k in {"_h_set"}:\n'
            '        total += globals()[k]()\n'
            '    return total + fallback_fn(SAFE_VAL + ELSE_VAL)\n'
        )
        pruned = bw.prune_unused_top_level(src, ('main',))
        assert 'huaxia.fake_mod' not in pruned
        assert '_dead_helper' not in pruned
        assert 'unused_fallback' not in pruned
        ns: dict = {'__name__': '__main__'}
        exec(compile(pruned, '<pruned-test>', 'exec'), ns)
        assert ns['main']() == 1 + 2 + 4 + (5 + 3 + 10)

    def test_prune_raises_instead_of_silently_swallowing_non_import_try_without_fallback(self):
        bad_src = (
            'try:\n'
            '    from huaxia.fake_mod import A\n'
            '    CRITICAL = 42\n'
            'except ValueError:\n'
            '    CRITICAL = 0\n'
            'def main():\n'
            '    return CRITICAL\n'
        )
        with pytest.raises(RuntimeError, match='prune_unused_top_level'):
            bw.prune_unused_top_level(bad_src, ('main',))


# ---------------------------------------------------------------------------
# 5 & 6. P1-A4 (Manifest 漏项与顺序) & P1-A5 (清理热修脚本)
# ---------------------------------------------------------------------------
class TestP1A4ManifestAndP1A5Cleanup:
    def test_single_manifest_tracks_ocr_normalize(self):
        src = (ROOT / 'scripts/build_workflow.py').read_text(encoding='utf-8')
        assert "'huaxia/ocr_normalize.py'" in src

    def test_spot_and_money_builders_write_release_before_manifest_and_track_all_artifacts(self):
        required_items = (
            'deploy/dify/bank_model.json',
            'huaxia/model_json_check.py',
            'scripts/build_shim_workflows.py',
            'scripts/compact_dify_graph.py',
        )
        for script_rel, manifest_name in (
            ('scripts/build_spot_bond_workflow.py', 'dify/spot-bond-context-manifest.json'),
            ('scripts/build_context_workflow.py', 'dify/context-manifest.json'),
        ):
            src = (ROOT / script_rel).read_text(encoding='utf-8')
            pos_release = src.index('write_release(')
            pos_manifest = src.index(manifest_name)
            assert pos_release < pos_manifest, f'{script_rel} must call write_release() before writing {manifest_name}'
            assert '*release_paths' in src
            for item in required_items:
                assert item in src, f'{script_rel} missing manifest item {item}'

    def test_untracked_hotfix_script_removed(self):
        assert not (ROOT / 'deploy/offline_services/hotfix_20261224.sh').exists()


# ---------------------------------------------------------------------------
# 7. P1-A6: trace_ast_closure scripts.<subpkg> + 无 --mode local + pwd -P + 纯 LF
# ---------------------------------------------------------------------------
class TestP1A6ClosureDocsAndShellScripts:
    def test_trace_ast_closure_tracks_scripts_subpackages_recursively(self, tmp_path: Path):
        entry = tmp_path / 'entry_probe.py'
        entry.write_text(
            'import scripts.spot_batch\n'
            'from scripts import money_batch\n'
            'from scripts.spot_eval import fields\n',
            encoding='utf-8',
        )
        _huaxia_mods, script_mods = bp.trace_ast_closure([entry])
        assert 'scripts/__init__.py' in script_mods
        assert 'scripts/spot_batch/__init__.py' in script_mods
        assert 'scripts/money_batch/__init__.py' in script_mods
        assert 'scripts/spot_eval/__init__.py' in script_mods
        assert 'scripts/spot_eval/fields.py' in script_mods

        # 确认不会误扫 scripts/spot_eval/workbook.py (openpyxl) 导致非标准库报错
        assert 'scripts/spot_eval/workbook.py' not in script_mods

    def test_pure_offline_delivery_docs_drop_forbidden_mode_local(self):
        src = (ROOT / 'scripts/build_pure_offline_delivery.py').read_text(encoding='utf-8')
        assert '--mode local' not in src
        assert '--mode bond_parser' in src
        assert '--mode repo_parser' in src

    def test_all_deploy_shell_scripts_use_pwd_p_pure_lf_and_pass_sh_syntax(self, tmp_path: Path):
        sh_files = [
            *sorted((ROOT / 'deploy/intranet/packaging').glob('*.sh')),
            ROOT / 'deploy/intranet/packaging/receiver',
            ROOT / 'deploy/intranet/packaging/entity-sync',
            ROOT / 'deploy/intranet/packaging/redroid-collector',
            *sorted((ROOT / 'deploy/scaffolding').glob('*.sh')),
        ]
        for sh_path in sh_files:
            raw = sh_path.read_bytes()
            assert b'\r' not in raw, f'CRLF found in {sh_path}'
            txt = raw.decode('utf-8')
            assert '&& pwd)' not in txt, f'Bare pwd found in {sh_path}'
            subprocess.run(['/bin/sh', '-n', str(sh_path)], check=True)

        # 验证生成的短封装脚本同样使用 pwd -P 且通过软链目录正确解析物理路径
        real_dir = tmp_path / 'release_v1'
        real_dir.mkdir()
        bp._make_short_wrappers(real_dir, with_logs=True)
        (real_dir / 'service-ctl.sh').write_text(
            '#!/bin/sh\nset -eu\nBASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)\nprintf "%s|%s" "$BASE" "$1"\n',
            encoding='utf-8',
        )
        (real_dir / 'service-ctl.sh').chmod(0o755)
        link_dir = tmp_path / 'current'
        link_dir.symlink_to(real_dir)
        for act in ('start', 'stop', 'restart', 'status', 'logs'):
            wrapper = real_dir / f'{act}.sh'
            assert 'pwd -P' in wrapper.read_text(encoding='utf-8')
            subprocess.run(['/bin/sh', '-n', str(wrapper)], check=True)
            out = subprocess.check_output([str(link_dir / f'{act}.sh')], text=True)
            assert out == f'{real_dir.resolve()}|{act}'


# ---------------------------------------------------------------------------
# 8. P2: code_fingerprint / checkpoint fsync / rebind --config / bootstrap-mysql 安全提取
# ---------------------------------------------------------------------------
class TestP2HardeningFixes:
    def test_code_fingerprint_aggregates_spot_subpackages(self, tmp_path: Path):
        fp_real = badcase_const.code_fingerprint()
        for key in (
            'huaxia/spot_bond_context.py',
            'huaxia/spot_bond_parser.py',
            'huaxia/spot_bond_workflow.py',
            'dify/huaxia-spot-bond-context.yml',
            'huaxia/spot_context/*.py',
            'huaxia/spot_parser/*.py',
            'huaxia/spot_workflow/*.py',
        ):
            assert key in fp_real
            assert fp_real[key] != 'missing' and len(fp_real[key]) == 16

        # 修改任一子包内单个 .py 文件，对应聚合指纹必须变化
        fake_root = tmp_path / 'repo'
        for rel in (
            'huaxia/spot_bond_context.py',
            'huaxia/spot_bond_parser.py',
            'huaxia/spot_bond_workflow.py',
            'dify/huaxia-spot-bond-context.yml',
            'huaxia/spot_context/core.py',
            'huaxia/spot_parser/quote.py',
            'huaxia/spot_workflow/adapter.py',
        ):
            p = fake_root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text('v1\n', encoding='utf-8')
        with patch.object(badcase_const, '_facade_attr', return_value=fake_root):
            before = badcase_const.code_fingerprint()
            (fake_root / 'huaxia/spot_context/core.py').write_text('v2\n', encoding='utf-8')
            after = badcase_const.code_fingerprint()
        assert before['huaxia/spot_bond_context.py'] == after['huaxia/spot_bond_context.py']
        assert before['huaxia/spot_context/*.py'] != after['huaxia/spot_context/*.py']
        assert before['huaxia/spot_parser/*.py'] == after['huaxia/spot_parser/*.py']

    def test_checkpoint_atomic_write_calls_fsync_and_cleans_tmp_on_error(self, tmp_path: Path):
        target = tmp_path / 'resume_state.json'
        end_state = {'version': 1, 'deals': []}
        step_row = {
            'session_id': 's1',
            'seq_index': 0,
            'options_digest': 'opt',
            'session_digest': 'sess',
            'configured_workflow_id': 'wf',
            'session_end_state': end_state,
            'has_end_state': True,
            'end_state_digest': spot_ckpt.digest(end_state),
            'record_digest': 'placeholder',
        }
        sessions = [('s1', {'generation': 1, 'offsets': [0], 'header': None})]

        fsync_calls: list[int] = []
        real_fsync = os.fsync

        def spy_fsync(fd: int):
            fsync_calls.append(fd)
            return real_fsync(fd)

        with patch.object(spot_ckpt.os, 'fsync', side_effect=spy_fsync):
            spot_ckpt._write_resume_state_atomic(target, sessions, lambda _s, _i: dict(step_row), None)
        assert len(fsync_calls) == 1
        assert target.is_file()
        assert not (tmp_path / 'resume_state.json.tmp').exists()
        saved_before = target.read_bytes()

        # 异常路径：校验失败时自动清理 .tmp 且保留原有完整 resume_state.json
        bad_row = dict(step_row, end_state_digest='wrong-digest')
        with pytest.raises(ValueError, match='INVALID_CHECKPOINT_END_STATE'):
            spot_ckpt._write_resume_state_atomic(target, sessions, lambda _s, _i: dict(bad_row), None)
        assert not (tmp_path / 'resume_state.json.tmp').exists()
        assert target.read_bytes() == saved_before

    def test_rebind_dify_model_supports_bank_config_and_cli_override(self, tmp_path: Path):
        out_path = tmp_path / 'rebound.yml'
        rc = rebind.main([
            '--in', str(ROOT / 'dify/huaxia-context.yml'),
            '--out', str(out_path),
            '--config', str(ROOT / 'deploy/dify/bank_model.json'),
            '--disable-thinking',
        ])
        assert rc == 0
        cfg = json.loads((ROOT / 'deploy/dify/bank_model.json').read_text(encoding='utf-8'))
        doc = yaml.safe_load(out_path.read_text(encoding='utf-8'))
        llm_nodes = [n for n in doc['workflow']['graph']['nodes'] if n['data'].get('type') == 'llm']
        assert len(llm_nodes) >= 3
        for n in llm_nodes:
            data = n['data']
            is_vision = bool((data.get('vision') or {}).get('enabled')) or n.get('id') == 'ocr'
            assert data['model']['provider'] == cfg['vision_provider' if is_vision else 'provider']
            assert data['model']['name'] == cfg['vision_model' if is_vision else 'model']
            params = data['model']['completion_params']
            assert params['enable_thinking'] is False
            assert params['max_tokens'] == cfg['ocr_max_tokens' if is_vision else 'event_max_tokens']
            if not is_vision:
                assert data['structured_output_enabled'] is True
                assert data['structured_output']['schema']

        # 显式 CLI 参数优先覆盖 --config
        out_override = tmp_path / 'override.yml'
        rc2 = rebind.main([
            '--in', str(ROOT / 'dify/huaxia-context.yml'),
            '--out', str(out_override),
            '--config', str(ROOT / 'deploy/dify/bank_model.json'),
            '--model', 'Custom-Bank-Model',
            '--max-tokens', '1024',
            '--ocr-max-tokens', '1800',
        ])
        assert rc2 == 0
        doc2 = yaml.safe_load(out_override.read_text(encoding='utf-8'))
        for n in doc2['workflow']['graph']['nodes']:
            data = n['data']
            if data.get('type') != 'llm':
                continue
            is_vision = bool((data.get('vision') or {}).get('enabled')) or n.get('id') == 'ocr'
            if is_vision:
                assert data['model']['name'] == cfg['vision_model']
                assert data['model']['completion_params']['max_tokens'] == 1800
            else:
                assert data['model']['name'] == 'Custom-Bank-Model'
                assert data['model']['completion_params']['max_tokens'] == 1024

    def test_bootstrap_mysql_cli_does_not_source_env_and_blocks_shell_injection(self, tmp_path: Path):
        script = ROOT / 'deploy/scaffolding/bootstrap-mysql.sh'
        script_txt = script.read_text(encoding='utf-8')
        assert '. "$ENV_FILE"' not in script_txt

        marker = tmp_path / 'pwned_marker'
        env_file = tmp_path / 'crafted.env'
        env_file.write_text(
            f'MYSQL_HOST=127.0.0.1\n'
            f'MYSQL_PORT=3307\n'
            f'MYSQL_USER=hx_user\n'
            f'MYSQL_PASSWORD=\'p@ss$word`touch {marker}`\'\n'
            f'MYSQL_DATABASE=hx_db\n'
            f'EVIL=$(touch {marker})\n'
            f'touch {marker}\n',
            encoding='utf-8',
        )
        # 创建伪造 mysql 命令记录收到的参数与 MYSQL_PWD
        fake_bin = tmp_path / 'bin'
        fake_bin.mkdir()
        dump_file = tmp_path / 'mysql_call.json'
        fake_mysql = fake_bin / 'mysql'
        fake_mysql.write_text(
            f'#!{sys.executable}\n'
            f'import json, os, sys\n'
            f'data = sys.stdin.read()\n'
            f'open({str(dump_file)!r}, "w", encoding="utf-8").write(json.dumps('
            f'{{"argv": sys.argv[1:], "pwd": os.environ.get("MYSQL_PWD"), "sql_len": len(data)}}))\n',
            encoding='utf-8',
        )
        fake_mysql.chmod(0o755)

        clean_env = {
            'PATH': f'{fake_bin}:{os.environ.get("PATH", "/usr/bin:/bin")}',
            'PYTHON_BIN': sys.executable,
        }
        # 1) --dry-run 不执行注入命令
        dry = subprocess.run(
            ['/bin/sh', str(script), '--env-file', str(env_file), '--use-mysql-cli', '--dry-run'],
            env=clean_env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert '[DRY-RUN]' in dry.stdout
        assert 'mysql://hx_user@127.0.0.1:3307/hx_db' in dry.stdout
        assert not marker.exists()

        # 2) 实际调用 mock mysql CLI：密码原样透传且零命令注入
        run = subprocess.run(
            ['/bin/sh', str(script), '--env-file', str(env_file), '--use-mysql-cli'],
            env=clean_env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert '[OK]' in run.stdout
        assert not marker.exists(), 'Shell injection inside .env must NEVER execute'
        recorded = json.loads(dump_file.read_text(encoding='utf-8'))
        assert recorded['argv'] == [
            '--host=127.0.0.1',
            '--port=3307',
            '--user=hx_user',
            '--default-character-set=utf8mb4',
            'hx_db',
        ]
        assert recorded['pwd'] == f'p@ss$word`touch {marker}`'
        assert recorded['sql_len'] > 1000
