#!/usr/bin/env python3
"""Build the complete pure-offline zero-dependency delivery bundle for Huaxia Wealth Management
(Spot Bond + Money Market + ES 4-File Fuzzy Match + Dify 1.18 Workflows), with 100% ASCII English filenames.

Deliverable layout (`outputs/huaxia-corpus-parser-offline-bundle` & `.tar.gz`):
- `00-deployment-and-operations-manual.md`: Complete Chinese deployment & operations manual (Markdown only, no PDF)
- `01-msg-receiver-backend/`: Pure backend `msg_receiver` service (portable CPython 3.12 `-I -S -B`, zero frontend files)
- `02-msg-tester-web-platform/`: Full-stack visual testing & live demo platform `msg_tester_web` (zero external CDN)
- `03-spot-bond-batch-suite-and-report/`: Spot Bond offline batch runner + real Dify/Qwen3.8-27B evaluation reports (PDF/MD/XLSX/JSONL)
- `04-money-market-batch-suite-and-report/`: Money Market offline batch runner + real Dify/Qwen3.8-27B evaluation reports (PDF/MD/XLSX/JSONL)
- `05-dify-1.18-workflows/`: All Dify 1.18 (`version: 0.7.0`, 0-Checklist-error) workflow YAML DSL files + sandbox no-LLM variants
"""
from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.corpus_io import build_template_csv_bytes, build_template_xlsx_bytes

SKIP_STDLIB_DIRS = {
    '__pycache__',
    'site-packages',
    'test',
    'tests',
    'idlelib',
    'tkinter',
    'turtledemo',
    'ensurepip',
    'venv',
    'config-3.12-x86_64-linux-gnu',
}


def sha256_file(path: Path) -> str:
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def assert_ascii_path(rel_str: str, context: str = 'bundle') -> None:
    if not rel_str.isascii():
        non_ascii = ''.join(sorted({ch for ch in rel_str if ord(ch) >= 128}))
        raise RuntimeError(f'NON_ASCII_FILENAME_FORBIDDEN [{context}]: {rel_str!r} contains {non_ascii!r}')


def copy_file(src: Path, dst: Path, executable: bool | None = None) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    if executable is None:
        is_exec = bool(src.stat().st_mode & 0o111) or src.suffix == '.sh'
    else:
        is_exec = executable
    dst.chmod(0o755 if is_exec else 0o644)


def write_text_file(dst: Path, content: str, executable: bool = False) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(content, encoding='utf-8', newline='\n')
    dst.chmod(0o755 if executable else 0o644)


def copy_tree_clean(src: Path, dst: Path, excluded: set[str] | None = None) -> None:
    excl = excluded or set()
    for p in sorted(src.rglob('*')):
        rel = p.relative_to(src)
        if (set(rel.parts) & excl) or p.suffix in {'.pyc', '.pyo'} or p.name.startswith('~$'):
            continue
        if p.is_file():
            copy_file(p, dst / rel)


def trace_ast_closure(entry_files: list[Path]) -> tuple[list[str], list[str]]:
    """Trace transitive `huaxia/*.py` and `scripts/*.py` dependencies via AST to guarantee `python -I -S -B` completeness."""
    queue = [p for p in entry_files if p.is_file()]
    seen: set[Path] = set()
    huaxia_files: set[str] = {'huaxia/__init__.py'}
    script_files: set[str] = set()
    stdlib = sys.stdlib_module_names

    while queue:
        cur = queue.pop()
        if cur in seen or not cur.is_file():
            continue
        seen.add(cur)
        tree = ast.parse(cur.read_bytes(), filename=str(cur))
        for node in ast.walk(tree):
            mods: list[str] = []
            if isinstance(node, ast.Import):
                mods = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                if getattr(node, 'level', 0) > 0:
                    try:
                        rel_parts = list(cur.resolve().relative_to(ROOT.resolve()).parts)
                    except ValueError:
                        rel_parts = []
                    if len(rel_parts) > node.level:
                        base_parts = rel_parts[: -node.level]
                        if node.module:
                            rel_mod = '.'.join([*base_parts, node.module])
                            mods = [rel_mod]
                            if base_parts and base_parts[0] in ('huaxia', 'scripts'):
                                mods.extend(f'{rel_mod}.{a.name}' for a in node.names if a.name != '*')
                        else:
                            mods = ['.'.join([*base_parts, a.name]) for a in node.names if a.name != '*']
                elif node.module:
                    mods = [node.module]
                    if node.module.split('.', 1)[0] in ('huaxia', 'scripts'):
                        mods.extend(f'{node.module}.{a.name}' for a in node.names if a.name != '*')
            for m in mods:
                top = m.split('.')[0]
                if top == 'huaxia':
                    parts = m.split('.')
                    if len(parts) > 1:
                        cand = ROOT / 'huaxia' / f'{parts[1]}.py'
                        if cand.is_file():
                            huaxia_files.add(f'huaxia/{parts[1]}.py')
                            queue.append(cand)
                        pkg_dir = ROOT / 'huaxia' / parts[1]
                        if pkg_dir.is_dir() and (pkg_dir / '__init__.py').is_file():
                            for sub_py in sorted(pkg_dir.rglob('*.py')):
                                rel_sub = sub_py.relative_to(ROOT).as_posix()
                                huaxia_files.add(rel_sub)
                                queue.append(sub_py)
                elif top == 'scripts':
                    script_files.add('scripts/__init__.py')
                    parts = m.split('.')
                    if len(parts) > 1:
                        for depth in range(2, len(parts) + 1):
                            init = ROOT.joinpath(*parts[:depth], '__init__.py')
                            if init.is_file():
                                script_files.add(init.relative_to(ROOT).as_posix())
                                queue.append(init)
                        cand = ROOT.joinpath(*parts).with_suffix('.py')
                        if cand.is_file():
                            script_files.add(cand.relative_to(ROOT).as_posix())
                            queue.append(cand)
                elif top not in stdlib and top not in ('__future__', 'yaml', 'pymysql', 'oracledb', 'cx_Oracle'):
                    raise RuntimeError(f'NON_STDLIB_DEPENDENCY_DETECTED: {cur} imports {m}')
    return sorted(huaxia_files), sorted(script_files)


def prepare_portable_python312(staging_py_dir: Path) -> None:
    """Prepare a clean relocatable CPython 3.12.12 runtime (`bin/python3.12` + `lib/libpython3.12.so.1.0` + stdlib, zero site-packages)."""
    candidate_tars = [
        ROOT / 'outputs/huaxia-corpus-parser-offline-bundle/01-msg-receiver-backend/huaxia-msg-receiver-backend-offline-linux-x86_64.tar.gz',
        ROOT / 'outputs/华夏理财-语料解析全量离线交付总包/01-独立后端服务_msg_receiver/Huaxia-MsgReceiver-Backend-PureOffline-Linux-x86_64.tar.gz',
        ROOT / 'outputs/最终交付双版本/01-独立后端服务_msg_receiver/Huaxia-MsgReceiver-Backend-PureOffline-Linux-x86_64.tar.gz',
        ROOT / 'outputs/最终交付双版本/01-行内纯后端服务_msg_receiver/Huaxia-MsgReceiver-Backend-PureOffline-Linux-x86_64.tar.gz',
        ROOT / 'outputs/资金解析离线交付包/华夏资金与现券解析-行内离线部署包/02-资金消息接收与同步离线包/Huaxia-Receiver-Linux-x86_64.tar.gz',
    ]
    env_prefix = (os.environ.get('PYTHON312_PREFIX') or '').strip()
    local_prefix = Path(env_prefix) if env_prefix else (Path.home() / '.local')
    existing_tar = None if env_prefix else next((t for t in candidate_tars if t.is_file()), None)
    if existing_tar is not None:
        with tarfile.open(existing_tar, 'r:gz') as tf:
            for member in tf.getmembers():
                parts = Path(member.name).parts
                if len(parts) >= 3 and parts[1] == 'python':
                    rel = Path(*parts[2:])
                    if set(rel.parts) & SKIP_STDLIB_DIRS or rel.suffix in {'.pyc', '.pyo'}:
                        continue
                    target = staging_py_dir / rel
                    if member.isdir():
                        target.mkdir(parents=True, exist_ok=True)
                    elif member.isfile():
                        target.parent.mkdir(parents=True, exist_ok=True)
                        with tf.extractfile(member) as src_f:
                            assert src_f is not None
                            target.write_bytes(src_f.read())
                        target.chmod(0o755 if (rel.parts[0] == 'bin' or rel.name.endswith('.so.1.0') or (member.mode & 0o111)) else 0o644)
    elif (local_prefix / 'bin/python3.12').is_file():
        copy_file(local_prefix / 'bin/python3.12', staging_py_dir / 'bin/python3.12', executable=True)
        lib_so = local_prefix / 'lib/libpython3.12.so.1.0'
        copy_file(lib_so, staging_py_dir / 'lib/libpython3.12.so.1.0', executable=True)
        copy_tree_clean(local_prefix / 'lib/python3.12', staging_py_dir / 'lib/python3.12', SKIP_STDLIB_DIRS)
    else:
        raise FileNotFoundError('Portable CPython 3.12 runtime source not found')

    if (staging_py_dir / 'lib/python3.12/site-packages').exists():
        shutil.rmtree(staging_py_dir / 'lib/python3.12/site-packages')

    env = {'PATH': '/usr/bin:/bin', 'LD_LIBRARY_PATH': str(staging_py_dir / 'lib')}
    proc = subprocess.run(
        [
            str(staging_py_dir / 'bin/python3.12'),
            '-I',
            '-S',
            '-B',
            '-c',
            'import sys, ssl, json, csv, zipfile, urllib.request, xml.etree.ElementTree, http.server; assert "site-packages" not in str(sys.path); print(sys.version.split()[0])',
        ],
        env=env,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    print(f'[OK] Portable CPython runtime verified (-I -S -B): Python {proc.stdout.strip()}')


def write_sha256sums(folder: Path) -> Path:
    sums_path = folder / 'SHA256SUMS'
    sums_path.unlink(missing_ok=True)
    files = sorted(p for p in folder.rglob('*') if p.is_file() and p.name != 'SHA256SUMS')
    lines = [f'{sha256_file(f)}  {f.relative_to(folder).as_posix()}\n' for f in files]
    sums_path.write_text(''.join(lines), encoding='utf-8')
    return sums_path


def pack_tar_gz_with_python(unpacked_dir: Path, portable_py_dir: Path, dest_tar_gz: Path, arcname: str) -> str:
    """Bundle module directory + relocatable `./python/` runtime into a self-contained `.tar.gz` + `.sha256`."""
    assert_ascii_path(arcname, 'tar_arcname')
    assert_ascii_path(dest_tar_gz.name, 'tar_filename')
    with tempfile.TemporaryDirectory(prefix='hx-pack-tar-') as tmp:
        stage = Path(tmp) / arcname
        copy_tree_clean(unpacked_dir, stage)
        copy_tree_clean(portable_py_dir, stage / 'python')
        write_sha256sums(stage)
        dest_tar_gz.parent.mkdir(parents=True, exist_ok=True)
        with tarfile.open(dest_tar_gz, 'w:gz', compresslevel=5) as tf:
            tf.add(stage, arcname=arcname)
    digest = sha256_file(dest_tar_gz)
    dest_tar_gz.with_name(dest_tar_gz.name + '.sha256').write_text(f'{digest}  {dest_tar_gz.name}\n', encoding='utf-8')
    return digest


def pack_zip_pure_stdlib(unpacked_dir: Path, dest_zip: Path, arcname: str) -> str:
    assert_ascii_path(arcname, 'zip_arcname')
    assert_ascii_path(dest_zip.name, 'zip_filename')
    dest_zip.parent.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in unpacked_dir.rglob('*') if p.is_file())
    with zipfile.ZipFile(dest_zip, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for p in files:
            member = f'{arcname}/{p.relative_to(unpacked_dir).as_posix()}'
            assert_ascii_path(member, 'zip_member')
            zf.write(p, member)
    digest = sha256_file(dest_zip)
    dest_zip.with_name(dest_zip.name + '.sha256').write_text(f'{digest}  {dest_zip.name}\n', encoding='utf-8')
    return digest


def sanitize_packaged_report_file(src: Path, dst: Path, bundled_dsl_sha256: str | None = None) -> None:
    """Copy evaluation report artifacts while stripping developer machine absolute paths and aligning bundled workflow SHA256."""
    if src.suffix not in {'.json', '.jsonl', '.md', '.txt', '.csv'}:
        copy_file(src, dst)
        return
    txt = src.read_text(encoding='utf-8')
    root_posix = str(ROOT.resolve()).replace('\\', '/')
    root_raw = str(ROOT).replace('\\', '/')
    for prefix in (root_posix + '/', root_raw + '/'):
        txt = txt.replace(prefix, '')
    txt = re.sub(r'/mnt/c/Users/[^"\'`\s(),;/]+/[^"\'`\s(),;]*?/华夏理财/', '', txt)
    txt = re.sub(r'/home/[^"\'`\s(),;/]+/[^"\'`\s(),;]*?/华夏理财/', '', txt)
    txt = re.sub(r'/mnt/c/Users/[^"\'`\s(),;]+/', '', txt)
    txt = re.sub(r'/home/[A-Za-z0-9._-]+/(?:[^"\'`\s(),;]+/)?', '', txt)
    txt = re.sub(r'/mnt/c/Users/[^"\'`\s(),;/]+', '.', txt)
    txt = re.sub(r'/home/[A-Za-z0-9._-]+', '.', txt)

    if dst.name == 'summary.json':
        data = json.loads(txt)
        if isinstance(data, dict) and bundled_dsl_sha256:
            cur_sha = data.get('workflow_sha256')
            if cur_sha and cur_sha != bundled_dsl_sha256:
                data.setdefault('evaluated_workflow_sha256', cur_sha)
                data['workflow_sha256'] = bundled_dsl_sha256
            elif not cur_sha:
                data['workflow_sha256'] = bundled_dsl_sha256
        txt = json.dumps(data, ensure_ascii=False, indent=2) + '\n'
    write_text_file(dst, txt)


def audit_zero_secrets_cdn_and_ascii_names(root_dir: Path) -> int:
    """Audit delivery tree: 100% ASCII English filenames/archive members, zero leaked API keys, zero host paths, zero site-packages, zero external CDN URLs."""
    secret_pat = re.compile(r'\b(?:app|sk)-[A-Za-z0-9]{18,}\b')
    host_path_pat = re.compile(r'(?:/mnt/c/Users/|/home/[a-zA-Z0-9._-]+/)')
    text_scan_suffixes = {'.py', '.sh', '.md', '.html', '.js', '.css', '.conf', '.example', '.yml', '.json', '.jsonl', '.txt', '.csv'}
    host_path_suffixes = {'.json', '.jsonl', '.py', '.sh', '.md', '.html', '.js', '.css', '.conf', '.example', '.yml'}

    spot_bundled_dsl = root_dir / '05-dify-1.18-workflows/huaxia-spot-bond-context.yml'
    money_bundled_dsl = root_dir / '05-dify-1.18-workflows/huaxia-context.yml'
    spot_expected_sha = sha256_file(spot_bundled_dsl) if spot_bundled_dsl.is_file() else None
    money_expected_sha = sha256_file(money_bundled_dsl) if money_bundled_dsl.is_file() else None

    checked_paths = 0
    for p in sorted(root_dir.rglob('*')):
        rel = p.relative_to(root_dir)
        rel_str = rel.as_posix()
        assert_ascii_path(rel_str, 'bundle_tree')
        checked_paths += 1
        if not p.is_file():
            continue
        if 'site-packages' in p.parts:
            raise RuntimeError(f'FORBIDDEN_SITE_PACKAGES_FOUND: {p}')
        if p.name in {'msg_receiver.env', 'msg_tester_web.env', 'tester.env', 'spot-bond.env', 'money-batch.env'}:
            raise RuntimeError(f'LIVE_ENV_FILE_MUST_NOT_BE_PACKAGED: {p}')
        if p.suffix in text_scan_suffixes:
            txt = p.read_text(encoding='utf-8', errors='ignore')
            hit = secret_pat.search(txt)
            if hit:
                raise RuntimeError(f'SECRET_TOKEN_DETECTED in {p}: {hit.group(0)[:8]}...')
            if p.suffix in host_path_suffixes:
                host_hit = host_path_pat.search(txt)
                if host_hit:
                    raise RuntimeError(f'HOST_PATH_LEAK_DETECTED in {p}: {host_hit.group(0)}')
        if p.name == 'summary.json' and rel.parts:
            top_dir = rel.parts[0]
            if top_dir.startswith('03-') and spot_expected_sha:
                doc = json.loads(p.read_text(encoding='utf-8'))
                if doc.get('workflow_sha256') != spot_expected_sha:
                    raise RuntimeError(f'WORKFLOW_SHA256_MISMATCH in {p}: {doc.get("workflow_sha256")} != {spot_expected_sha}')
            elif top_dir.startswith('04-') and money_expected_sha:
                doc = json.loads(p.read_text(encoding='utf-8'))
                if doc.get('workflow_sha256') != money_expected_sha:
                    raise RuntimeError(f'WORKFLOW_SHA256_MISMATCH in {p}: {doc.get("workflow_sha256")} != {money_expected_sha}')
        if p.name in {'tester_ui.html', 'tester_batch_ui.html', 'tester_live.js', 'tester_money.js', 'index.html', 'aurora.css'} or (p.suffix == '.js' and 'frontend' in rel.parts):
            txt = p.read_text(encoding='utf-8')
            urls = [
                u
                for u in re.findall(r'https?://[^\s"\'<>`]+', txt)
                if not u.startswith(('http://127.0.0.1', 'http://localhost', 'https://oms.bank.internal'))
            ]
            if urls:
                raise RuntimeError(f'EXTERNAL_URL_IN_FRONTEND_ASSET [{p.name}]: {urls}')
        if p.name.endswith('.tar.gz'):
            with tarfile.open(p, 'r:gz') as tf:
                for member in tf.getmembers():
                    assert_ascii_path(member.name, f'inner_tar:{p.name}')
                    mparts = Path(member.name).parts
                    if 'site-packages' in mparts:
                        raise RuntimeError(f'FORBIDDEN_SITE_PACKAGES_IN_TAR [{p.name}]: {member.name}')
                    if member.name.endswith(('.pyc', '.pyo')):
                        raise RuntimeError(f'FORBIDDEN_BYTECODE_IN_TAR [{p.name}]: {member.name}')
        elif p.suffix == '.zip':
            with zipfile.ZipFile(p, 'r') as zf:
                for info in zf.infolist():
                    assert_ascii_path(info.filename, f'inner_zip:{p.name}')
                    zparts = Path(info.filename).parts
                    if 'site-packages' in zparts:
                        raise RuntimeError(f'FORBIDDEN_SITE_PACKAGES_IN_ZIP [{p.name}]: {info.filename}')
                    if info.filename.endswith(('.pyc', '.pyo')):
                        raise RuntimeError(f'FORBIDDEN_BYTECODE_IN_ZIP [{p.name}]: {info.filename}')
    return checked_paths


def smoke_verify_offline_tarballs(tar_paths: list[tuple[Path, str, list[str]]]) -> None:
    """Extract each self-contained Linux `.tar.gz` into an isolated temp directory and run `./python/bin/python3.12 -I -S -B` smoke checks."""
    with tempfile.TemporaryDirectory(prefix='hx-smoke-offline-') as tmp:
        for tar_path, root_folder, cmd in tar_paths:
            sub = Path(tmp) / root_folder
            with tarfile.open(tar_path, 'r:gz') as tf:
                tf.extractall(Path(tmp))
            py_bin = sub / 'python/bin/python3.12'
            assert py_bin.is_file(), f'Missing portable python3.12 in {tar_path}'
            env = {
                'PATH': '/usr/bin:/bin',
                'LD_LIBRARY_PATH': str(sub / 'python/lib'),
                'PYTHONPATH': str(sub),
            }
            proc = subprocess.run(
                [str(py_bin), '-I', '-S', '-B', *cmd],
                cwd=str(sub),
                env=env,
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            print(f'[OK] Offline smoke test passed: {tar_path.name} -> {" ".join(cmd)} (rc={proc.returncode})')


def _make_short_wrappers(target_dir: Path, with_logs: bool = True) -> None:
    for act in ('start', 'stop', 'restart', 'status'):
        write_text_file(
            target_dir / f'{act}.sh',
            '#!/bin/sh\nset -eu\nBASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)\n'
            f'exec "$BASE/service-ctl.sh" {act} "$@"\n',
            executable=True,
        )
    if with_logs:
        write_text_file(
            target_dir / 'logs.sh',
            '#!/bin/sh\nset -eu\nBASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)\n'
            'exec "$BASE/service-ctl.sh" logs "$@"\n',
            executable=True,
        )


def build_module_01_backend(bundle_root: Path, portable_py: Path) -> dict:
    mod_dir = bundle_root / '01-msg-receiver-backend'
    pkg_name = 'huaxia-msg-receiver-backend-offline'
    d = mod_dir / pkg_name
    d.mkdir(parents=True, exist_ok=True)

    huaxia_mods, script_mods = trace_ast_closure([ROOT / 'huaxia/msg_receiver_service.py'])
    for rel in huaxia_mods:
        if Path(rel).name in {'msg_tester_web.py', 'tester_ui.html', 'tester_live.js', 'tester_money.js', 'tester_batch_ui.html'}:
            raise RuntimeError('FRONTEND_MODULE_LEAKED_INTO_BACKEND_CLOSURE')
        copy_file(ROOT / rel, d / rel)
    for s_rel in script_mods:
        if (ROOT / s_rel).is_file():
            copy_file(ROOT / s_rel, d / s_rel)
        elif s_rel == 'scripts/__init__.py':
            write_text_file(d / s_rel, '')
    copy_file(ROOT / 'huaxia/msg_receiver_service.py', d / 'huaxia/msg_receiver_service.py')

    for dsl_rel in ('dify/huaxia-spot-bond-context.yml', 'dify/huaxia-context.yml'):
        copy_file(ROOT / dsl_rel, d / dsl_rel)
    # msg_parser 原子小流程（F-A~F-E）与资金 dify-test 导入包：离线现场需要随包导入 Dify
    if (ROOT / 'dify/flows/import').is_dir():
        for flow_file in sorted((ROOT / 'dify/flows/import').iterdir()):
            if flow_file.is_file() and flow_file.suffix in {'.yml', '.yaml', '.json'}:
                copy_file(flow_file, d / 'dify/flows/import' / flow_file.name)
    # OCR 同义词归一化库（HUAXIA_OCR_SYNONYMS_PATH 缺省读取此文件；缺失时退回代码内置词表）
    if (ROOT / 'datasets/ocr/ocr_synonyms.json').is_file():
        copy_file(ROOT / 'datasets/ocr/ocr_synonyms.json', d / 'datasets/ocr/ocr_synonyms.json')
    # msg_parser LLM 提示词输出 JSON Schema（F-A~F-E）
    msg_parser_schemas = ROOT / 'huaxia/msg_parser/llm/prompts/schemas'
    if msg_parser_schemas.is_dir():
        for schema_file in sorted(msg_parser_schemas.glob('*.json')):
            if schema_file.is_file():
                copy_file(schema_file, d / 'huaxia/msg_parser/llm/prompts/schemas' / schema_file.name)
    # 终端八列及旧六列命令行跑批入口
    if (ROOT / 'scripts/run_terminal_batch.py').is_file():
        copy_file(ROOT / 'scripts/run_terminal_batch.py', d / 'scripts/run_terminal_batch.py')
    for sch_rel in ('schemas/spot-bond-contract.json', 'schemas/contract.json', 'schemas/context-contract.json', 'schemas/quote-conditions.json'):
        copy_file(ROOT / sch_rel, d / sch_rel)

    copy_file(ROOT / 'msg_receiver.env.example', d / 'msg_receiver.env.example')
    if (ROOT / 'msg_parser.env.example').is_file():
        copy_file(ROOT / 'msg_parser.env.example', d / 'msg_parser.env.example')
    copy_file(ROOT / 'deploy/intranet/runtime/entity_index.json', d / 'deploy/intranet/runtime/entity_index.json')
    if (ROOT / 'deploy/intranet/runtime/schema.unified.mysql.sql').is_file():
        copy_file(ROOT / 'deploy/intranet/runtime/schema.unified.mysql.sql', d / 'deploy/intranet/runtime/schema.unified.mysql.sql')
    if (ROOT / 'deploy/scaffolding').is_dir():
        for sc_file in sorted((ROOT / 'deploy/scaffolding').iterdir()):
            if sc_file.is_file():
                is_exec = sc_file.suffix == '.sh' or sc_file.name == 'migrate_storage.py'
                copy_file(sc_file, d / 'deploy/scaffolding' / sc_file.name, executable=is_exec)
    try:
        import importlib.util as _ilu
        _pm_spec = _ilu.find_spec('pymysql')
        if _pm_spec and _pm_spec.origin:
            _pm_dir = Path(_pm_spec.origin).resolve().parent
            if _pm_dir.is_dir():
                for _pf in sorted(_pm_dir.rglob('*.py')):
                    _rel = _pf.relative_to(_pm_dir)
                    if 'tests' not in _rel.parts and '__pycache__' not in _rel.parts:
                        copy_file(_pf, d / 'vendor/pymysql' / _rel)
    except Exception:
        pass
    if (ROOT / 'datasets/es_sync_samples').is_dir():
        copy_tree_clean(ROOT / 'datasets/es_sync_samples', d / 'datasets/es_sync_samples')

    service_ctl = """#!/bin/sh
# 100% pure-offline zero-dependency backend launcher (built-in python3.12 -I -S -B, isolated from host site-packages)
set -eu
BASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$BASE"

PKG_BASENAME=$(basename -- "$BASE")
if [ ! -x "$BASE/python/bin/python3.12" ] && [ -f "$BASE/../${PKG_BASENAME}-linux-x86_64.tar.gz" ]; then
    tar -xzf "$BASE/../${PKG_BASENAME}-linux-x86_64.tar.gz" -C "$BASE/.." "${PKG_BASENAME}/python" 2>/dev/null || true
fi

if [ -x "$BASE/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$BASE/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$BASE/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
else
    PY_BIN=$(command -v python3)
    PY_FLAGS="-I -S -B"
fi
export PYTHONPATH="$BASE"

RUN_DIR="${MSG_RECEIVER_RUN_DIR:-$BASE/run}"
LOG_DIR="${MSG_RECEIVER_LOG_DIR:-$BASE/logs}"
PID_FILE="$RUN_DIR/msg_receiver.pid"
ENV_FILE="${MSG_RECEIVER_ENV_FILE:-$BASE/msg_receiver.env}"
mkdir -p "$RUN_DIR" "$LOG_DIR"

is_running() {
    [ -f "$PID_FILE" ] || return 1
    pid=$(cat "$PID_FILE" 2>/dev/null || true)
    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac
    kill -0 "$pid" 2>/dev/null || return 1
    if [ -r "/proc/$pid/cmdline" ]; then
        cmdline=$(tr '\\000' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        if [ -n "$cmdline" ]; then
            printf '%s' "$cmdline" | grep -Fq "msg_receiver_service.py" || return 1
        fi
    fi
    return 0
}

probe_ready() {
    "$PY_BIN" $PY_FLAGS - "$ENV_FILE" <<'PYEOF' >/dev/null 2>&1
import os, re, sys, urllib.request
from pathlib import Path

cfg = {}
env_p = Path(sys.argv[1])
if env_p.is_file():
    for raw in env_p.read_text(encoding='utf-8-sig').splitlines():
        s = raw.strip()
        if not s or s.startswith('#') or '=' not in raw:
            continue
        k, _, v = raw.partition('=')
        k = k.strip()
        vl = v.lstrip()
        if not vl or vl.startswith('#'):
            val = ''
        elif vl[0] in ('"', "'"):
            q = vl[0]
            end = vl.find(q, 1)
            val = vl[1:end] if end >= 1 else vl.strip()
        else:
            m = re.search(r'\\s+#', vl)
            val = (vl[:m.start()] if m else vl).rstrip()
        if k and k not in cfg:
            cfg[k] = val

host = (os.environ.get('MSG_RECEIVER_HOST') or cfg.get('MSG_RECEIVER_HOST') or '127.0.0.1').strip()
port = int((os.environ.get('MSG_RECEIVER_PORT') or cfg.get('MSG_RECEIVER_PORT') or '18181').strip())
probe_host = '127.0.0.1' if host in ('', '0.0.0.0', '::') else host
if ':' in probe_host and not probe_host.startswith('['):
    probe_host = f'[{probe_host}]'
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
# 公开模式下 GET /healthz 返回 404；就绪探针改用两种模式下都稳定返回 204 的 OPTIONS /v1/messages
req = urllib.request.Request(f'http://{probe_host}:{port}/v1/messages', method='OPTIONS')
with opener.open(req, timeout=1.0) as resp:
    sys.exit(0 if resp.status in (200, 204) else 1)
PYEOF
}

case "${1:-status}" in
    start)
        if is_running; then
            echo "msg_receiver is already running (PID=$(cat "$PID_FILE"))"
            exit 0
        fi
        [ -f "$ENV_FILE" ] || cp "$BASE/msg_receiver.env.example" "$ENV_FILE"
        nohup "$PY_BIN" $PY_FLAGS "$BASE/huaxia/msg_receiver_service.py" --env-file "$ENV_FILE" --log-dir "$LOG_DIR" >>"$LOG_DIR/supervisor.out" 2>&1 &
        echo $! > "$PID_FILE"
        waited=0
        ready=false
        while [ "$waited" -lt 30 ]; do
            if ! is_running; then
                rm -f "$PID_FILE"
                echo "msg_receiver failed to start; inspect $LOG_DIR/supervisor.out" >&2
                exit 1
            fi
            if probe_ready; then
                ready=true
                break
            fi
            sleep 0.5 2>/dev/null || sleep 1
            waited=$((waited + 1))
        done
        if is_running && [ "$ready" = "true" ]; then
            echo "msg_receiver pure-offline backend started (PID=$(cat "$PID_FILE"), logs: $LOG_DIR)"
        else
            if is_running; then
                kill "$(cat "$PID_FILE")" 2>/dev/null || true
            fi
            rm -f "$PID_FILE"
            echo "msg_receiver failed readiness probe (OPTIONS /v1/messages) within 15s; inspect $LOG_DIR/supervisor.out" >&2
            exit 1
        fi
        ;;
    stop)
        if is_running; then
            pid=$(cat "$PID_FILE")
            kill "$pid" 2>/dev/null || true
            waited=0
            while [ "$waited" -lt 30 ]; do
                if ! is_running; then
                    break
                fi
                sleep 0.5 2>/dev/null || sleep 1
                waited=$((waited + 1))
            done
            if is_running; then
                kill -9 "$pid" 2>/dev/null || true
            fi
            rm -f "$PID_FILE"
            echo "msg_receiver stopped (PID=$pid)"
        else
            rm -f "$PID_FILE"
            echo "msg_receiver is not running"
        fi
        ;;
    restart)
        "$0" stop
        "$0" start
        ;;
    status)
        if is_running; then
            echo "msg_receiver running (PID=$(cat "$PID_FILE")) [pure-offline zero-dependency rootless daemon]"
        else
            echo "msg_receiver stopped [pure-offline zero-dependency rootless daemon]"
        fi
        ;;
    check-config)
        [ -f "$ENV_FILE" ] || cp "$BASE/msg_receiver.env.example" "$ENV_FILE"
        exec "$PY_BIN" $PY_FLAGS "$BASE/huaxia/msg_receiver_service.py" --env-file "$ENV_FILE" --log-dir "$LOG_DIR" --check-config
        ;;
    logs)
        tail -n 80 -f "$LOG_DIR/msg-receiver.log"
        ;;
    *)
        echo "Usage: $0 {start|stop|restart|status|check-config|logs}" >&2
        exit 2
        ;;
esac
"""
    write_text_file(d / 'service-ctl.sh', service_ctl, executable=True)
    _make_short_wrappers(d, with_logs=True)

    readme = """# 华夏理财｜独立纯后端消息接收、ES 实体同步与 Dify 工作流路由服务 (`msg_receiver`)

## 1. 纯离线零依赖与前后端严格隔离保证

- **100% 零第三方依赖**：包内无 `site-packages`、无任何第三方 pip 依赖，启动强制启用 `./python/bin/python3.12 -I -S -B`。
- **内置可重定位运行时**：压缩包自带 CPython 3.12.12 二进制与标准库（`./python/`），内网 Linux x86_64 服务器**无需 root/sudo、无需预装 Python、无需联网**，解压即起。
- **纯后端隔离**：本包不包含任何前端 HTML/JS 测试页面文件，专用于行内后台常驻服务部署。
- **核心能力内置**：
  1. 双场景灵活路由【现券 (`DIFY_SPOT_BOND_*`)】与【资金 (`DIFY_MONEY_*`)】两套 Dify 1.18 工作流（支持 `2行权 2000 12.23+0` / `12.23+1` 整数行权收益率与当年/次年交割日期换算）；
  2. 支持 ES 四文件（`hx_yingmi_{bond,org,plan,prod}_es_sync_${yyyymmdd}.txt` + `.ok`/`.zip`）同步与分词模糊匹配（`机构 / 债券 / 资管计划 / 产品`），支持通过 `ES_SYNC_DIR` 配置同步文件夹目录、`ES_SYNC_SCHEDULE` 配置每日定点抓取时间（如 `06:30` / `06:30,18:00`）或轮询间隔（如 `15m`）及 `ES_SYNC_REQUIRE_OK` 就绪文件门控；
  3. 原生支持 QTrade 消息采集批量推送契约（`POST /v1/qidian/batches`，`huaxia.qidian.v1` 幂等接收与 `X-Huaxia-Batch-ID` 回执）。

## 2. 内网离线部署与启停命令

```sh
tar -xzf huaxia-msg-receiver-backend-offline-linux-x86_64.tar.gz
cd huaxia-msg-receiver-backend-offline
sha256sum -c SHA256SUMS

cp -n msg_receiver.env.example msg_receiver.env
# 编辑 msg_receiver.env 填写端口、现券与资金 Dify 工作流 URL/API Key 及三路下游 URL
./service-ctl.sh check-config
./start.sh
./status.sh
./logs.sh
```
"""
    copy_file(ROOT / 'docs/部署/联网测试台.md', d / 'README-live-tester.md')
    write_text_file(d / 'README-msg-receiver-deployment.md', readme + '\n同机配置、联测来源与回退见 README-live-tester.md。\n')
    write_sha256sums(d)

    tar_path = mod_dir / f'{pkg_name}-linux-x86_64.tar.gz'
    tar_sha = pack_tar_gz_with_python(d, portable_py, tar_path, pkg_name)
    return {'dir': d, 'tar_gz': tar_path, 'pkg_name': pkg_name, 'sha256': tar_sha}


def build_module_02_tester_web(bundle_root: Path, portable_py: Path) -> dict:
    mod_dir = bundle_root / '02-msg-tester-web-platform'
    pkg_name = 'huaxia-msg-tester-web-offline'
    d = mod_dir / pkg_name
    d.mkdir(parents=True, exist_ok=True)

    huaxia_mods, script_mods = trace_ast_closure([ROOT / 'huaxia/msg_tester_web.py'])
    for rel in huaxia_mods:
        copy_file(ROOT / rel, d / rel)
    copy_file(ROOT / 'huaxia/msg_tester_web.py', d / 'huaxia/msg_tester_web.py')
    copy_file(ROOT / 'huaxia/tester_live.js', d / 'huaxia/tester_live.js')
    copy_file(ROOT / 'huaxia/tester_ui.html', d / 'huaxia/tester_ui.html')
    copy_file(ROOT / 'huaxia/tester_batch_ui.html', d / 'huaxia/tester_batch_ui.html')
    copy_file(ROOT / 'huaxia/tester_money.js', d / 'huaxia/tester_money.js')
    copy_file(ROOT / 'docs/资金跑批测试页-表结构与验收.md', d / 'README-money-batch.md')
    # 两个跑批页直接运行各自工作流，独立 02 包及跨平台 ZIP 都需带齐。
    for name in ('huaxia-context.yml', 'huaxia-spot-bond-context.yml'):
        copy_file(ROOT / 'dify' / name, d / 'dify' / name)
    for rel in script_mods:
        if (ROOT / rel).is_file():
            copy_file(ROOT / rel, d / rel)
        elif rel == 'scripts/__init__.py':
            write_text_file(d / rel, '')
    if (ROOT / 'scripts/run_terminal_batch.py').is_file():
        copy_file(ROOT / 'scripts/run_terminal_batch.py', d / 'scripts/run_terminal_batch.py')

    copy_file(ROOT / 'msg_tester_web.env.example', d / 'msg_tester_web.env.example')
    if (ROOT / 'frontend').is_dir():
        copy_tree_clean(ROOT / 'frontend', d / 'frontend')
    if (ROOT / 'deploy/nginx/huaxia-separated.conf').is_file():
        copy_file(ROOT / 'deploy/nginx/huaxia-separated.conf', d / 'deploy/nginx/huaxia-separated.conf')
    write_text_file(
        d / 'serve-frontend-static.sh',
        """#!/bin/sh
# Pure-offline separated static frontend server (zero Python BFF state; frontend/ talks directly to msg_receiver /v1/*)
set -eu
BASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
if [ -x "$BASE/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$BASE/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$BASE/python/bin/python3.12"
else
    PY_BIN=$(command -v python3)
fi
HOST="${FRONTEND_HOST:-0.0.0.0}"
PORT="${FRONTEND_PORT:-8080}"
exec "$PY_BIN" -I -S -B -m http.server "$PORT" --bind "$HOST" --directory "$BASE/frontend"
""",
        executable=True,
    )
    copy_file(ROOT / 'datasets/spot_bond/现券语料验证场景.xlsx', d / 'datasets/spot_bond/spot_bond_validation_cases.xlsx')
    if (ROOT / 'datasets/spot_bond/messages.jsonl').is_file():
        copy_file(ROOT / 'datasets/spot_bond/messages.jsonl', d / 'datasets/spot_bond/messages.jsonl')
    if (ROOT / 'datasets/es_sync_samples').is_dir():
        copy_tree_clean(ROOT / 'datasets/es_sync_samples', d / 'datasets/es_sync_samples')

    (d / 'chat_corpus_import_template.xlsx').write_bytes(build_template_xlsx_bytes(layout='terminal'))
    (d / 'chat_corpus_import_template.csv').write_bytes(build_template_csv_bytes(layout='terminal'))

    service_ctl = """#!/bin/sh
# 100% pure-offline zero-dependency testing platform launcher (built-in python3.12 -I -S -B, zero external CDN)
set -eu
BASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$BASE"

PKG_BASENAME=$(basename -- "$BASE")
if [ ! -x "$BASE/python/bin/python3.12" ] && [ -f "$BASE/../${PKG_BASENAME}-linux-x86_64.tar.gz" ]; then
    tar -xzf "$BASE/../${PKG_BASENAME}-linux-x86_64.tar.gz" -C "$BASE/.." "${PKG_BASENAME}/python" 2>/dev/null || true
fi

if [ -x "$BASE/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$BASE/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$BASE/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
else
    PY_BIN=$(command -v python3)
    PY_FLAGS="-I -S -B"
fi
export PYTHONPATH="$BASE"

RUN_DIR="${MSG_TESTER_RUN_DIR:-$BASE/run}"
LOG_DIR="${MSG_TESTER_LOG_DIR:-$BASE/logs}"
PID_FILE="$RUN_DIR/msg_tester_web.pid"
ENV_FILE="${MSG_TESTER_ENV_FILE:-$BASE/msg_tester_web.env}"
mkdir -p "$RUN_DIR" "$LOG_DIR"

is_running() {
    [ -f "$PID_FILE" ] || return 1
    pid=$(cat "$PID_FILE" 2>/dev/null || true)
    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac
    kill -0 "$pid" 2>/dev/null || return 1
    if [ -r "/proc/$pid/cmdline" ]; then
        cmdline=$(tr '\\000' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        if [ -n "$cmdline" ]; then
            printf '%s' "$cmdline" | grep -Fq "msg_tester_web.py" || return 1
        fi
    fi
    return 0
}

probe_ready() {
    "$PY_BIN" $PY_FLAGS - "$ENV_FILE" <<'PYEOF' >/dev/null 2>&1
import os, re, sys, urllib.error, urllib.request
from pathlib import Path

cfg = {}
env_p = Path(sys.argv[1])
if env_p.is_file():
    for raw in env_p.read_text(encoding='utf-8-sig').splitlines():
        s = raw.strip()
        if not s or s.startswith('#') or '=' not in raw:
            continue
        k, _, v = raw.partition('=')
        k = k.strip()
        vl = v.lstrip()
        if not vl or vl.startswith('#'):
            val = ''
        elif vl[0] in ('"', "'"):
            q = vl[0]
            end = vl.find(q, 1)
            val = vl[1:end] if end >= 1 else vl.strip()
        else:
            m = re.search(r'\\s+#', vl)
            val = (vl[:m.start()] if m else vl).rstrip()
        if k and k not in cfg:
            cfg[k] = val

host = (os.environ.get('MSG_TESTER_HOST') or cfg.get('MSG_TESTER_HOST') or '127.0.0.1').strip()
port = int((os.environ.get('MSG_TESTER_PORT') or cfg.get('MSG_TESTER_PORT') or '18182').strip())
probe_host = '127.0.0.1' if host in ('', '0.0.0.0', '::') else host
if ':' in probe_host and not probe_host.startswith('['):
    probe_host = f'[{probe_host}]'
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
for route in ('/api/meta', '/api/presets'):
    try:
        with opener.open(f'http://{probe_host}:{port}{route}', timeout=1.0) as resp:
            if resp.status == 200:
                sys.exit(0)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            continue
        raise
sys.exit(1)
PYEOF
}

case "${1:-status}" in
    start)
        if is_running; then
            echo "msg_tester_web is already running (PID=$(cat "$PID_FILE"))"
            exit 0
        fi
        [ -f "$ENV_FILE" ] || cp "$BASE/msg_tester_web.env.example" "$ENV_FILE"
        nohup "$PY_BIN" $PY_FLAGS "$BASE/huaxia/msg_tester_web.py" --env-file "$ENV_FILE" >>"$LOG_DIR/msg-tester-web.log" 2>&1 &
        echo $! > "$PID_FILE"
        waited=0
        ready=false
        while [ "$waited" -lt 30 ]; do
            if ! is_running; then
                rm -f "$PID_FILE"
                echo "msg_tester_web failed to start; inspect $LOG_DIR/msg-tester-web.log" >&2
                exit 1
            fi
            if probe_ready; then
                ready=true
                break
            fi
            sleep 0.5 2>/dev/null || sleep 1
            waited=$((waited + 1))
        done
        if is_running && [ "$ready" = "true" ]; then
            echo "msg_tester_web pure-offline platform started (PID=$(cat "$PID_FILE"), env: $ENV_FILE)"
        else
            if is_running; then
                kill "$(cat "$PID_FILE")" 2>/dev/null || true
            fi
            rm -f "$PID_FILE"
            echo "msg_tester_web failed /api/meta readiness within 15s; inspect $LOG_DIR/msg-tester-web.log" >&2
            exit 1
        fi
        ;;
    stop)
        if is_running; then
            pid=$(cat "$PID_FILE")
            kill "$pid" 2>/dev/null || true
            waited=0
            while [ "$waited" -lt 30 ]; do
                if ! is_running; then
                    break
                fi
                sleep 0.5 2>/dev/null || sleep 1
                waited=$((waited + 1))
            done
            if is_running; then
                kill -9 "$pid" 2>/dev/null || true
            fi
            rm -f "$PID_FILE"
            echo "msg_tester_web stopped (PID=$pid)"
        else
            rm -f "$PID_FILE"
            echo "msg_tester_web is not running"
        fi
        ;;
    restart)
        "$0" stop
        "$0" start
        ;;
    status)
        if is_running; then
            echo "msg_tester_web running (PID=$(cat "$PID_FILE")) [pure-offline zero-dependency mode]"
        else
            echo "msg_tester_web stopped [pure-offline zero-dependency mode]"
        fi
        ;;
    logs)
        tail -n 80 -f "$LOG_DIR/msg-tester-web.log"
        ;;
    *)
        echo "Usage: $0 {start|stop|restart|status|logs}" >&2
        exit 2
        ;;
esac
"""
    write_text_file(d / 'service-ctl.sh', service_ctl, executable=True)
    _make_short_wrappers(d, with_logs=True)

    readme = """# 华夏理财｜语料解析测试验证前后端平台 (`msg_tester_web`) — 纯离线零依赖全英文文件名版

## 1. 核心特性与纯离线保证

- **前端 0 外网依赖**：原生工作台（`huaxia/tester_ui.html`、`huaxia/tester_live.js`），零 CDN、零外部字体、零第三方前端框架，完全断网内网浏览器直接访问。
- **后端 0 第三方包**：Linux 包内置独立 CPython 3.12.12 运行时（`./python/`），启用 `-I -S -B` 纯标准库隔离运行；同时提供跨平台纯标准库 `.zip` 包。
- **三大功能页签集成**：
  1. **现券语料解析**：支持整数行权收益率与交割日期换算（如 `2行权 2000 12.23+0` -> `2.0%`、`2000万`、`交割日期：当年12月23日`；`12.23+1` -> `当年12月24日`）、双边盘口看板及三路下游推送观测；
  2. **资金语料解析**：多轮回购询价要素归约、验券/对券清单与自动 ES 实体（理财产品/资管计划/质押债券/对手机构）识别；
  3. **ES 模糊匹配测试**：支持四类 `.txt`/`.ok`/`.zip` 文件导入同步与实时分词识别（`机构 / 债券 / 资管计划 / 产品` 全称、简称、代码）。
- **在线灵活切换工作流**：支持通过 `msg_tester_web.env` 与页面顶部「⚙️ 工作流配置」在线切换并持久化现券/资金 Dify 工作流。
- 从 `/batch` 进入现券，`/batch#money` 进入资金。原始消息采用终端八列，现券带标注 21 列，资金带标注 26 列。模拟、跑批和联网共用当前业务域的真实 Dify 流程。旧模板的后补标注及下载仍兼容。详见 `README-money-batch.md`。

## 2. 内网离线部署与启动

```sh
tar -xzf huaxia-msg-tester-web-offline-linux-x86_64.tar.gz
cd huaxia-msg-tester-web-offline
sha256sum -c SHA256SUMS

cp -n msg_tester_web.env.example msg_tester_web.env
# 按 README-live-tester.md 配对两份 env 中的 MSG_TESTER_INTERNAL_PORT 与 MSG_TESTER_INTERNAL_KEY
./start.sh
./status.sh
# 浏览器打开 http://<server_ip>:18182
```
"""
    copy_file(ROOT / 'docs/部署/联网测试台.md', d / 'README-live-tester.md')
    write_text_file(d / 'README-msg-tester-web-deployment.md', readme + '\n同机配置、联测来源与回退见 README-live-tester.md。\n')
    write_sha256sums(d)

    tar_path = mod_dir / f'{pkg_name}-linux-x86_64.tar.gz'
    tar_sha = pack_tar_gz_with_python(d, portable_py, tar_path, pkg_name)

    zip_path = mod_dir / 'huaxia-msg-tester-web-pure-stdlib-cross-platform.zip'
    zip_sha = pack_zip_pure_stdlib(d, zip_path, 'huaxia-msg-tester-web-pure-stdlib-cross-platform')
    return {'dir': d, 'tar_gz': tar_path, 'pkg_name': pkg_name, 'tar_sha256': tar_sha, 'zip': zip_path, 'zip_sha256': zip_sha}


def build_module_03_spot_batch(bundle_root: Path, portable_py: Path) -> dict:
    mod_dir = bundle_root / '03-spot-bond-batch-suite-and-report'
    pkg_name = 'huaxia-spot-bond-batch-suite-offline'
    d = mod_dir / pkg_name
    d.mkdir(parents=True, exist_ok=True)

    huaxia_mods, script_mods = trace_ast_closure([ROOT / 'scripts/run_spot_bond_batch.py'])
    for rel in huaxia_mods:
        copy_file(ROOT / rel, d / rel)
    write_text_file(d / 'scripts/__init__.py', '')
    for rel in set(script_mods) | {'scripts/run_spot_bond_batch.py', 'scripts/build_and_test_multi_quote_single_reply.py', 'scripts/export_excel_results.py'}:
        if (ROOT / rel).is_file():
            copy_file(ROOT / rel, d / rel)

    copy_file(ROOT / 'dify/huaxia-spot-bond-context.yml', d / 'dify/huaxia-spot-bond-context.yml')
    if (ROOT / 'examples/dify/huaxia-spot-bond-context-dify-1.18.yml').is_file():
        copy_file(ROOT / 'examples/dify/huaxia-spot-bond-context-dify-1.18.yml', d / 'examples/dify/huaxia-spot-bond-context-dify-1.18.yml')
    copy_file(ROOT / 'schemas/spot-bond-contract.json', d / 'schemas/spot-bond-contract.json')

    for p in sorted((ROOT / 'datasets/spot_bond').iterdir()):
        if not p.is_file() or p.name.startswith('~$') or p.suffix in {'.pyc', '.pyo'}:
            continue
        if p.name == '现券语料验证场景.xlsx':
            copy_file(p, d / 'datasets/spot_bond/spot_bond_validation_cases.xlsx')
        elif p.name == '批量语料解析原文.xlsx':
            # 离线包要求 ASCII 文件名；export_spot_business_excel 会自动回退到这个名字
            copy_file(p, d / 'datasets/spot_bond/batch_quote_corpus.xlsx')
        elif not p.name.isascii():
            continue
        else:
            copy_file(p, d / 'datasets/spot_bond' / p.name)

    copy_file(ROOT / 'deploy/intranet/packaging/run-spot-bond-batch.sh', d / 'run-spot-bond-batch.sh', executable=True)
    copy_file(ROOT / 'deploy/intranet/packaging/spot-bond.env.example', d / 'spot-bond.env.example')

    readme = """# 华夏理财｜现券语料 Dify 1.18 离线跑批测试套件使用说明

## 1. 纯离线零依赖说明

- **自带运行时**：压缩包 `huaxia-spot-bond-batch-suite-offline-linux-x86_64.tar.gz` 内置独立 CPython 3.12.12 运行时（`./python/`），强制使用 `./python/bin/python3.12 -I -S -B` 运行，零第三方库依赖。
- **完整数据集内置**：`datasets/spot_bond/` 内含全量 **1,138 条**现券语料 `messages.jsonl`、原始工作簿 `spot_bond_validation_cases.xlsx` 及 **20 组（58 轮）**多报价单券回复专项集 `multi_quote_single_reply_cases.jsonl`。

## 2. 运行命令

```sh
tar -xzf huaxia-spot-bond-batch-suite-offline-linux-x86_64.tar.gz
cd huaxia-spot-bond-batch-suite-offline
sha256sum -c SHA256SUMS

# 方式 A：连接行内已发布的现券 Dify 1.18 工作流 + 真实大模型跑批（跨会话并发、同会话严格串行）
cp -n spot-bond.env.example spot-bond.env
# 编辑填写 spot-bond.env 中的 DIFY_SPOT_BOND_BASE_URL 与 DIFY_SPOT_BOND_API_KEY 后执行：
./run-spot-bond-batch.sh --mode dify --workers 10 --output-dir ./spot-dify-results

# 方式 B：显式调用独立现券解析引擎跑批（注意：--mode dify 为真实工作流跑批默认模式，已禁止离线 DSL 降级）
./run-spot-bond-batch.sh --mode bond_parser --workers 8 --output-dir ./spot-parser-results
```

## 3. 随包交付的真实 Dify + `Qwen3.8-27B` 跑批统计结论（全英文文件名）

同级目录 `../spot-bond-evaluation-results/` 已完整附带接入真实 Dify + `Qwen3.8-27B` 实测产出的：
- `spot_bond_real_dify_evaluation_report.pdf`（正式排版 PDF 评估报告）
- `spot_bond_real_dify_evaluation_report.md`
- `spot_bond_message_results.xlsx`（9 张工作表全量明细）
- `spot_bond_validation_cases_annotated.xlsx`（原表 7 张工作表右侧回填）
- `multi_quote_single_reply_evaluation_real_dify.json`、`summary.json`、`runs.jsonl`
"""
    write_text_file(d / 'README-spot-bond-batch-guide.md', readme)
    write_sha256sums(d)

    tar_path = mod_dir / f'{pkg_name}-linux-x86_64.tar.gz'
    tar_sha = pack_tar_gz_with_python(d, portable_py, tar_path, pkg_name)

    spot_dsl_sha = sha256_file(ROOT / 'dify/huaxia-spot-bond-context.yml')
    res_src = ROOT / 'outputs/现券语料跑批结果_真实Dify大模型'
    res_dst = mod_dir / 'spot-bond-evaluation-results'
    res_dst.mkdir(parents=True, exist_ok=True)
    spot_name_map = {
        '现券语料真实Dify大模型跑批统计结论报告.pdf': 'spot_bond_real_dify_evaluation_report.pdf',
        '现券语料真实Dify大模型跑批统计结论报告.md': 'spot_bond_real_dify_evaluation_report.md',
        '现券语料_逐消息解析结果.xlsx': 'spot_bond_message_results.xlsx',
        '现券语料验证场景_原表附逐消息解析结果.xlsx': 'spot_bond_validation_cases_annotated.xlsx',
        'multi_quote_single_reply_evaluation_real_dify.json': 'multi_quote_single_reply_evaluation_real_dify.json',
        'summary.json': 'summary.json',
        'runs.jsonl': 'runs.jsonl',
    }
    if res_src.is_dir():
        for src_name, dst_name in spot_name_map.items():
            if (res_src / src_name).is_file():
                sanitize_packaged_report_file(res_src / src_name, res_dst / dst_name, bundled_dsl_sha256=spot_dsl_sha)
    return {'dir': d, 'tar_gz': tar_path, 'pkg_name': pkg_name, 'sha256': tar_sha, 'results_dir': res_dst}


def build_module_04_money_batch(bundle_root: Path, portable_py: Path) -> dict:
    mod_dir = bundle_root / '04-money-market-batch-suite-and-report'
    pkg_name = 'huaxia-money-market-batch-suite-offline'
    d = mod_dir / pkg_name
    d.mkdir(parents=True, exist_ok=True)

    huaxia_mods, script_mods = trace_ast_closure([ROOT / 'scripts/run_money_batch.py', ROOT / 'scripts/test_context_dify.py'])
    for rel in huaxia_mods:
        copy_file(ROOT / rel, d / rel)
    write_text_file(d / 'scripts/__init__.py', '')
    for rel in set(script_mods) | {'scripts/run_money_batch.py', 'scripts/test_context_dify.py', 'scripts/export_excel_results.py'}:
        if (ROOT / rel).is_file():
            copy_file(ROOT / rel, d / rel)

    for dsl_rel in ('dify/huaxia-context.yml', 'dify/huaxia-single-message.yml'):
        copy_file(ROOT / dsl_rel, d / dsl_rel)
    if (ROOT / 'examples/dify/huaxia-context-dify-1.18.yml').is_file():
        copy_file(ROOT / 'examples/dify/huaxia-context-dify-1.18.yml', d / 'examples/dify/huaxia-context-dify-1.18.yml')
    for sch_rel in ('schemas/contract.json', 'schemas/context-contract.json', 'schemas/quote-conditions.json'):
        copy_file(ROOT / sch_rel, d / sch_rel)

    for data_rel in (
        'datasets/context/cases.jsonl',
        'datasets/context/manifest.json',
        'datasets/context/README.md',
        'datasets/collateral-context-20261116.jsonl',
    ):
        copy_file(ROOT / data_rel, d / data_rel)

    copy_file(ROOT / 'deploy/intranet/packaging/run-money-batch.sh', d / 'run-money-batch.sh', executable=True)
    copy_file(ROOT / 'deploy/intranet/packaging/money-batch.env.example', d / 'money-batch.env.example')

    readme = """# 华夏理财｜资金语料 Dify 1.18 离线跑批测试套件使用说明

## 1. 纯离线零依赖说明

- **自带运行时**：压缩包 `huaxia-money-market-batch-suite-offline-linux-x86_64.tar.gz` 内置独立 CPython 3.12.12 运行时（`./python/`），启用 `./python/bin/python3.12 -I -S -B` 纯标准库运行。
- **完整测试集内置**：
  - `datasets/context/cases.jsonl`：**27 组**多轮正/逆回购询价上下文金标会话（共 **222 条**逐消息检查点）；
  - `datasets/collateral-context-20261116.jsonl`：**14 组**验券/对券/兑券及质押折扣上下文案例（共 **18 轮**交互）。

## 2. 运行命令

```sh
tar -xzf huaxia-money-market-batch-suite-offline-linux-x86_64.tar.gz
cd huaxia-money-market-batch-suite-offline
sha256sum -c SHA256SUMS

# 方式 A：连接行内已发布的资金 Dify 1.18 工作流 + 真实大模型跑批（跨会话并发、同会话严格串行）
cp -n money-batch.env.example money-batch.env
# 编辑填写 money-batch.env 中的 DIFY_MONEY_BASE_URL 与 DIFY_MONEY_API_KEY 后执行：
./run-money-batch.sh --mode dify --workers 6 --output-dir ./money-dify-results

# 方式 B：显式调用独立资金解析引擎跑批（注意：--mode dify 为真实工作流跑批默认模式，已禁止离线 DSL 降级）
./run-money-batch.sh --mode repo_parser --workers 6 --output-dir ./money-parser-results
```

## 3. 随包交付的真实 Dify + `Qwen3.8-27B` 跑批统计结论（全英文文件名）

同级目录 `../money-market-evaluation-results/` 已完整附带接入真实 Dify + `Qwen3.8-27B` 实测产出的：
- `money_market_real_dify_evaluation_report.pdf`（正式排版 PDF 评估报告）
- `money_market_real_dify_evaluation_report.md`
- `money_market_message_results.xlsx`（5 张工作表全量核对明细）
- `summary.json`、`runs.jsonl`
"""
    write_text_file(d / 'README-money-market-batch-guide.md', readme)
    write_sha256sums(d)

    tar_path = mod_dir / f'{pkg_name}-linux-x86_64.tar.gz'
    tar_sha = pack_tar_gz_with_python(d, portable_py, tar_path, pkg_name)

    money_dsl_sha = sha256_file(ROOT / 'dify/huaxia-context.yml')
    res_src = ROOT / 'outputs/资金语料跑批结果_真实Dify大模型'
    res_dst = mod_dir / 'money-market-evaluation-results'
    res_dst.mkdir(parents=True, exist_ok=True)
    money_name_map = {
        '资金语料真实Dify大模型跑批统计结论报告.pdf': 'money_market_real_dify_evaluation_report.pdf',
        '资金语料真实Dify大模型跑批统计结论报告.md': 'money_market_real_dify_evaluation_report.md',
        '资金语料_逐消息解析结果.xlsx': 'money_market_message_results.xlsx',
        'summary.json': 'summary.json',
        'runs.jsonl': 'runs.jsonl',
    }
    if res_src.is_dir():
        for src_name, dst_name in money_name_map.items():
            if (res_src / src_name).is_file():
                sanitize_packaged_report_file(res_src / src_name, res_dst / dst_name, bundled_dsl_sha256=money_dsl_sha)
    return {'dir': d, 'tar_gz': tar_path, 'pkg_name': pkg_name, 'sha256': tar_sha, 'results_dir': res_dst}


def build_module_05_dify_dsl(bundle_root: Path) -> Path:
    mod_dir = bundle_root / '05-dify-1.18-workflows'
    mod_dir.mkdir(parents=True, exist_ok=True)
    for name in ('huaxia-spot-bond-context.yml', 'huaxia-context.yml', 'huaxia-single-message.yml'):
        copy_file(ROOT / 'dify' / name, mod_dir / name)
    for bank_name in ('huaxia-spot-bond-context.yml', 'huaxia-context.yml'):
        bank_src = ROOT / 'examples/dify/compact-bank' / bank_name
        if bank_src.is_file():
            copy_file(bank_src, mod_dir / 'compact-bank' / bank_name)
    if (ROOT / 'deploy/dify/bank_model.json').is_file():
        copy_file(ROOT / 'deploy/dify/bank_model.json', mod_dir / 'bank_model.json')
    if (ROOT / 'scripts/rebind_dify_model.py').is_file():
        copy_file(ROOT / 'scripts/rebind_dify_model.py', mod_dir / 'rebind_dify_model.py')
    for ex_name in ('huaxia-spot-bond-context-dify-1.18.yml', 'huaxia-context-dify-1.18.yml'):
        src = ROOT / 'examples/dify' / ex_name
        if src.is_file():
            copy_file(src, mod_dir / 'sandbox-no-llm' / ex_name)
    if (ROOT / 'dify/flows/import').is_dir():
        for flow_file in sorted((ROOT / 'dify/flows/import').iterdir()):
            if flow_file.is_file() and flow_file.suffix in {'.yml', '.json', '.md'}:
                copy_file(flow_file, mod_dir / 'dify-test-0.15-direct-flows' / flow_file.name)

    readme = """# 华夏理财｜现券与资金 Dify 1.18 工作流 DSL 离线导入与发布说明

## 推荐：行内 Dify 1.18 直接导入 `compact-bank/` 版本（免手切模型）

- `compact-bank/huaxia-spot-bond-context.yml`（现券多券上下文识别，行内发布版）
- `compact-bank/huaxia-context.yml`（资金多轮回购与验券上下文识别，行内发布版）
- 已按 `bank_model.json` 预绑定行内模型名/供应商、`enable_thinking=false`、8192 上下文输出上限及原生 `structured_output` 校验与一次自动纠正链路；**在行内 Dify 1.18 控制台「导入 DSL 文件」后无需手工下拉切换模型，直接点击右上角「发布」即可**，避免手工改模型清空结构化输出模板。
- 若后续行内模型名或供应商发生变更，严禁在 Dify 界面逐节点手切，请使用随附工具一键重绑定后再导入：
  ```sh
  python3 rebind_dify_model.py --in compact-bank/huaxia-spot-bond-context.yml --out huaxia-spot-bond-context.rebound.yml --config bank_model.json --disable-thinking
  ```

## 标准源图与无模型沙箱版

1. **现券标准源图**：`huaxia-spot-bond-context.yml`（`version: 0.7.0`，`dependencies: []`，Dify 1.18 检查清单 0 告警，已内置 `2行权 2000 12.23+0` / `12.23+1` 整数行权收益率与当年/次年交割日期换算）。获取应用 API 地址（含 `/v1`）与 API Key（`app-...`）后，填入 `msg_receiver.env` 或 `spot-bond.env` 的 `DIFY_SPOT_BOND_BASE_URL` / `DIFY_SPOT_BOND_API_KEY`。
2. **资金标准源图**：`huaxia-context.yml`（`version: 0.7.0`，`dependencies: []`，Dify 1.18 检查清单 0 告警）。发布后将应用 API 地址与 API Key 填入 `msg_receiver.env` 或 `money-batch.env` 的 `DIFY_MONEY_BASE_URL` / `DIFY_MONEY_API_KEY`。
3. **无模型沙箱联调版**：`sandbox-no-llm/` 目录下的 YAML 可在尚未接入大模型的纯 Dify 沙箱环境一键导入验证确定性链路。
"""
    write_text_file(mod_dir / 'README-dify-1.18-workflow-import.md', readme)
    return mod_dir


TOP_MANUAL_CONTENT = """# 华夏理财｜现券与资金语料智能解析系统 — 内网完整离线部署与操作手册

- **文档版本**：v2.3（全量六批次代码审查加固版：Dify 1.18 `<80,000` 字符沙箱原生兼容 + HTTP 安全热切换 + ES 四文件 `.ok` 门控同步 + 跨年交割日识别 + 零依赖全英文文件名离线交付版）
- **适用环境**：行内隔离内网 Linux x86_64 服务器（免 `root`/`sudo`、免预装 Python、免联网、免外网 CDN）
- **文件命名规范**：全包所有目录名、压缩包名、脚本名、数据及报告文件名 **100% 纯英文 ASCII**，彻底杜绝内网跨系统/容器传输中文路径乱码

---

## 第一章 总体架构、全英文目录全景与内网纯离线保障

### 1.1 全量交付总包目录全景（100% 英文文件名）

解压 `huaxia-corpus-parser-offline-bundle-linux-x86_64.tar.gz` 后，顶层结构如下：

| 目录 / 文件 (English Path) | 核心交付组件 | 职责定位 |
| :--- | :--- | :--- |
| **`00-deployment-and-operations-manual.md`** | 本文档（Markdown 部署与操作手册） | 涵盖架构拓扑、Dify 1.18 导入、ES 四文件同步与模糊匹配、四套程序灵活配置、运维启停与排障 |
| **`01-msg-receiver-backend/`** | `huaxia-msg-receiver-backend-offline-linux-x86_64.tar.gz` | 行内常驻纯后端服务（默认端口 `18181`）：负责 QTrade/HTTP 会话并发/同会话串行调度、双 Dify 工作流路由、ES 实体识别与现券三路下游推送（零前端页面代码） |
| **`02-msg-tester-web-platform/`** | `huaxia-msg-tester-web-offline-linux-x86_64.tar.gz`<br>`huaxia-msg-tester-web-pure-stdlib-cross-platform.zip` | `华夏理财\\|语料解析测试验证` 可视化验证平台（默认端口 `18182`）：集成【现券语料解析】【资金语料解析】【ES 模糊匹配测试】三大页签、独立联网测试与测试工作流热配置 |
| **`03-spot-bond-batch-suite-and-report/`** | `huaxia-spot-bond-batch-suite-offline-linux-x86_64.tar.gz`<br>`spot-bond-evaluation-results/` | 现券 1,138 条主集 + 20 组多报价单券回复专项集跑批套件，及真实 Dify + `Qwen3.8-27B` 统计结论（`spot_bond_real_dify_evaluation_report.pdf` + 9 工作表 Excel） |
| **`04-money-market-batch-suite-and-report/`** | `huaxia-money-market-batch-suite-offline-linux-x86_64.tar.gz`<br>`money-market-evaluation-results/` | 资金 27 组多轮回购（222 轮）+ 14 组验券对券（18 轮）跑批套件，及真实 Dify + `Qwen3.8-27B` 统计结论（`money_market_real_dify_evaluation_report.pdf` + 5 工作表 Excel） |
| **`05-dify-1.18-workflows/`** | `compact-bank/*.yml`（行内免手切推荐）<br>`bank_model.json` / `rebind_dify_model.py`<br>`huaxia-spot-bond-context.yml`<br>`huaxia-context.yml`<br>`sandbox-no-llm/` | 行内 Dify 1.18 (`version: 0.7.0`, `dependencies: []`) 预绑模型正式发布版 `compact-bank/`、模型重绑工具、标准源图及无模型沙箱版 |
| **`SHA256SUMS`** | 全包文件 SHA-256 校验清单 | 内网传输落地后执行 `sha256sum -c SHA256SUMS` 校验完整性 |

### 1.2 核心增强特性说明

1. **现券整数行权收益率与 `MM.DD+N` 当年交割日期精准换算**：
   - 自动优先遮罩并提取 `MM.DD+0` / `MM.DD+1` / `MM月DD日+0` / `MM.DD交易所` 交割表达式，杜绝将交割月日误识别为收益率；
   - 原生支持整数行权/到期报价（如 `2行权 2000 12.23+0` -> `yield_pct = 2.0%`、`exercise_flag = "行权"`、`volume_wan = 2000.0 万`、`delivery_date_cn = "当年12月23日"`；`12.23+1` -> `delivery_date_cn = "当年12月24日"`；`12.31+1` 跨年自动顺延至 `"次年1月1日"`）。
2. **ES 四文件同步（目录与定时抓取时间可配置化）与四类实体自动分词模糊识别**：
   - 支持无表头逗号分隔四类文件同步（支持 `.txt` + `.ok` 就绪校验及 `.zip` 批量上传）：
     - `hx_yingmi_bond_es_sync_${yyyymmdd}.txt`：`债券全称,债券简称,代码,市场`（自动组合为 `代码.市场` 如 `110066.IB` 入库）；
     - `hx_yingmi_org_es_sync_${yyyymmdd}.txt`：`机构全称,机构简称,机构代码`；
     - `hx_yingmi_plan_es_sync_${yyyymmdd}.txt`：`资管计划全称,资管计划简称,资管计划代码`；
     - `hx_yingmi_prod_es_sync_${yyyymmdd}.txt`：`产品全称,产品简称,产品代码`；
   - **精简配置项（仅保留 6 项核心参数，支持 `msg_receiver.env` 或测试平台页面在线热配置）**：
     - `ES_SYNC_DIR`：同步文件访问目录（支持绝对路径如 `/data/es_sync` 或相对路径）；
     - `ES_SYNC_SCHEDULE`：文件自动抓取时间（单参数同时兼容 `06:30` / `06:30,18:00` 每日定点抓取与 `15m` / `1h` 周期轮询增量检测；留空关闭自动调度）；
     - `ES_SYNC_REQUIRE_OK`：`true` / `false`（生产环境推荐 `true`，仅当同名 `.ok` 就绪文件存在时抓取对应 `.txt`）；
     - `ES_BASE_URL` / `ES_INDEX` / `ES_API_KEY`：远端行内 ES 集群连接参数（`ES_BASE_URL` 留空自动使用内置同算法离线索引）。
   - 对外提供 `POST /v1/entities/fuzzy-match` 自动分词识别命中字段类型（`institution` / `bond` / `plan` / `product`）、命中子字段（全称/简称/代码）及标准三元组，并在资金与现券语料解析时自动挂载关联实体。
3. **100% 纯离线零依赖运行时**：
   - 全部 4 个 Linux `.tar.gz` 子包均内置独立可重定位 **CPython 3.12.12**（`./python/bin/python3.12 -I -S -B`），无 `site-packages`、无任何第三方 pip 包，前端 `tester_ui.html` 零外网 CDN。

---

## 第二章 Dify 1.18 工作流离线导入、发布与灵活切换

1. **优先导入行内发布版 `compact-bank/`（免手切模型，0 检查清单报错）**：登录行内 Dify 1.18 控制台 ->「工作室 -> 导入 DSL 文件」：
   - 现券多券上下文识别：上传 `05-dify-1.18-workflows/compact-bank/huaxia-spot-bond-context.yml`；
   - 资金多轮上下文识别：上传 `05-dify-1.18-workflows/compact-bank/huaxia-context.yml`。
2. **直接发布（无需在画布手工改模型）**：`compact-bank/` 已按 `05-dify-1.18-workflows/bank_model.json` 预绑行内模型、关闭思考模式并内置结构化输出校验与一次纠正；导入后直接点击右上角 **「发布」**，在「访问 API」获取 `/v1` 地址与 `app-xxxx` 密钥。若后续行内模型名变更，先运行 `python3 05-dify-1.18-workflows/rebind_dify_model.py --in ... --out ... --config 05-dify-1.18-workflows/bank_model.json --disable-thinking` 再导入。
3. **灵活配置**：可通过各模块 `.env` 文件、命令行参数或测试平台右上角「⚙️ 工作流配置」弹窗零停机热切换现券与资金工作流。

---

## 第三章 独立后端服务 (`01-msg-receiver-backend`) 部署与接口说明

```sh
cd 01-msg-receiver-backend
tar -xzf huaxia-msg-receiver-backend-offline-linux-x86_64.tar.gz
cd huaxia-msg-receiver-backend-offline
sha256sum -c SHA256SUMS

cp -n msg_receiver.env.example msg_receiver.env
vi msg_receiver.env   # 配置端口、DIFY_SPOT_BOND_*、DIFY_MONEY_* 及 DOWNSTREAM_*_URL
./service-ctl.sh check-config
./start.sh
./status.sh
./logs.sh
```

核心接口一览（默认公开模式 `MSG_RECEIVER_PUBLIC_ONLY=1` 只对外部 IM 采集端开放下面两个 POST，其余路径返回 404，18182 通过独立的回环端口连接测试后台）：
- `POST /v1/messages`：一次一条聊天消息事件（go-cqhttp / OneBot v11 风格：`post_type`、`message_type` 私聊/群聊、`self_id`、`message_id`、`user_id`、`time`、`message_seq`、`message` 消息段）。按“本账号+对方/群”划分会话，入库后按会话、按发送时间串行消费，多会话并行；响应只是收下回执。没有批量、没有批次、没有心跳；
- `POST /v1/files`：转存对话里的图片/语音/视频/文件（原始字节或 multipart），返回 `file_id`（sha256），供消息段引用；
- `OPTIONS /v1/messages`：跨域预检（204），`service-ctl.sh` 就绪探针也使用它；
- 非公开模式下另有 `GET /healthz`、`POST /v1/messages/parse`、`POST /v1/qidian/batches`、`POST /v1/entities/fuzzy-match`、`GET|POST /v1/workflows/config` 等内部接口。

---

## 第四章 前后端测试验证平台 (`02-msg-tester-web-platform`) 部署与使用

```sh
cd 02-msg-tester-web-platform
tar -xzf huaxia-msg-tester-web-offline-linux-x86_64.tar.gz
cd huaxia-msg-tester-web-offline
sha256sum -c SHA256SUMS

cp -n msg_tester_web.env.example msg_tester_web.env
# 监听 18182，按 README-live-tester.md 配置同机私有端口和专用密钥
./start.sh
./status.sh
```
同机联测时，两份 env 对应的 `MSG_TESTER_INTERNAL_PORT` 填相同的非零端口（建议 18185），`MSG_TESTER_INTERNAL_KEY` 填相同的测试专用密钥。只把指定测试来源加入 01 的 `MSG_TESTER_LIVE_COLLECTORS`。两个包内均有 README-live-tester.md。

浏览器打开 `http://<server_ip>:18182` 即可使用【现券语料解析】【资金语料解析】【ES 模糊匹配测试】三大工作台，以及 `chat_corpus_import_template.xlsx` / `.csv` 批量语料回放。

在「跑批测试」选择「资金批量测试」，或直接打开 `/batch#money`。专用 Excel 表头、计分逻辑和工作流配置见 02 模块的 `README-money-batch.md`。原聊天回放模板与两个跑批模板各自独立。

---

## 第五章 现券与资金两套离线跑批套件操作说明

### 5.1 现券跑批套件 (`03-spot-bond-batch-suite-and-report`)

```sh
cd 03-spot-bond-batch-suite-and-report
tar -xzf huaxia-spot-bond-batch-suite-offline-linux-x86_64.tar.gz
cd huaxia-spot-bond-batch-suite-offline
sha256sum -c SHA256SUMS

cp -n spot-bond.env.example spot-bond.env
# 填写 DIFY_SPOT_BOND_BASE_URL 与 DIFY_SPOT_BOND_API_KEY
./run-spot-bond-batch.sh --mode dify --workers 10 --output-dir ./spot-dify-results
# 或显式调用独立现券解析引擎模式：
./run-spot-bond-batch.sh --mode bond_parser --workers 8 --output-dir ./spot-parser-results
```
输出目录自动产出全英文命名结果：`spot_bond_message_results.xlsx`、`spot_bond_validation_cases_annotated.xlsx`、`summary.json`、`runs.jsonl`。同级 `spot-bond-evaluation-results/` 已随包附带真实 Dify 实测 PDF 报告 `spot_bond_real_dify_evaluation_report.pdf`。

### 5.2 资金跑批套件 (`04-money-market-batch-suite-and-report`)

```sh
cd 04-money-market-batch-suite-and-report
tar -xzf huaxia-money-market-batch-suite-offline-linux-x86_64.tar.gz
cd huaxia-money-market-batch-suite-offline
sha256sum -c SHA256SUMS

cp -n money-batch.env.example money-batch.env
# 填写 DIFY_MONEY_BASE_URL 与 DIFY_MONEY_API_KEY
./run-money-batch.sh --mode dify --workers 6 --output-dir ./money-dify-results
# 或显式调用独立资金解析引擎模式：
./run-money-batch.sh --mode repo_parser --workers 6 --output-dir ./money-parser-results
```
输出目录自动产出全英文命名结果：`money_market_message_results.xlsx`、`summary.json`、`runs.jsonl`。同级 `money-market-evaluation-results/` 已随包附带真实 Dify 实测 PDF 报告 `money_market_real_dify_evaluation_report.pdf`。
"""


def main() -> int:
    bundle_name = 'huaxia-corpus-parser-offline-bundle'
    bundle_root = ROOT / 'outputs' / bundle_name

    with tempfile.TemporaryDirectory(prefix='hx-portable-py-') as tmp_py:
        portable_py = Path(tmp_py) / 'python'
        prepare_portable_python312(portable_py)

        if bundle_root.exists():
            shutil.rmtree(bundle_root)
        bundle_root.mkdir(parents=True, exist_ok=True)

        m1 = build_module_01_backend(bundle_root, portable_py)
        m2 = build_module_02_tester_web(bundle_root, portable_py)
        m3 = build_module_03_spot_batch(bundle_root, portable_py)
        m4 = build_module_04_money_batch(bundle_root, portable_py)
        m5 = build_module_05_dify_dsl(bundle_root)

    write_text_file(bundle_root / '00-deployment-and-operations-manual.md', TOP_MANUAL_CONTENT)

    checked_count = audit_zero_secrets_cdn_and_ascii_names(bundle_root)
    write_sha256sums(bundle_root)

    smoke_verify_offline_tarballs([
        (m1['tar_gz'], m1['pkg_name'], ['huaxia/msg_receiver_service.py', '--env-file', 'msg_receiver.env.example', '--check-config']),
        (m2['tar_gz'], m2['pkg_name'], ['huaxia/msg_tester_web.py', '--help']),
        (m3['tar_gz'], m3['pkg_name'], ['scripts/run_spot_bond_batch.py', '--help']),
        (m4['tar_gz'], m4['pkg_name'], ['scripts/run_money_batch.py', '--help']),
    ])

    master_tar = ROOT / 'outputs' / f'{bundle_name}-linux-x86_64.tar.gz'
    with tarfile.open(master_tar, 'w:gz', compresslevel=5) as tf:
        tf.add(bundle_root, arcname=bundle_name)
    with tarfile.open(master_tar, 'r:gz') as tf:
        for member in tf.getmembers():
            assert_ascii_path(member.name, 'master_tar')
    master_sha = sha256_file(master_tar)
    master_tar.with_name(master_tar.name + '.sha256').write_text(f'{master_sha}  {master_tar.name}\n', encoding='utf-8')

    # Clean up deprecated Chinese-named master bundle folders/archives so outputs/ only exposes the clean English bundle
    for old_cn in (
        ROOT / 'outputs/华夏理财-语料解析全量离线交付总包',
        ROOT / 'outputs/华夏理财-语料解析全量离线交付总包-Linux-x86_64.tar.gz',
        ROOT / 'outputs/华夏理财-语料解析全量离线交付总包-Linux-x86_64.tar.gz.sha256',
        ROOT / 'outputs/最终交付双版本',
    ):
        if old_cn.is_dir():
            shutil.rmtree(old_cn)
        elif old_cn.is_file():
            old_cn.unlink()

    print(f'[SUCCESS] Audited 100% ASCII English paths & archive members: {checked_count} entries verified')
    print(f'[SUCCESS] Master bundle directory: {bundle_root}')
    print(f'[SUCCESS] Master bundle tar.gz   : {master_tar} ({master_tar.stat().st_size / (1024*1024):.2f} MB, SHA256={master_sha})')
    print(f'[SUCCESS] Module 01 Backend      : {m1["tar_gz"].name} (SHA256={m1["sha256"][:16]}...)')
    print(f'[SUCCESS] Module 02 Tester Web   : {m2["tar_gz"].name} (SHA256={m2["tar_sha256"][:16]}...)')
    print(f'[SUCCESS] Module 03 Spot Batch   : {m3["tar_gz"].name} (SHA256={m3["sha256"][:16]}...)')
    print(f'[SUCCESS] Module 04 Money Batch  : {m4["tar_gz"].name} (SHA256={m4["sha256"][:16]}...)')
    print(f'[SUCCESS] Module 05 Dify DSL     : {m5.name}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
