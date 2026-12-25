"""从确定的源码、可移植 Python 和本地依赖轮包构建双服务离线包。"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.build_pure_offline_delivery import (
    copy_file,
    prepare_portable_python312,
    sha256_file,
    trace_ast_closure,
    write_sha256sums,
    write_text_file,
)

OPS = ROOT / 'deploy/offline_services'
NAME = 'huaxia-services'
ENTRIES = ('huaxia/msg_receiver_service.py', 'huaxia/msg_tester_web.py')
ASSETS = (
    'huaxia/tester_ui.html',
    'huaxia/tester_live.js',
    'huaxia/tester_money.js',
    'huaxia/tester_batch_ui.html',
    'dify/huaxia-spot-bond-context.yml',
    'dify/huaxia-context.yml',
    'deploy/dify/bank_model.json',
    'scripts/rebind_dify_model.py',
    'datasets/ocr/ocr_synonyms.json',
    'deploy/intranet/runtime/entity_index.json',
    'deploy/intranet/runtime/schema.unified.mysql.sql',
    'schemas/spot-bond-contract.json',
    'schemas/contract.json',
    'schemas/context-contract.json',
    'schemas/quote-conditions.json',
)
BANK_WORKFLOW_ASSETS = (
    ('examples/dify/compact-bank/huaxia-spot-bond-context.yml', 'dify/compact-bank/huaxia-spot-bond-context.yml'),
    ('examples/dify/compact-bank/huaxia-context.yml', 'dify/compact-bank/huaxia-context.yml'),
)


def install_wheels(dest: Path, wheelhouse: Path) -> dict:
    """目标机不需要 pip。只安装清单中固定的 Linux x86_64 运行文件和许可证。"""
    locked = json.loads((OPS / 'dependencies.json').read_text(encoding='utf-8'))
    for filename, digest in locked.items():
        source = wheelhouse / filename
        if source.name != filename or sha256_file(source) != digest:
            raise ValueError('WHEEL_CHECKSUM_MISMATCH ' + source.name)
        with ZipFile(source) as archive:
            for item in archive.infolist():
                rel = Path(item.filename)
                if rel.is_absolute() or '..' in rel.parts or '.data' in rel.parts[0]:
                    raise ValueError('UNSUPPORTED_WHEEL_PATH ' + source.name)
                if item.is_dir() or set(rel.parts) & {'test', 'tests', '__pycache__'}:
                    continue
                if rel.suffix in ('.pyc', '.pyo', '.pyi') or rel.name == 'py.typed':
                    continue
                if rel.parts[0].endswith('.dist-info') and not re.search(
                    'license|copying|notice', item.filename, re.IGNORECASE
                ):
                    continue
                target = dest / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open('xb') as out:
                    out.write(archive.read(item))
                target.chmod(0o755 if rel.suffix == '.so' else 0o644)
    return locked


def install_from_base_package(root: Path, base_package: Path) -> tuple[dict, dict]:
    """从已校验的基线离线交付包（.zip 或 .tar.gz）复用经 CentOS 7 GLIBC 2.17 验证的 python/ 与 vendor/。"""
    locked = json.loads((OPS / 'dependencies.json').read_text(encoding='utf-8'))
    pkg_path = base_package.resolve(strict=True)
    if pkg_path.suffix == '.zip':
        with ZipFile(pkg_path) as zf:
            tar_bytes = zf.read(NAME + '-linux-x86_64.tar.gz')
        tar_ctx = tarfile.open(fileobj=io.BytesIO(tar_bytes), mode='r:gz')
    else:
        tar_ctx = tarfile.open(pkg_path, mode='r:gz')
    with tar_ctx as tf:
        ver_member = tf.extractfile(NAME + '/VERSION.json')
        sums_member = tf.extractfile(NAME + '/SHA256SUMS')
        if ver_member is None or sums_member is None:
            raise ValueError('BASE_PACKAGE_METADATA_MISSING')
        base_ver = json.loads(ver_member.read().decode('utf-8'))
        if base_ver.get('dependencies') != locked:
            raise ValueError('BASE_PACKAGE_DEPENDENCIES_MISMATCH')
        sums = {}
        for line in sums_member.read().decode('utf-8').splitlines():
            if '  ' in line:
                digest, rel = line.split('  ', 1)
                sums[rel] = digest
        prefix = NAME + '/'
        extracted_vendor = 0
        extracted_python = 0
        for member in tf.getmembers():
            if not member.name.startswith(prefix):
                continue
            rel_str = member.name[len(prefix):]
            if not (rel_str.startswith('vendor/') or rel_str.startswith('python/')):
                continue
            rel = Path(rel_str)
            if rel.is_absolute() or '..' in rel.parts or member.issym() or member.islnk():
                raise ValueError('UNSUPPORTED_BASE_PACKAGE_PATH ' + rel_str)
            if not member.isfile():
                continue
            expected_digest = sums.get(rel_str)
            if not expected_digest:
                raise ValueError('BASE_PACKAGE_UNVERIFIED_FILE ' + rel_str)
            src_f = tf.extractfile(member)
            if src_f is None:
                raise ValueError('BASE_PACKAGE_READ_ERROR ' + rel_str)
            data = src_f.read()
            if hashlib.sha256(data).hexdigest() != expected_digest:
                raise ValueError('BASE_PACKAGE_CHECKSUM_MISMATCH ' + rel_str)
            target = root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open('xb') as out:
                out.write(data)
            is_exec = (
                rel_str.startswith('python/bin/')
                or rel.suffix == '.so'
                or '.so.' in rel.name
                or bool(member.mode & 0o111)
            )
            target.chmod(0o755 if is_exec else 0o644)
            if rel_str.startswith('vendor/'):
                extracted_vendor += 1
            else:
                extracted_python += 1
        if extracted_vendor == 0 or extracted_python == 0:
            raise ValueError('BASE_PACKAGE_INCOMPLETE')
    native = {}
    libgcc = root / 'python/lib/libgcc_s.so.1'
    if libgcc.is_file():
        native['libgcc_s.so.1'] = sha256_file(libgcc)
    return locked, native


def template(root: Path, name: str, overrides: dict) -> None:
    original = ROOT / (name + '.env.example')
    data = original.read_text(encoding='utf-8')
    for key, value in overrides.items():
        data, count = re.subn(
            '^' + key + '=.*$', lambda _, new=key + '=' + value: new, data, flags=re.MULTILINE
        )
        if count != 1:
            raise ValueError('UNEXPECTED_TEMPLATE_KEY ' + key)
    write_text_file(root / original.name, data)


def install_services(root: Path) -> None:
    modules, scripts = trace_ast_closure([ROOT / entry for entry in ENTRIES])
    files = set(ENTRIES) | set(modules) | set(scripts) | set(ASSETS)
    for path in (ROOT / 'huaxia/msg_parser/llm/prompts/schemas').glob('*.json'):
        files.add(path.relative_to(ROOT).as_posix())
    for rel in sorted(files):
        if rel == 'scripts/__init__.py' and not (ROOT / rel).is_file():
            write_text_file(root / rel, '')
        else:
            copy_file(ROOT / rel, root / rel, executable=False)
    for src_rel, dst_rel in BANK_WORKFLOW_ASSETS:
        copy_file(ROOT / src_rel, root / dst_rel, executable=False)
    (root / 'datasets/es_sync_samples').mkdir(parents=True, exist_ok=True)
    for sample in sorted((ROOT / 'datasets/es_sync_samples').glob('hx_yingmi_*')):
        if sample.is_file() and sample.suffix in ('.txt', '.ok'):
            copy_file(sample, root / 'datasets/es_templates' / sample.name, executable=False)
    private = {'MSG_TESTER_INTERNAL_PORT': '18185', 'MSG_TESTER_INTERNAL_KEY': ''}
    template(
        root,
        'msg_receiver',
        {
            **private,
            'MSG_RECEIVER_HOST': '127.0.0.1',
            'MSG_RECEIVER_PORT': '18181',
            'MSG_RECEIVER_PUBLIC_ONLY': '1',
            'DB_BACKEND': 'sqlite',
            'ENGINE_MODE': 'auto',
            'DIFY_SPOT_BOND_MODE': 'auto',
            'DIFY_MONEY_MODE': 'auto',
            'DIFY_MONEY_BASE_URL': '',
            'DIFY_SPOT_BOND_BASE_URL': '',
            'KAFKA_BOOTSTRAP_SERVERS': '',
            'DOWNSTREAM_API_KEY': '',
            'LLM_ENABLED': 'true',
        },
    )
    template(
        root,
        'msg_tester_web',
        {
            **private,
            'MSG_TESTER_HOST': '127.0.0.1',
            'MSG_TESTER_PORT': '18182',
            'MSG_TESTER_BATCH_MODE': 'dify',
            'HTTP_CA_FILE': '',
            'AUTO_BIND_SPOT_DOWNSTREAM': 'false',
        },
    )
    copy_file(OPS / 'service-ctl.sh', root / 'service-ctl.sh', executable=True)
    copy_file(OPS / 'manager.py', root / 'ops/manager.py', executable=False)
    copy_file(OPS / 'selftest.py', root / 'ops/selftest.py', executable=False)
    copy_file(OPS / 'README.md', root / 'README.md', executable=False)
    copy_file(ROOT / 'docs/资金跑批测试页-表结构与验收.md', root / 'README-money-batch.md', executable=False)
    for action in (
        'init',
        'verify',
        'check-config',
        'es-check',
        'dify-check',
        'start',
        'stop',
        'restart',
        'status',
        'logs',
    ):
        write_text_file(
            root / (action + '.sh'),
            '#!/bin/sh\nset -eu\nBASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)\n'
            f'exec "$BASE/service-ctl.sh" {action} "$@"\n',
            executable=True,
        )
    write_text_file(
        root / 'selftest.sh',
        '#!/bin/sh\nset -eu\numask 077\nbase=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)\ncd "$base"\n'
        './verify.sh\nexport LD_LIBRARY_PATH="$base/python/lib"\n'
        'exec "$base/python/bin/python3.12" -I -S -B "$base/ops/selftest.py"\n',
        executable=True,
    )


def check_layout(root: Path) -> None:
    forbidden = {'outputs', 'tests', '__pycache__', 'site-packages', '.git'}
    for p in root.rglob('*'):
        rel = p.relative_to(root)
        if p.is_symlink() or not str(rel).isascii() or forbidden.intersection(rel.parts):
            raise ValueError('UNEXPECTED_PACKAGE_PATH ' + str(rel))
        if not p.is_file():
            continue
        if p.suffix in ('.env', '.db', '.jsonl', '.xlsx', '.xls', '.csv', '.sqlite3', '.log', '.pem', '.pyc'):
            raise ValueError('UNEXPECTED_PACKAGE_FILE ' + str(rel))
        if rel.parts[0] in ('python', 'vendor'):
            continue
        contents = p.read_bytes()
        if p.suffix == '.py':
            compile(contents, str(rel), 'exec')
        if p.suffix == '.sh':
            subprocess.run(['/bin/sh', '-n', str(p)], check=True)
        if p.suffix in ('.html', '.js') and re.search(
            rb'https?://(?!127\.0\.0\.1|localhost|oms\.bank\.internal)', contents
        ):
            raise ValueError('NON_LOCAL_UI_ASSET ' + str(rel))
        if re.search(rb'\b(?:app|sk)-[A-Za-z0-9]{18,}\b|/mnt/c/Users/|/home/[^/ \n]+/', contents):
            raise ValueError('CHECK_FOR_LOCAL_CONFIGURATION ' + str(rel))
    if len(list((root / 'dify').glob('*.yml'))) != 2:
        raise ValueError('WORKFLOW_COUNT')
    if len(list((root / 'dify/compact-bank').glob('*.yml'))) != 2:
        raise ValueError('BANK_WORKFLOW_COUNT')


def portable_member(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = info.gid = 0
    info.uname = info.gname = ''
    info.mtime = 0
    info.mode = 0o755 if info.isdir() or info.mode & 0o111 else 0o644
    return info


def build(
    output: Path,
    prefix: Path | None,
    wheelhouse: Path | None,
    revision: str,
    *,
    base_package: Path | None = None,
) -> Path:
    if not re.fullmatch('[a-f0-9]{40}', revision):
        raise ValueError('EXPECTED_GIT_REVISION')
    output.mkdir(parents=True, exist_ok=True)
    target = output / (NAME + '-linux-x86_64.tar.gz')
    checksum = target.with_name(target.name + '.sha256')
    if target.exists() or checksum.exists():
        raise FileExistsError('请使用新的输出目录，已有交付包不会被覆盖。')
    with tempfile.TemporaryDirectory(dir=output, prefix='.staging-') as temp:
        root = Path(temp) / NAME
        install_services(root)
        native: dict[str, str] = {}
        if base_package is not None:
            locked, native = install_from_base_package(root, base_package)
        else:
            if prefix is None or wheelhouse is None:
                raise ValueError('REQUIRED_PYTHON_PREFIX_AND_WHEELHOUSE')
            locked = install_wheels(root / 'vendor', wheelhouse)
            old_prefix = os.environ.get('PYTHON312_PREFIX')
            try:
                os.environ['PYTHON312_PREFIX'] = str(prefix.resolve(strict=True))
                prepare_portable_python312(root / 'python')
            finally:
                if old_prefix is None:
                    os.environ.pop('PYTHON312_PREFIX', None)
                else:
                    os.environ['PYTHON312_PREFIX'] = old_prefix
        version = {
            'source': revision,
            'package': NAME,
            'target': 'linux-x86_64',
            'components': ['msg_receiver:18181', 'msg_tester_web:18182', 'dify-dsl'],
            'dependencies': locked,
            'workflows': {p.name: sha256_file(p) for p in (root / 'dify').glob('*.yml')},
            'bank_workflows': {p.name: sha256_file(p) for p in sorted((root / 'dify/compact-bank').glob('*.yml'))},
        }
        if native:
            version['native'] = native
        write_text_file(root / 'VERSION.json', json.dumps(version, sort_keys=True, indent=2) + '\n')
        check_layout(root)
        write_sha256sums(root)
        env = {'HOME': temp, 'PATH': '/usr/bin:/bin', 'LD_LIBRARY_PATH': str(root / 'python/lib')}
        for cmd in (
            ['./verify.sh'],
            ['./check-config.sh'],
            ['./selftest.sh'],
            [
                './python/bin/python3.12',
                '-I',
                '-S',
                '-B',
                '-c',
                'import sys;sys.path.insert(0,"vendor");import sqlite3, ssl, pymysql, oracledb, cryptography, cffi, typing_extensions',
            ],
        ):
            subprocess.run(cmd, cwd=root, env=env, check=True, timeout=90)
        staged = Path(temp) / target.name
        with (
            staged.open('xb') as raw,
            gzip.GzipFile(fileobj=raw, mode='wb', mtime=0, compresslevel=5) as stream,
            tarfile.open(fileobj=stream, mode='w') as tar,
        ):
            tar.add(root, arcname=NAME, filter=portable_member)
        digest = sha256_file(staged)
        os.link(staged, target)
        with checksum.open('x', encoding='ascii') as handle:
            handle.write(f'{digest}  {target.name}\n')
    return target


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--python-prefix', type=Path, default=None)
    parser.add_argument('--wheelhouse', type=Path, default=None)
    parser.add_argument('--base-package', type=Path, default=None, help='复用经校验基线包中的 python/ 与 vendor/')
    parser.add_argument('--revision', required=True, help='打包的 Git 提交或候选目录树完整哈希')
    args = parser.parse_args()
    if args.base_package is None and (args.python_prefix is None or args.wheelhouse is None):
        parser.error('必须提供 --base-package，或同时提供 --python-prefix 与 --wheelhouse')
    print(
        build(
            args.output.resolve(),
            args.python_prefix,
            args.wheelhouse,
            args.revision,
            base_package=args.base_package,
        )
    )
