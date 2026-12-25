"""华夏解析服务运维入口。只管理精确识别的两个 Linux 进程，状态目录与安装包分离。"""

from __future__ import annotations

import argparse
import base64
import errno
import fcntl
import hashlib
import http.client
import importlib
import json
import os
import re
import secrets
import signal
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
RUN = BASE / 'run'
LOG = BASE / 'logs'
PROC = Path('/proc')
SERVICES = ('receiver', 'web')
SCRIPTS = {'receiver': 'msg_receiver_service.py', 'web': 'msg_tester_web.py'}
PREFIX = {'receiver': 'msg_receiver', 'web': 'msg_tester_web'}
PORT_KEYS = {'receiver': 'MSG_RECEIVER_PORT', 'web': 'MSG_TESTER_PORT'}
SIGNATURE_SPECS = {
    'receiver': (
        b'MsgReceiverHTTPServer',
        b'class MsgReceiverHTTPServer',
        ('huaxia/msg_receiver/http_server.py',),
        ('huaxia/msg_receiver/runtime.py',),
    ),
    'web': (
        b'TesterWebHTTPServer',
        b'class TesterWebHTTPServer',
        ('huaxia/msg_tester_web/http_server.py', 'huaxia/msg_tester_web/server.py'),
        ('huaxia/msg_tester_web/runtime.py', 'huaxia/msg_tester_web/cli.py'),
    ),
}
DEFAULT = {'receiver': 18181, 'web': 18182}
LINK_PORT = 'MSG_TESTER_INTERNAL_PORT'
LINK_KEY = 'MSG_TESTER_INTERNAL_KEY'
TIMEOUT = 60
os.umask(0o077)
sys.path.insert(0, str(BASE))


class ServiceError(Exception):
    pass


def env_file(name):
    return BASE / (PREFIX[name] + '.env')


def write_file(path, text, *, create=False):
    """写入新文件或替换本工具自己的状态文件，不覆盖任何已有环境配置。"""
    with tempfile.NamedTemporaryFile(dir=path.parent, mode='w', encoding='utf-8', delete=False) as out:
        stage = Path(out.name)
        out.write(text)
        out.flush()
        os.fsync(out.fileno())
    try:
        if create:
            os.link(stage, path)
        else:
            stage.replace(path)
    finally:
        stage.unlink(missing_ok=True)


def config(name):
    from huaxia.msg_receiver_service import _parse_env_value

    path = env_file(name)
    if not path.exists():
        path = path.with_suffix('.env.example')
    values = {}
    for line in path.read_text(encoding='utf-8-sig').splitlines():
        if line.lstrip().startswith('#') or '=' not in line:
            continue
        key, value = line.split('=', 1)
        key = key.strip().removeprefix('export ').strip()
        if key:
            values.setdefault(key, _parse_env_value(value))
    return values


def _check_es_scope(scope, cfg):
    try:
        return _count_es_documents(scope, cfg)
    except Exception as exc:
        # 两侧配置互相独立。不要因一侧的无效地址或超时值漏查另一侧。
        print(scope, 'ERROR invalid_config', type(exc).__name__)
        return False


def _count_es_documents(scope, cfg):
    """只访问配置中一个索引的计数接口，不实例化接收器或启动同步线程。"""
    from huaxia.es_sync_fuzzy import EsFuzzyService
    from huaxia.fuzzy_http import SearchBudget

    endpoint = cfg.get('ES_BASE_URL', '').strip()
    if not endpoint:
        print(f'{scope} remote_es=not_configured')
        return True
    if (cfg.get('ES_ALLOW_DELETE', '').strip().lower() in ('1', 'yes', 'on', 'true')
            or cfg.get('ES_PRESERVE_EXISTING', 'true').strip().lower() in ('0', 'no', 'off', 'false')):
        print(f'{scope} ERROR unsafe_delete_config')
        return False
    index = cfg.get('ES_INDEX') or ('huaxia_entity_master' if scope == 'receiver' else 'huaxia_tester_entities')
    url = urllib.parse.urlsplit(endpoint)
    if (url.query or url.fragment or url.username is not None or index.startswith('_')
            or index in ('.', '..') or not re.fullmatch(r'[\w.-]+', index)):
        print(f'{scope} ERROR invalid_endpoint_or_index')
        return False
    key = cfg.get('ES_API_KEY', '').strip()
    user = (cfg.get('ES_USERNAME') or cfg.get('ES_USER') or '').strip()
    if scope == 'receiver' and not key and user:
        pair = user + ':' + cfg.get('ES_PASSWORD', '')
        key = 'Basic ' + base64.b64encode(pair.encode()).decode('ascii')
    es = EsFuzzyService(es_base_url=endpoint, es_index=index, es_api_key=key,
                        es_timeout=int(cfg.get('ES_TIMEOUT_SECONDS', '10')),
                        use_env_credentials=False, preserve_existing=True, ca_file=cfg.get('HTTP_CA_FILE'))
    budget = SearchBudget(min(15, es.es_timeout))
    target = es.es_base_url + '/' + urllib.parse.quote(index, safe='') + '/_count'

    def count(query):
        req = urllib.request.Request(target + query, headers=es._es_headers(), method='GET')
        req.search_budget = budget
        with es._opener().open(req, timeout=budget.remaining()) as response:
            if response.status != 200:
                raise urllib.error.HTTPError('', response.status, 'unexpected_status', {}, None)
            data = json.load(response)
        if (not isinstance(data, dict) or type(data.get('count')) is not int or data['count'] < 0
                or not isinstance(data.get('_shards'), dict) or type(data['_shards'].get('failed')) is not int
                or data['_shards']['failed'] != 0 or data.get('error') is not None
                or data.get('timed_out', False) is not False):
            raise ServiceError('invalid_count_response')
        return data['count']

    start = time.monotonic()
    try:
        total = count('')
        grams = count('?q=_exists_%3Aname.gram')
        budget.remaining()
    except urllib.error.HTTPError as exc:
        exc.close()
        print(f'{scope} ERROR http={exc.code}')
        return False
    except Exception as exc:
        timed_out = isinstance(getattr(exc, 'reason', exc), TimeoutError) or time.monotonic() >= budget.deadline
        print(scope, 'ERROR', 'timeout' if timed_out else type(exc).__name__)
        return False
    finally:
        budget.close()
    elapsed = round((time.monotonic() - start) * 1000)
    print(f'{scope} GET_only documents={total} gram_documents={grams} '
          f'timeout_s={es.es_timeout} check_ms={elapsed}')
    return True


def check_es():
    from huaxia.msg_receiver_service import _parse_env_value
    from huaxia.tester_live_runtime import tester_paths, tester_settings

    if not env_file('receiver').is_file():
        print('receiver not_initialized')
        return 3
    rec = config('receiver')
    ok = _check_es_scope('receiver', rec)
    if int(rec.get(LINK_PORT) or '0'):
        tester = tester_settings(tester_paths(rec, BASE) / 'tester.env', _parse_env_value)
        ok = _check_es_scope('tester', tester) and ok
    return 0 if ok else 1


def app_settings(cfg, scope):
    """只处理本实例显式配置的应用，不从宿主机或其他实例补密钥。"""
    from huaxia.msg_receiver_service import _parse_bool_flag

    active = _parse_bool_flag(cfg.get('LLM_ENABLED'), True)
    for kind, label, title in [('SPOT_BOND', 'spot', '华夏现券多券上下文识别'),
                               ('MONEY', 'money', '华夏资金上下文识别')]:
        prefix = f'DIFY_{kind}_'
        mode = (cfg.get(prefix + 'MODE') or cfg.get('ENGINE_MODE') or 'auto').strip().lower()
        url = cfg.get(prefix + 'BASE_URL', '').strip()
        key = cfg.get(prefix + 'API_KEY', '').strip()
        if scope == 'receiver' and kind == 'MONEY':
            url = url or cfg.get('DIFY_BASE_URL', '').strip()
            key = key or cfg.get('DIFY_API_KEY', '').strip()
        if mode not in ('dify', 'auto', 'dsl', 'local'):
            raise ServiceError(f'{scope} {prefix}MODE 请填 auto、dify 或 dsl')
        if mode == 'dify' and (not active or not url or not key):
            raise ServiceError(f'{scope} {prefix}MODE=dify 需要启用 LLM_ENABLED 并填写该应用的 BASE_URL 与 API_KEY')
        if active and mode in ('auto', 'dify') and url and key:
            endpoint = urllib.parse.urlsplit(url)
            if (endpoint.scheme not in ('http', 'https') or not endpoint.hostname or
                    endpoint.username is not None or endpoint.query or endpoint.fragment):
                raise ServiceError(f'{scope} 请核对 {prefix}BASE_URL')
            yield scope + '.' + label, url, key, cfg.get(prefix + 'WORKFLOW_NAME') or title, cfg.get('HTTP_CA_FILE')


def test_config(rec):
    from huaxia.msg_receiver_service import _parse_env_value
    from huaxia.tester_live_runtime import tester_paths, tester_settings

    return tester_settings(tester_paths(rec, BASE) / 'tester.env', _parse_env_value)


def check_dify():
    """显式执行时只调已配置应用的 GET /info，不触发工作流，不输出响应正文。"""
    from huaxia.msg_receiver_service import LiveDify118Client

    if not all(env_file(name).is_file() for name in SERVICES):
        print('not_initialized')
        return 3
    rec, web = config('receiver'), config('web')
    failed = False
    apps = list(app_settings(rec, 'receiver')) + list(app_settings(test_config(rec), 'tester'))
    for name, prefix, mode in [
        ('batch.spot', 'MSG_TESTER_BATCH_', batch_engine(web)),
        ('batch.money', 'MSG_TESTER_MONEY_BATCH_',
         web.get('MSG_TESTER_MONEY_BATCH_MODE', '').strip().lower() or batch_engine(web)),
    ]:
        if mode != 'dify':
            continue
        url = web.get(prefix + 'DIFY_URL', '').strip()
        raw_path = web.get(prefix + 'KEY_FILE', '').strip()
        api_key = web.get(prefix + 'API_KEY', '').strip()
        if not url and not raw_path and not api_key:
            continue
        if not url:
            print(name, 'error=MissingDifyUrl')
            failed = True
            continue
        if api_key:
            k = api_key
        elif raw_path:
            key_p = Path(raw_path) if Path(raw_path).is_absolute() else (BASE / raw_path)
            if not key_p.is_file():
                print(name, 'error=KeyFileNotFound')
                failed = True
                continue
            try:
                k = key_p.read_text(encoding='utf-8-sig').strip()
            except (OSError, UnicodeError) as exc:
                print(name, 'error=KeyFileUnreadable:' + type(exc).__name__)
                failed = True
                continue
            if not k:
                print(name, 'error=KeyFileEmpty')
                failed = True
                continue
        else:
            print(name, 'error=MissingApiKey')
            failed = True
            continue
        # 跑批由网页服务发起，只能用网页服务自己的 CA；借用接收端 CA 会掩盖网页侧证书缺失。
        apps.append((name, url, k, None, (web.get('HTTP_CA_FILE') or '').strip() or None))
    if not apps and not failed:
        print('dify=no_remote_app')
        return 3
    for name, url, key, title, ca in apps:
        try:
            client = LiveDify118Client(url, key, workflow_name=title, timeout=12, ca_file=ca)
            result = client.probe_info()
            if not result['actual_workflow_name'] or not result['name_matched']:
                print(name, 'info=unexpected_app')
                failed = True
                continue
            request_fn = getattr(client, '_request', None)
            if callable(request_fn):
                try:
                    request_fn('/parameters', None)
                except urllib.error.HTTPError as exc:
                    dify_code = str(getattr(exc, 'dify_code', '') or '').strip().lower()
                    status_code = exc.code
                    exc.close()
                    if dify_code == 'workflow_not_published':
                        print(name, 'error=WorkflowNotPublished')
                        failed = True
                        continue
                    if dify_code == 'workflow_not_found':
                        print(name, 'error=WorkflowNotFound')
                        failed = True
                        continue
                    if status_code == 404 and dify_code in ('', 'non_json_error'):
                        pass
                    else:
                        print(name, 'error=ParametersHttp' + str(status_code))
                        failed = True
                        continue
            print(name, 'info=ok', 'name=matched' if title else 'name=not_checked')
        except urllib.error.HTTPError as exc:
            exc.close()
            print(name, 'http=' + str(exc.code))
            failed = True
        except Exception as exc:
            print(name, 'error=' + type(exc).__name__)
            failed = True
    print('dify_checked=' + str(len(apps)))
    return int(failed)


def initialize():
    from huaxia.msg_receiver_service import _format_env_value

    missing = [s for s in SERVICES if not env_file(s).exists()]
    if not missing:
        return
    prior = next((config(s) for s in SERVICES if s not in missing), {})
    link = prior.get(LINK_KEY) or secrets.token_hex(32)
    port = prior.get(LINK_PORT) or '18185'
    for name in missing:
        path = env_file(name)
        template = path.with_suffix('.env.example').read_text(encoding='utf-8')
        edits = {LINK_PORT: port, LINK_KEY: _format_env_value(link)}
        for key, value in edits.items():
            template, n = re.subn(
                '^' + key + '=.*$', lambda _, new=key + '=' + value: new, template, flags=re.MULTILINE
            )
            if n != 1:
                raise ServiceError('配置模板字段缺失或重复 ' + key)
        write_file(path, template, create=True)
        print('created', path.name)


def port_number(value, key):
    if not str(value).isdecimal() or not 1 <= int(value) <= 65535:
        raise ServiceError('端口无效 ' + key)
    return int(value)


def ports_for(cfg):
    return {s: port_number(cfg[s].get(PORT_KEYS[s]) or DEFAULT[s], PORT_KEYS[s]) for s in SERVICES}


def verify():
    amount = 0
    for line in (BASE / 'SHA256SUMS').read_text(encoding='utf-8').splitlines():
        digest, rel = line.split('  ', 1)
        path = BASE / rel
        if not path.is_file() or not path.resolve().is_relative_to(BASE):
            raise ServiceError('缺失文件 ' + path.name)
        with path.open('rb') as handle:
            if hashlib.file_digest(handle, 'sha256').hexdigest() != digest:
                raise ServiceError('文件校验失败 ' + path.name)
        amount += 1
    if not amount:
        raise ServiceError('缺少校验记录')
    print('verify=ok files=' + str(amount))


def batch_engine(web):
    # 跑批测试统一默认使用真实 Dify 工作流，不再为旧配置静默降级至本地 DSL。
    if 'MSG_TESTER_BATCH_MODE' in web:
        return web['MSG_TESTER_BATCH_MODE'].strip().lower() or 'dify'
    return 'dify'


def legacy_link(cfg, *, preview=False):
    """旧版两份环境文件都不含测试端口时，另存同机测试密钥，不写回原文件。"""
    if any(LINK_PORT in values or LINK_KEY in values for values in cfg.values()):
        return
    path = RUN / 'tester-internal.key'
    if not preview and not path.exists():
        RUN.mkdir(exist_ok=True, mode=0o700)
        write_file(path, secrets.token_hex(32), create=True)
    link = 'preview' if preview else path.read_text(encoding='ascii').strip()
    for values in cfg.values():
        values[LINK_PORT] = '18185'
        values[LINK_KEY] = link


def validate(cfg, ports):
    """检查双服务及工作流，不创建业务数据库，不接入行方系统。"""
    from huaxia.msg_receiver_service import get_or_compile_dsl_executor
    from huaxia.msg_tester_web import BATCH_UI_PATH, LIVE_JS_PATH, MONEY_JS_PATH, UI_HTML_PATH
    from huaxia.tester_live_runtime import tester_paths

    for driver in ('pymysql', 'oracledb'):
        importlib.import_module(driver)
    rec, web = (cfg[s] for s in SERVICES)
    link_port = port_number(rec.get(LINK_PORT, ''), LINK_PORT)
    if (
        str(link_port) != web.get(LINK_PORT)
        or not rec.get(LINK_KEY, '').strip()
        or rec[LINK_KEY] != web.get(LINK_KEY)
    ):
        raise ServiceError('请核对两个配置文件的 MSG_TESTER_INTERNAL_PORT 和 MSG_TESTER_INTERNAL_KEY')
    if len({link_port, *ports.values()}) != 3:
        raise ServiceError('服务端口和内部端口不得重复')
    if not all(p.is_file() for p in (UI_HTML_PATH, BATCH_UI_PATH, LIVE_JS_PATH, MONEY_JS_PATH)):
        raise ServiceError('缺少测试台页面或脚本')
    tester_paths(rec, BASE)
    # 这里只做离线语法核验，网络检查由运维显式调用 ./dify-check.sh。
    for scope, values in [('receiver', rec), ('tester', test_config(rec))]:
        list(app_settings(values, scope))
    for dom, key, filename in (
        ('spot_bond', 'DIFY_SPOT_BOND_DSL_PATH', 'huaxia-spot-bond-context.yml'),
        ('money_market', 'DIFY_MONEY_DSL_PATH', 'huaxia-context.yml'),
    ):
        path = Path(rec.get(key) or 'dify/' + filename)
        get_or_compile_dsl_executor(BASE / path, domain=dom)
    engine = batch_engine(web)
    if engine != 'dify':
        raise ServiceError('MSG_TESTER_BATCH_MODE 必须为 dify（跑批测试已禁止本地 dsl 模式）')
    money = web.get('MSG_TESTER_MONEY_BATCH_MODE', '').strip().lower() or engine
    if money != 'dify':
        raise ServiceError('MSG_TESTER_MONEY_BATCH_MODE 必须为 dify（资金跑批已禁止本地 dsl 模式）')
    batch_states = {}
    for label, key_name, prefix in (
        ('现券', 'spot', 'MSG_TESTER_BATCH_'),
        ('资金', 'money', 'MSG_TESTER_MONEY_BATCH_'),
    ):
        url_raw = web.get(prefix + 'DIFY_URL', '').strip()
        raw_path = web.get(prefix + 'KEY_FILE', '').strip()
        api_key = web.get(prefix + 'API_KEY', '').strip()
        wf_id = web.get(prefix + 'WORKFLOW_ID', '').strip()
        if not any((url_raw, raw_path, api_key, wf_id)):
            # 允许空机首次零接入自检与启动 18182 以便导入 Dify；未填 URL/密钥前跑批接口将严格返回 503。
            batch_states[key_name] = 'dify(unconfigured)'
            continue
        url = urllib.parse.urlsplit(url_raw)
        if url.scheme not in ('http', 'https') or not url.hostname:
            raise ServiceError(f'{label}跑批请核对 {prefix}DIFY_URL')
        if not api_key:
            key_path = BASE / raw_path
            if not raw_path or not key_path.is_file():
                raise ServiceError(f'{label}跑批需要独立的 {prefix}DIFY_URL 与 {prefix}KEY_FILE')
            try:
                if not key_path.read_text(encoding='utf-8').strip():
                    raise ServiceError(label + '跑批密钥文件为空')
            except (OSError, UnicodeError):
                raise ServiceError(label + '跑批密钥文件不可读') from None
        batch_states[key_name] = 'dify'
    backend = rec.get('DB_BACKEND', 'auto').lower()
    uses_mysql = backend == 'mysql' or (backend == 'auto' and rec.get('MYSQL_HOST'))
    if uses_mysql and rec.get('DB_AUTO_MIGRATE', '').lower() not in ('false', '0', 'no'):
        raise ServiceError('外部 MySQL 不自动迁移，请核实表结构并配置 DB_AUTO_MIGRATE=false')
    print(
        f'config=ok batch={batch_states["spot"]} link=127.0.0.1:{link_port} '
        f'workflows=2 money_batch={batch_states["money"]}'
    )
    return link_port


@dataclass(frozen=True)
class Process:
    pid: int
    birth: int
    root: Path


@dataclass(frozen=True)
class Slot:
    service: str
    port: int
    state: str
    process: Process | None = None

    def show(self):
        suffix = f' pid={self.process.pid}' if self.process else ''
        print(f'{self.service} port={self.port} state={self.state}{suffix}', flush=True)


def listeners(port):
    sockets = set()
    for table in ('net/tcp', 'net/tcp6'):
        source = PROC / table
        if table.endswith('6') and not source.exists():
            continue
        for line in source.read_text().splitlines()[1:]:
            fields = line.split()
            if fields[3] == '0A' and int(fields[1].split(':')[-1], 16) == port:
                sockets.add('socket:[' + fields[9] + ']')
    return sockets


def parents():
    family = {1}
    pid = os.getpid()
    while pid > 1 and pid not in family:
        family.add(pid)
        pid = int((PROC / str(pid) / 'stat').read_text().rsplit(')', 1)[-1].split()[1])
    return family


def verify_service_signature(name, root, entry):
    """薄门面 + 子包双验真：入口文件名与目标服务符号须匹配，且类定义与端口配置键须存在于入口或对应子包中。"""
    if name not in SIGNATURE_SPECS or not entry.is_file():
        return False
    if entry.name != SCRIPTS[name] or entry.parent.name != 'huaxia':
        return False
    symbol, class_def, class_subpaths, port_subpaths = SIGNATURE_SPECS[name]
    port_key = PORT_KEYS[name].encode()
    src = entry.read_bytes()
    if symbol not in src:
        return False

    def _has_marker(marker, subpaths):
        if marker in src:
            return True
        for rel in subpaths:
            candidate = root / rel
            if candidate.is_file() and marker in candidate.read_bytes():
                return True
        return False

    return _has_marker(class_def, class_subpaths) and _has_marker(port_key, port_subpaths)


def identify(name, pid):
    """只接受本用户的 Python 主程序。忽略参数中提到文件名的其他进程。"""
    proc = PROC / str(pid)
    if pid in parents() or proc.stat().st_uid != os.geteuid():
        return None
    fields = (proc / 'stat').read_text().rsplit(')', 1)[-1].split()
    if fields[0] in ('Z', 'X'):
        return None
    exe = os.readlink(proc / 'exe').removesuffix(' (deleted)')
    if not re.fullmatch(r'python(?:3(?:\.\d+)?)?', Path(exe).name):
        return None
    argv = [os.fsdecode(s) for s in (proc / 'cmdline').read_bytes().split(b'\0') if s]
    parts = argv[1:]
    while parts and re.fullmatch(r'-[BIEsSuOq]+', parts[0]):
        parts.pop(0)
    if not parts:
        return None
    cwd = (proc / 'cwd').resolve(strict=True)
    expected = SCRIPTS[name]
    if parts[0] == '-m' and len(parts) > 1 and parts[1] == 'huaxia.' + Path(expected).stem:
        entry = cwd / 'huaxia' / expected
    elif not parts[0].startswith('-'):
        entry = (cwd / parts[0]).resolve(strict=True)
    else:
        return None
    if entry.name != expected or entry.parent.name != 'huaxia':
        return None
    root = entry.parent.parent
    if not (root / (PREFIX[name] + '.env.example')).is_file() or not (root / 'huaxia/__init__.py').is_file():
        return None
    if not verify_service_signature(name, root, entry):
        return None
    return Process(pid, int(fields[19]), root)


def locate(name, port):
    owned = listeners(port)
    if not owned:
        return Slot(name, port, 'stopped')
    conflict = Slot(name, port, 'conflict')
    if len(owned) != 1:
        return conflict
    candidates = []
    for proc in PROC.iterdir():
        if not proc.name.isdecimal():
            continue
        try:
            if proc.stat().st_uid != os.geteuid():
                continue
            for fd in (proc / 'fd').iterdir():
                try:
                    if os.readlink(fd) in owned:
                        candidates.append(int(proc.name))
                        break
                except FileNotFoundError:
                    continue
        except OSError:
            continue
    if len(candidates) != 1:
        return conflict
    try:
        live = identify(name, candidates[0])
    except OSError:
        return conflict
    if live is None:
        return conflict
    state = 'running' if live.root == BASE else 'legacy'
    return Slot(name, port, state, live)


def unchanged(name, identity):
    try:
        return identify(name, identity.pid) == identity
    except (FileNotFoundError, ProcessLookupError, PermissionError, OSError):
        return False


def clean_receipt(name, identity):
    receipt = identity.root / 'run' / (PREFIX[name] + '.pid')
    try:
        if not receipt.is_symlink() and receipt.read_text().strip() == str(identity.pid):
            receipt.unlink()
    except OSError:
        pass
    if identity.root == BASE:
        (RUN / (name + '.json')).unlink(missing_ok=True)


def terminate(slot):
    identity = slot.process
    if not identity:
        return
    name = slot.service
    fd = None
    try:
        if hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'):
            try:
                fd = os.pidfd_open(identity.pid)
            except OSError as exc:
                if exc.errno not in (errno.ENOSYS, errno.EINVAL):
                    raise
        if locate(name, slot.port).process != identity or not unchanged(name, identity):
            raise ServiceError(name + ' 进程身份已变化，已取消停止')
        if fd is not None:
            signal.pidfd_send_signal(fd, signal.SIGTERM)
        else:
            # 旧内核没有 pidfd 时，前一行已重新核对用户、进程出生时间、脚本和监听套接字。
            os.kill(identity.pid, signal.SIGTERM)
    finally:
        if fd is not None:
            os.close(fd)
    deadline = time.monotonic() + TIMEOUT
    while unchanged(name, identity):
        if time.monotonic() >= deadline:
            raise ServiceError(name + ' 未在等待期内退出，保留进程与状态')
        time.sleep(0.15)
    clean_receipt(name, identity)
    print(f'{name} port={slot.port} state=stopped pid={identity.pid} previous={slot.state}', flush=True)


def existing(name, requested):
    """配置改端口后仍能找到当前安装的旧进程，不按 PID 文件向无关进程发信号。"""
    receipt = RUN / (name + '.json')
    if receipt.is_file():
        try:
            rec = json.loads(receipt.read_text())
            if rec['port'] != requested:
                old = locate(name, rec['port'])
                if old.state == 'running' and (old.process.pid, old.process.birth) == (
                    rec['pid'],
                    rec['birth'],
                ):
                    return old
        except (ValueError, TypeError, KeyError):
            pass
    return locate(name, requested)


def _probe_host_for(name):
    host_key = 'MSG_RECEIVER_HOST' if name == 'receiver' else 'MSG_TESTER_HOST'
    raw = (config(name).get(host_key) or '').strip()
    if raw and raw not in ('0.0.0.0', '::', '*'):
        return raw
    return '127.0.0.1'


def probe(port, path, method='GET', host='127.0.0.1'):
    conn = http.client.HTTPConnection(host, port, timeout=2)
    try:
        conn.request(method, path)
        res = conn.getresponse()
        data = res.read(1048576)
        return res.status, json.loads(data) if data and method == 'GET' else {}
    except (OSError, ValueError, http.client.HTTPException):
        return 0, {}
    finally:
        conn.close()


def healthy(name, ports):
    host = _probe_host_for(name)
    if name == 'receiver':
        return probe(ports[name], '/v1/messages', 'OPTIONS', host=host)[0] in (200, 204)
    code, body = probe(ports[name], '/api/meta', host=host)
    if code != 200 or body.get('service') != 'msg_tester_web':
        return False
    code, result = probe(ports[name], '/api/health', host=host)
    return (
        code == 200
        and result.get('tester_web') == 'ok'
        and result.get('receiver_http') == 200
        and (result.get('receiver') or {}).get('status') == 'ok'
    )


def bring_up(name, ports, link, cfg):
    exe = BASE / 'python/bin/python3.12'
    entry = BASE / 'huaxia' / SCRIPTS[name]
    command = [str(exe), '-I', '-S', '-B', str(entry), '--env-file', str(env_file(name))]
    isolated = {
        k: os.environ[k]
        for k in ('HOME', 'LANG', 'LC_ALL', 'TZ', 'SSL_CERT_FILE', 'SSL_CERT_DIR')
        if k in os.environ
    }
    isolated.update(
        PATH='/usr/bin:/bin', LD_LIBRARY_PATH=str(BASE / 'python/lib'), NO_PROXY='localhost,127.0.0.1,::1'
    )
    if LINK_PORT not in config(name):
        isolated[LINK_PORT] = cfg[name][LINK_PORT]
        isolated[LINK_KEY] = cfg[name][LINK_KEY]
    if name == 'web':
        isolated['MSG_TESTER_BATCH_MODE'] = batch_engine(cfg['web'])
    logfile = LOG / (PREFIX[name] + '.log')
    with logfile.open('ab') as stream:
        child = subprocess.Popen(
            command,
            cwd=BASE,
            stdin=subprocess.DEVNULL,
            stdout=stream,
            stderr=stream,
            close_fds=True,
            start_new_session=True,
            env=isolated,
        )
    deadline = time.monotonic() + TIMEOUT
    try:
        while time.monotonic() < deadline:
            if child.poll() is not None:
                break
            if listeners(ports[name]):
                slot = locate(name, ports[name])
                if slot.state == 'running' and slot.process.pid == child.pid and healthy(name, ports):
                    if name == 'receiver' and locate(name, link).process != slot.process:
                        raise ServiceError('内部测试端口没有由该接收服务监听')
                    identity = slot.process
                    write_file(RUN / (PREFIX[name] + '.pid'), str(child.pid) + '\n')
                    receipt = {'pid': child.pid, 'birth': identity.birth, 'port': slot.port}
                    write_file(RUN / (name + '.json'), json.dumps(receipt) + '\n')
                    slot.show()
                    return slot
            time.sleep(0.2)
        raise ServiceError(name + ' 未就绪，请查看 logs/' + logfile.name)
    except BaseException:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=TIMEOUT)
        raise


def service_status(slots, ports):
    rc = 0
    for s in SERVICES:
        slot = slots[s]
        slot.show()
        if slot.state == 'conflict':
            rc = 1
        elif slot.state != 'running' and not rc:
            rc = 3
        elif slot.state == 'running' and slot.port != ports[s]:
            print(f'{s} configured_port={ports[s]} restart_required=true')
            rc = 1
    if not rc:
        good = all(healthy(s, ports) for s in SERVICES)
        print('ready=' + ('yes' if good else 'no'))
        if not good:
            return 1
    return rc


def manage(action):
    if action == 'verify':
        verify()
        return 0
    if action == 'logs':
        path = LOG / 'operations.log'
        if path.exists():
            from collections import deque

            with path.open(encoding='utf-8') as lines:
                print(''.join(deque(lines, 60)), end='')
        print('logs/msg_receiver.log  logs/msg_tester_web.log')
        return 0
    if action in ('start', 'restart', 'init', 'check-config'):
        verify()
    if action in ('start', 'restart', 'init'):
        initialize()
    cfg = {s: config(s) for s in SERVICES}
    if action in ('start', 'restart', 'check-config', 'init'):
        legacy_link(cfg, preview=action == 'check-config')
    if action == 'check-config' and any(not env_file(s).exists() for s in SERVICES):
        existing_key = next((e.get(LINK_KEY) for e in cfg.values() if e.get(LINK_KEY)), 'preview')
        for name in SERVICES:
            if not env_file(name).exists():
                cfg[name][LINK_KEY] = existing_key
    ports = ports_for(cfg)
    if action in ('check-config', 'init'):
        validate(cfg, ports)
        return 0
    slots = {s: existing(s, ports[s]) for s in SERVICES}
    if action == 'status':
        return service_status(slots, ports)
    if action == 'stop':
        rejected = False
        for s in reversed(SERVICES):
            if slots[s].state == 'conflict':
                slots[s].show()
                rejected = True
            elif slots[s].process:
                terminate(slots[s])
            else:
                slots[s].show()
        return int(rejected)
    link = validate(cfg, ports)
    # 先检查所有目标，再停旧版。任一端口身份不明不得中断另一个服务。
    for s, slot in slots.items():
        if slot.state == 'conflict' or (slot.port != ports[s] and listeners(ports[s])):
            raise ServiceError(f'{s} port={ports[s]} state=conflict，保留已有进程')
    if listeners(link):
        owner = locate('receiver', link)
        if not owner.process or owner.process != slots['receiver'].process:
            raise ServiceError(f'internal port={link} state=conflict，保留已有进程')
    restart = action == 'restart' or any(slots[s].port != ports[s] for s in SERVICES)
    for s in reversed(SERVICES):
        slot = slots[s]
        if slot.process and (slot.state == 'legacy' or restart):
            terminate(slot)
    RUN.mkdir(exist_ok=True, mode=0o700)
    LOG.mkdir(exist_ok=True, mode=0o700)
    started = []
    try:
        for name in SERVICES:
            slot = locate(name, ports[name])
            if slot.state == 'running':
                if not healthy(name, ports):
                    raise ServiceError(name + ' 在运行但业务检查未通过，请核对配置并使用 restart')
                slot.show()
            elif slot.state == 'stopped':
                started.append(bring_up(name, ports, link, cfg))
            else:
                raise ServiceError(name + ' 端口状态已变化，停止本次操作')
        if not all(healthy(s, ports) for s in SERVICES):
            raise ServiceError('两端服务状态不一致')
    except BaseException:
        for item in reversed(started):
            if unchanged(item.service, item.process):
                terminate(item)
        raise
    web_host = _probe_host_for('web')
    web_host = f'[{web_host}]' if ':' in web_host and not web_host.startswith('[') else web_host
    print(f'ready=yes http://{web_host}:{ports["web"]}/  http://{web_host}:{ports["web"]}/batch')
    return 0


def main():
    parser = argparse.ArgumentParser(description='华夏理财离线服务管理')
    actions = ('start', 'stop', 'restart', 'status', 'verify', 'check-config', 'selftest', 'es-check', 'dify-check', 'init', 'logs')
    parser.add_argument('action', choices=actions, nargs='?', default='status')
    action = parser.parse_args().action
    rc = 1
    change = action in ('start', 'stop', 'restart', 'init')
    try:
        if action == 'selftest':
            verify()
            script = BASE / 'ops/selftest.py'
            if not script.is_file():
                raise ServiceError('缺少自检脚本 ops/selftest.py')
            return subprocess.run(
                [sys.executable, '-I', '-S', '-B', str(script)],
                cwd=BASE,
                env={**os.environ, 'LD_LIBRARY_PATH': str(BASE / 'python/lib')},
                check=False,
            ).returncode
        if action == 'es-check':
            return check_es()
        if action == 'dify-check':
            return check_dify()
        # 同用户同机的并发升级、启动和停止串行，不依赖之前安装的 PID 文件。
        fd = os.open(
            f'/tmp/huaxia-services-{os.geteuid()}.lock',
            os.O_CLOEXEC | os.O_NOFOLLOW | os.O_CREAT | os.O_RDWR,
            0o600,
        )
        with os.fdopen(fd, 'r+') as lock:
            meta = os.fstat(lock.fileno())
            if not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid():
                raise ServiceError('服务锁文件无效')
            fcntl.flock(lock, fcntl.LOCK_EX if change else fcntl.LOCK_SH)
            rc = manage(action)
    except ServiceError as exc:
        print('ERROR', exc, file=sys.stderr)
    except Exception as exc:  # noqa: BLE001 - 错误正文可能包含现场配置，只输出类型。
        print('ERROR', action, type(exc).__name__, '请检查配置、文件权限和服务日志', file=sys.stderr)
    finally:
        if change and LOG.is_dir():
            try:
                with (LOG / 'operations.log').open('a', encoding='utf-8') as handle:
                    handle.write(time.strftime('%Y-%m-%d %H:%M:%S') + f' action={action} result={rc}\n')
            except OSError:
                pass
    return rc


if __name__ == '__main__':
    raise SystemExit(main())
