"""现券跑批环境配置、日志、Dify 客户端与本地预节点编译。"""
from __future__ import annotations

import hashlib
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import sys

try:
    import yaml
except ImportError:
    yaml = None

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.context_client import DifyContextClient
from scripts.spot_batch import _facade_attr

CELL_CHAR_LIMIT = 30000


def _close_quietly(resource) -> None:
    """关闭驱动类资源；关闭失败不覆盖主流程异常。"""
    try:
        resource.close()
    except Exception:
        pass


def _rel_or_name(p: Path | None) -> str | None:
    if p is None:
        return None
    root_dir = _facade_attr('ROOT', ROOT)
    try:
        return p.resolve().relative_to(root_dir.resolve()).as_posix()
    except ValueError:
        return p.name


def _parse_simple_env_value(raw_val: str, lineno: int) -> str:
    v_lstrip = raw_val.lstrip()
    if not v_lstrip or v_lstrip.startswith('#'):
        return ''
    if v_lstrip.startswith('"'):
        buf: list[str] = []
        i = 1
        closed = False
        while i < len(v_lstrip):
            ch = v_lstrip[i]
            if ch == '\\':
                if i + 1 >= len(v_lstrip):
                    raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
                nxt = v_lstrip[i + 1]
                if nxt == '"':
                    buf.append('"')
                elif nxt == '\\':
                    buf.append('\\')
                elif nxt == 'n':
                    buf.append('\n')
                elif nxt == 'r':
                    buf.append('\r')
                elif nxt == 't':
                    buf.append('\t')
                else:
                    buf.append('\\')
                    buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                closed = True
                break
            buf.append(ch)
            i += 1
        if not closed:
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        tail = v_lstrip[i + 1 :]
        if tail.strip() and not tail.lstrip().startswith('#'):
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        return ''.join(buf)
    if v_lstrip.startswith("'"):
        end_idx = v_lstrip.find("'", 1)
        if end_idx < 1:
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        tail = v_lstrip[end_idx + 1 :]
        if tail.strip() and not tail.lstrip().startswith('#'):
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        return v_lstrip[1:end_idx]
    m_cmt = re.search(r'\s+#', v_lstrip)
    if m_cmt:
        v_lstrip = v_lstrip[: m_cmt.start()]
    return v_lstrip.rstrip()


def _load_simple_env(env_path: Path) -> None:
    """无第三方依赖加载 KEY=VALUE 配置文件（进程已有环境变量优先，支持转义引号与行尾 # 注释）。"""
    if not env_path.is_file():
        return
    seen: set[str] = set()
    for lineno, raw_line in enumerate(env_path.read_text(encoding='utf-8-sig').splitlines(), 1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        key, sep, raw_val = raw_line.partition('=')
        key = key.strip()
        if not sep or not re.fullmatch(r'[A-Z][A-Z0-9_]*', key) or key in seen:
            raise ValueError(f'CONFIG_INVALID_LINE_{lineno}')
        seen.add(key)
        val = _parse_simple_env_value(raw_val, lineno)
        if key not in os.environ:
            os.environ[key] = val


class SpotBondDifyClient(DifyContextClient):
    """线程安全的 Dify 1.18 Workflow HTTP 客户端（复用 DifyContextClient 熔断、单层退避重试、防重定向与真实 run_id 校验）。"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        workflow_name: str | None = None,
        strict_workflow_name: bool = False,
        timeout: int = 120,
        ca_file: str | None = None,
    ) -> None:
        key_clean = api_key.strip()
        if not key_clean:
            raise ValueError('DIFY_SPOT_BOND_API_KEY_EMPTY')
        super().__init__(
            base_url,
            api_key=key_clean,
            timeout=int(timeout),
            ca_file=(ca_file or '').strip() or None,
            require_run_id=True,
            circuit_breaker=True,
        )
        self.workflow_name = (workflow_name or '').strip() or None
        self.strict_workflow_name = bool(strict_workflow_name)

    def verify_app(self) -> dict:
        info = self._request('/info', None)
        actual_name = info.get('name')
        if self.workflow_name and actual_name != self.workflow_name:
            if self.strict_workflow_name:
                raise ValueError(f'DIFY_WORKFLOW_NAME_MISMATCH: expected={self.workflow_name!r}, actual={actual_name!r}')
            info['_workflow_name_notice'] = f'configured={self.workflow_name!r}, actual={actual_name!r}'
        return info


def _setup_batch_logger(output_dir: Path) -> logging.Logger:
    output_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('huaxia.spot_bond_batch')
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    fmt = logging.Formatter('%(asctime)s.%(msecs)03d [%(levelname)s] [%(threadName)s] [SPOT-BATCH] %(message)s', '%Y-%m-%d %H:%M:%S')
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    fh = RotatingFileHandler(output_dir / 'spot-bond-batch.log', maxBytes=30 * 1024 * 1024, backupCount=5, encoding='utf-8')
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger


def _compile_dify_pre_node(dsl_path: Path):
    dsl_sha = hashlib.sha256(dsl_path.read_bytes()).hexdigest() if dsl_path.is_file() else 'missing'
    if dsl_path.is_file():
        if yaml is not None:
            doc = yaml.safe_load(dsl_path.read_text(encoding='utf-8'))
            nodes = doc['workflow']['graph']['nodes']
            pre_node = next(n for n in nodes if n['id'] == 'pre')
            ns: dict = {}
            exec(compile(pre_node['data']['code'], str(dsl_path) + '#pre', 'exec'), ns)
            return ns['main'], dsl_sha
        from huaxia.msg_receiver_service import parse_dify_dsl_code_nodes_stdlib
        parsed = parse_dify_dsl_code_nodes_stdlib(dsl_path.read_text(encoding='utf-8'))
        pre_code = parsed['code_nodes'].get('pre')
        if pre_code:
            ns = {}
            exec(compile(pre_code, str(dsl_path) + '#pre', 'exec'), ns)
            if callable(ns.get('main')):
                return ns['main'], dsl_sha
    from huaxia.spot_bond_workflow import prepare_spot_context
    return prepare_spot_context, dsl_sha
