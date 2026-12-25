"""资金跑批常量、配置解析、日志与 Dify 客户端。"""
from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.context_client import DifyContextClient

CELL_CHAR_LIMIT = 30000

MESSAGE_FIELDS = (
    'message_id',
    'conversation_id',
    'source_account_id',
    'sender_id',
    'message_direction',
    'message_time',
    'raw_text',
)
BUSINESS_FIELDS = (
    'our_account_raw',
    'funding_direction',
    'huaxia_repo_direction',
    'tenor',
    'amount_wan',
    'rate_pct',
    'counterparty_account_raw',
    'counterparty_institution_raw',
    'our_trader_raw',
    'counterparty_trader_raw',
)
FIELDS = BUSINESS_FIELDS + ('status',)


class _BatchQuotaExhausted(RuntimeError):
    """Dify 额度耗尽时中止当前跑批，避免继续消耗调用并把剩余行全部标错。"""


def _close_quietly(resource) -> None:
    """关闭驱动类资源；关闭失败不覆盖主流程异常。"""
    try:
        resource.close()
    except Exception:
        pass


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


class MoneyMarketDifyClient(DifyContextClient):
    """线程安全的资金 Dify 1.18 Workflow HTTP 客户端（支持私有 CA、应用名核验与流式闪断指数退避重连）。"""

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
            raise ValueError('DIFY_MONEY_API_KEY_EMPTY')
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
    logger = logging.getLogger('huaxia.money_batch')
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    fmt = logging.Formatter('%(asctime)s.%(msecs)03d [%(levelname)s] [%(threadName)s] [MONEY-BATCH] %(message)s', '%Y-%m-%d %H:%M:%S')
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    fh = RotatingFileHandler(output_dir / 'money-batch.log', maxBytes=30 * 1024 * 1024, backupCount=5, encoding='utf-8')
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger
