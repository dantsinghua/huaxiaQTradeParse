"""华夏理财上下游可靠接入编排模块（多席位独立鉴权、业务域自动路由、HMAC 报文签名/验签、异步消费与 Outbox 退避重试调度）。"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import hmac
import json
import logging
import os
import threading
import time
from typing import Callable

VALID_DOMAINS = ('spot_bond', 'money_market')

# 活跃消费在一个租期内有两次续约机会。进程退出后最多等待一个租期即可接管。
PARSE_LEASE_SECONDS = 180


@contextmanager
def maintain_parse_lease(renew: Callable[[], bool]):
    """长解析按持有者续租。回调失去所有权后停止，最终提交仍由存储层核对租约。"""
    finished = threading.Event()

    def heartbeat():
        while not finished.wait(PARSE_LEASE_SECONDS / 3):
            try:
                if not renew():
                    return
            except Exception as exc:
                logging.getLogger(__name__).warning('[ASYNC-PARSE] lease renewal failed: %s', type(exc).__name__)

    thread = threading.Thread(target=heartbeat, name='hx-parse-lease', daemon=True)
    thread.start()
    try:
        yield
    finally:
        finished.set()
        # 行内连接只能串行使用，必须在结束续租后才允许主线程结算或归还连接。
        thread.join()


def sign_webhook_payload(secret: str, raw_body: bytes, timestamp: str | int | None = None) -> tuple[str, str]:
    """生成出站/入站标准 HMAC-SHA256 签名头：(X-Huaxia-Timestamp, X-Huaxia-Signature)。"""
    ts = str(int(time.time()) if timestamp is None else timestamp).strip()
    msg = ts.encode('ascii') + b'.' + raw_body
    digest = hmac.new(secret.encode('utf-8'), msg, hashlib.sha256).hexdigest()
    return ts, f'sha256={digest}'


def verify_webhook_signature(
    secret: str,
    raw_body: bytes,
    timestamp_hdr: str | None,
    signature_hdr: str | None,
    *,
    tolerance_seconds: int = 300,
    now_ts: int | None = None,
) -> tuple[bool, str]:
    """校验入站 Webhook HMAC-SHA256 签名与防重放时间窗。"""
    if not secret:
        return True, 'ok'
    ts_raw = (timestamp_hdr or '').strip()
    sig_raw = (signature_hdr or '').strip()
    if not ts_raw or not sig_raw:
        return False, 'WEBHOOK_SIGNATURE_MISSING'
    if not (ts_raw.isascii() and ts_raw.isdecimal()):
        return False, 'WEBHOOK_TIMESTAMP_INVALID'
    if not sig_raw.isascii():
        return False, 'WEBHOOK_SIGNATURE_MISMATCH'
    try:
        ts_int = int(ts_raw)
    except ValueError:
        return False, 'WEBHOOK_TIMESTAMP_INVALID'
    curr = int(time.time()) if now_ts is None else int(now_ts)
    if tolerance_seconds > 0 and abs(curr - ts_int) > tolerance_seconds:
        return False, 'WEBHOOK_TIMESTAMP_EXPIRED'
    _, expected_sig = sign_webhook_payload(secret, raw_body, ts_raw)
    if not hmac.compare_digest(expected_sig, sig_raw):
        return False, 'WEBHOOK_SIGNATURE_MISMATCH'
    return True, 'ok'


class WakeSignal:
    """带代数计数器的条件变量唤醒器，防止多 Worker 并发消费时丢失通知。"""

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._gen = 0

    def snapshot(self) -> int:
        with self._cond:
            return self._gen

    def notify_all(self) -> None:
        with self._cond:
            self._gen += 1
            self._cond.notify_all()

    def wait(self, seen_gen: int, timeout: float, stopping: threading.Event) -> None:
        if stopping.is_set():
            return
        with self._cond:
            if self._gen == seen_gen and not stopping.is_set():
                self._cond.wait(timeout=max(0.05, float(timeout)))


class SourceAuthRegistry:
    """企点 / QTrade 多采集席位鉴权（Bearer + DMZ mTLS `X-Huaxia-Verified-Source` 双向绑定）与席位自动业务域路由器。"""

    def __init__(
        self,
        *,
        source_keys: dict[str, str] | None = None,
        source_domains: dict[str, str] | None = None,
        account_domains: dict[str, str] | None = None,
        global_api_key: str | None = None,
        default_domain: str = 'money_market',
    ) -> None:
        self._lock = threading.RLock()
        self._global_api_key = (global_api_key or '').strip() or None
        self._default_domain = default_domain if default_domain in VALID_DOMAINS else 'money_market'
        self._token_sha_to_source: dict[bytes, str] = {}
        self._source_ids: set[str] = set()
        self._source_domains: dict[str, str] = {}
        self._account_domains: dict[str, str] = {}

        if source_keys:
            self.set_source_keys(source_keys)
        if source_domains:
            for sid, dom in source_domains.items():
                if dom in VALID_DOMAINS and str(sid).strip():
                    self._source_domains[str(sid).strip()] = dom
        if account_domains:
            for acc, dom in account_domains.items():
                if dom in VALID_DOMAINS and str(acc).strip():
                    self._account_domains[str(acc).strip()] = dom

    @classmethod
    def from_env(cls, *, global_api_key: str | None = None, environ: dict[str, str] | None = None) -> SourceAuthRegistry:
        env = environ if environ is not None else os.environ
        source_keys: dict[str, str] = {}
        raw_keys_json = (env.get('QIDIAN_SOURCE_KEYS_JSON') or '').strip()
        if raw_keys_json:
            parsed = json.loads(raw_keys_json)
            if not isinstance(parsed, dict) or not parsed:
                raise ValueError('QIDIAN_SOURCE_KEYS_JSON_INVALID')
            for k, v in parsed.items():
                source_keys[str(k)] = str(v)
        elif (env.get('QIDIAN_SOURCE_ID') or '').strip() and (env.get('QIDIAN_API_KEY') or '').strip():
            source_keys[env['QIDIAN_SOURCE_ID'].strip()] = env['QIDIAN_API_KEY'].strip()

        source_domains: dict[str, str] = {}
        raw_dom_json = (env.get('QIDIAN_SOURCE_DOMAINS_JSON') or '').strip()
        if raw_dom_json:
            parsed_d = json.loads(raw_dom_json)
            if not isinstance(parsed_d, dict):
                raise ValueError('QIDIAN_SOURCE_DOMAINS_JSON_INVALID')
            for k, v in parsed_d.items():
                dom = str(v).strip().lower()
                if dom not in VALID_DOMAINS:
                    raise ValueError(f'UNSUPPORTED_DOMAIN:{dom}')
                source_domains[str(k).strip()] = dom

        account_domains: dict[str, str] = {}
        raw_acc_json = (env.get('QIDIAN_ACCOUNT_DOMAINS_JSON') or '').strip()
        if raw_acc_json:
            parsed_a = json.loads(raw_acc_json)
            if not isinstance(parsed_a, dict):
                raise ValueError('QIDIAN_ACCOUNT_DOMAINS_JSON_INVALID')
            for k, v in parsed_a.items():
                dom = str(v).strip().lower()
                if dom not in VALID_DOMAINS:
                    raise ValueError(f'UNSUPPORTED_DOMAIN:{dom}')
                account_domains[str(k).strip()] = dom

        def_dom = (env.get('QIDIAN_DEFAULT_DOMAIN') or 'money_market').strip().lower()
        if def_dom not in VALID_DOMAINS:
            def_dom = 'money_market'
        eff_global = global_api_key if global_api_key is not None else (env.get('MSG_RECEIVER_API_KEY') or '').strip()
        return cls(
            source_keys=source_keys,
            source_domains=source_domains,
            account_domains=account_domains,
            global_api_key=eff_global or None,
            default_domain=def_dom,
        )

    def set_source_keys(self, source_keys: dict[str, str]) -> None:
        token_map: dict[bytes, str] = {}
        sids: set[str] = set()
        for raw_sid, raw_tok in source_keys.items():
            sid = str(raw_sid or '').strip()
            tok = str(raw_tok or '').strip()
            if not sid or len(sid) > 255 or not tok or any(ord(ch) < 33 or ord(ch) > 126 for ch in tok):
                raise ValueError('QIDIAN_SOURCE_KEYS_INVALID')
            fp = hashlib.sha256(f'Bearer {tok}'.encode('utf-8')).digest()
            if fp in token_map:
                raise ValueError('QIDIAN_SOURCE_KEY_DUPLICATE')
            token_map[fp] = sid
            sids.add(sid)
        with self._lock:
            self._token_sha_to_source = token_map
            self._source_ids = sids

    def has_dedicated_source_keys(self) -> bool:
        with self._lock:
            return bool(self._token_sha_to_source)

    def has_admin_key(self) -> bool:
        with self._lock:
            return bool(self._global_api_key)

    def authenticate_http_request(
        self,
        auth_header: str | None,
        verified_source_header: str | None = None,
        *,
        allow_source_token: bool = False,
    ) -> tuple[bool, str | None]:
        """校验 HTTP 请求鉴权：
        - 返回 `(authorized, bound_source_id)`；
        - 若配置了独立多席位密钥且 `allow_source_token=True`（如 `/v1/qidian/batches`、`/v1/entities/fuzzy-match`），
          会匹配席位专属 Bearer Token 并校验 `X-Huaxia-Verified-Source` 一致性；
        - 同时兼容全局管理 `MSG_RECEIVER_API_KEY`。
        """
        auth = (auth_header or '').strip()
        gw_src = (verified_source_header or '').strip() or None
        with self._lock:
            has_source_keys = bool(self._token_sha_to_source)
            global_key = self._global_api_key
            if allow_source_token and has_source_keys and auth:
                fp = hashlib.sha256(auth.encode('utf-8')).digest()
                matched_sid = self._token_sha_to_source.get(fp)
                if matched_sid is not None:
                    if gw_src is not None and gw_src != matched_sid:
                        return False, None
                    return True, matched_sid

            if global_key:
                expected = f'Bearer {global_key}'
                if hmac.compare_digest(auth.encode('utf-8'), expected.encode('utf-8')):
                    return True, gw_src
                return False, None

            if has_source_keys:
                return False, None

            return True, gw_src

    def update_routing(
        self,
        *,
        source_domains: dict[str, str | None] | None = None,
        account_domains: dict[str, str | None] | None = None,
        default_domain: str | None = None,
    ) -> dict:
        with self._lock:
            if default_domain is not None:
                d = str(default_domain).strip().lower()
                if d not in VALID_DOMAINS:
                    raise ValueError(f'UNSUPPORTED_DOMAIN:{d}')
                self._default_domain = d
            if isinstance(source_domains, dict):
                for raw_k, raw_v in source_domains.items():
                    k = str(raw_k).strip()
                    if not k:
                        continue
                    if raw_v is None or str(raw_v).strip() == '':
                        self._source_domains.pop(k, None)
                    else:
                        d = str(raw_v).strip().lower()
                        if d not in VALID_DOMAINS:
                            raise ValueError(f'UNSUPPORTED_DOMAIN:{d}')
                        self._source_domains[k] = d
            if isinstance(account_domains, dict):
                for raw_k, raw_v in account_domains.items():
                    k = str(raw_k).strip()
                    if not k:
                        continue
                    if raw_v is None or str(raw_v).strip() == '':
                        self._account_domains.pop(k, None)
                    else:
                        d = str(raw_v).strip().lower()
                        if d not in VALID_DOMAINS:
                            raise ValueError(f'UNSUPPORTED_DOMAIN:{d}')
                        self._account_domains[k] = d
            return self.routing_snapshot()

    def resolve_domain(
        self,
        *,
        source_id: str | None = None,
        source_account_id: str | None = None,
        explicit_domain: str | None = None,
        fallback_domain: str | None = None,
    ) -> str:
        if explicit_domain:
            d = str(explicit_domain).strip().lower()
            if d in VALID_DOMAINS:
                return d
        with self._lock:
            if source_id and source_id in self._source_domains:
                return self._source_domains[source_id]
            if source_account_id and source_account_id in self._account_domains:
                return self._account_domains[source_account_id]
            env_dom = (os.environ.get('QIDIAN_DEFAULT_DOMAIN') or '').strip().lower()
            if env_dom in VALID_DOMAINS:
                return env_dom
            if fallback_domain and fallback_domain in VALID_DOMAINS:
                return fallback_domain
            return self._default_domain

    def routing_snapshot(self) -> dict:
        with self._lock:
            return {
                'default_domain': self._default_domain,
                'configured_sources': sorted(self._source_ids),
                'dedicated_source_auth_enabled': bool(self._token_sha_to_source),
                'source_domains': dict(self._source_domains),
                'account_domains': dict(self._account_domains),
            }


class BackgroundIntegrationCoordinator:
    """管理企点异步队列消费线程池 + Outbox 指数退避重推线程池（跨会话并行、同会话队头严格串行）。"""

    def __init__(
        self,
        *,
        claim_and_parse_one: Callable[[tuple[str, ...]], tuple[str, bool] | None],
        claim_and_deliver_one: Callable[[tuple[str, ...]], tuple[str, bool] | None],
        parse_workers: int = 2,
        deliver_workers: int = 2,
        poll_interval_sec: float = 0.5,
        logger: logging.Logger | None = None,
    ) -> None:
        self._claim_and_parse_one = claim_and_parse_one
        self._claim_and_deliver_one = claim_and_deliver_one
        self._parse_workers = max(1, int(parse_workers))
        self._deliver_workers = max(1, int(deliver_workers))
        self._poll_interval = max(0.05, float(poll_interval_sec))
        self._logger = logger or logging.getLogger('huaxia.integrations')

        self.parse_wakeup = WakeSignal()
        self.deliver_wakeup = WakeSignal()
        self._stopping = threading.Event()
        self._started = False
        self._threads: list[threading.Thread] = []

        self._parse_lock = threading.Lock()
        self._active_parse_sessions: set[str] = set()
        self._deliver_lock = threading.Lock()
        self._active_deliver_sessions: set[str] = set()

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        for i in range(self._parse_workers):
            t = threading.Thread(target=self._parse_loop, name=f'hx-async-parse-{i + 1}', daemon=True)
            self._threads.append(t)
            t.start()
        for i in range(self._deliver_workers):
            t = threading.Thread(target=self._deliver_loop, name=f'hx-outbox-retry-{i + 1}', daemon=True)
            self._threads.append(t)
            t.start()

    def stop(self) -> None:
        self._stopping.set()
        self.parse_wakeup.notify_all()
        self.deliver_wakeup.notify_all()
        for t in self._threads:
            t.join(timeout=3.0)
        self._threads.clear()
        self._started = False

    def step_parse_once(self) -> bool:
        return self._claim_and_parse_one(self._parse_lock, self._active_parse_sessions)

    def step_deliver_once(self) -> bool:
        return self._claim_and_deliver_one(self._deliver_lock, self._active_deliver_sessions)

    def drain_parse(self, max_items: int = 200) -> int:
        handled = 0
        for _ in range(max(1, int(max_items))):
            if not self.step_parse_once():
                break
            handled += 1
        return handled

    def drain_deliver(self, max_items: int = 200) -> int:
        handled = 0
        for _ in range(max(1, int(max_items))):
            if not self.step_deliver_once():
                break
            handled += 1
        return handled

    def _parse_loop(self) -> None:
        while not self._stopping.is_set():
            seen = self.parse_wakeup.snapshot()
            try:
                while not self._stopping.is_set() and self.step_parse_once():
                    pass
            except Exception:
                self._logger.exception('[INTEGRATION] unhandled error in async qidian parse worker')
            self.parse_wakeup.wait(seen, self._poll_interval, self._stopping)

    def _deliver_loop(self) -> None:
        while not self._stopping.is_set():
            seen = self.deliver_wakeup.snapshot()
            try:
                while not self._stopping.is_set() and self.step_deliver_once():
                    pass
            except Exception:
                self._logger.exception('[INTEGRATION] unhandled error in outbox retry worker')
            self.deliver_wakeup.wait(seen, self._poll_interval, self._stopping)
