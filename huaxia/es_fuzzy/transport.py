"""ES 调度解析、远端 Mapping 兼容检查、外连与目录安全校验、熔断器、查询缓存与业务只读封装。"""
from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timedelta
import functools
from pathlib import Path
import re
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request

from huaxia.bond_identity import resolve_bond_identity
from huaxia.circuit_permit import CircuitPermit, CircuitPermits
from huaxia.es_sync_fuzzy import DASH_CONNECTOR_RE
from huaxia.fuzzy_errors import MatchInputError
from huaxia.fuzzy_http import SearchBudget
from .constants import CONNECTOR_SPLIT_RE, PUNCT_BOUNDARY_RE
from .features import extract_financial_features
from .scoring import _business_request_types

# 由门面 huaxia/es_sync_fuzzy.py 在组装完成 EsFuzzyService 后注入，并随门面 monkeypatch 同步更新。
EsFuzzyService = None


def parse_sync_schedule(schedule_raw: str | None) -> dict:
    """解析精简统一的 ES 文件自动抓取时间配置 `ES_SYNC_SCHEDULE`。

    支持格式（单配置项覆盖所有常见抓取策略，无需额外拆分配置项）：
    1. 关闭自动抓取：留空、`off`、`none`、`manual`、`disabled`
    2. 每日定点抓取：`HH:MM`（支持逗号/分号分隔多时点，如 `06:30` 或 `06:30,12:30,18:00`）
    3. 固定周期轮询：`<N>s` / `<N>m` / `<N>h`（如 `15m`、`30m`、`1h`、`30s`，亦兼容 `every 15m`）
    """
    raw = str(schedule_raw or '').strip()
    if not raw or raw.lower() in ('off', 'none', 'manual', 'disabled', 'false', '0'):
        return {
            'enabled': False,
            'mode': 'off',
            'schedule_raw': '',
            'schedule_label': '手动触发',
        }

    # 1) 检查是否为周期轮询（如 15m, 1h, 30s, every 10m）
    iv_m = re.fullmatch(r'(?:every\s+)?(\d+)\s*([smhSMH])', raw)
    if iv_m:
        num = int(iv_m.group(1))
        unit = iv_m.group(2).lower()
        if num <= 0:
            raise ValueError(f'INVALID_ES_SYNC_SCHEDULE:{raw}')
        mult = 1 if unit == 's' else (60 if unit == 'm' else 3600)
        secs = num * mult
        norm = f'{num}{unit}'
        return {
            'enabled': True,
            'mode': 'interval',
            'schedule_raw': norm,
            'interval_seconds': secs,
            'schedule_label': f'每 {norm} 轮询',
        }

    # 2) 检查是否为每日定点 HH:MM[,HH:MM...]
    parts = [p.strip() for p in re.split(r'[,，;；\s]+', raw) if p.strip()]
    times: list[tuple[int, int]] = []
    for p in parts:
        tm = re.fullmatch(r'(\d{1,2}):(\d{2})', p)
        if not tm:
            raise ValueError(
                f'INVALID_ES_SYNC_SCHEDULE:{raw}（请填写每日定点 HH:MM 如 06:30,18:00，或轮询间隔如 15m / 1h，或留空关闭）'
            )
        hh, mm = int(tm.group(1)), int(tm.group(2))
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError(f'INVALID_ES_SYNC_SCHEDULE_TIME:{p}')
        times.append((hh, mm))
    uniq_times = sorted(set(times))
    norm_times = ','.join(f'{h:02d}:{m:02d}' for h, m in uniq_times)
    return {
        'enabled': True,
        'mode': 'daily',
        'schedule_raw': norm_times,
        'times': uniq_times,
        'schedule_label': f'每日 {norm_times}',
    }


def compute_next_scheduled_time(sched: dict, now_dt: datetime | None = None) -> str:
    """计算下一次计划抓取时间（本地时区可读字符串），便于运维监控与测试页面直观展示。"""
    if not sched.get('enabled'):
        return ''
    now = now_dt or datetime.now()
    if sched.get('mode') == 'interval':
        nxt = now + timedelta(seconds=int(sched.get('interval_seconds') or 60))
        return nxt.strftime('%Y-%m-%d %H:%M:%S')
    if sched.get('mode') == 'daily':
        times = sched.get('times') or []
        for hh, mm in times:
            cand = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if cand > now:
                return cand.strftime('%Y-%m-%d %H:%M')
        if times:
            hh, mm = times[0]
            cand = (now + timedelta(days=1)).replace(hour=hh, minute=mm, second=0, microsecond=0)
            return cand.strftime('%Y-%m-%d %H:%M')
    return ''


def _track_index_writes(write):
    """只通知同一实例的查询。部分写入后即使上游报错，也不能沿用写入前的探测。"""
    @functools.wraps(write)
    def tracked(self, *args, **kwargs):
        with self._lock:
            self._index_writers += 1
            self._index_revision += 1
        try:
            return write(self, *args, **kwargs)
        finally:
            with self._lock:
                self._index_writers -= 1
                self._index_revision += 1
    return tracked


class _SearchBudget(SearchBudget):
    def __init__(self, seconds: float):
        super().__init__(seconds)
        self.phase = 'exact'
        self.batches = self.queries = self.es_ms = 0
        self.http_ms = {'exact': 0, 'prefix': 0, 'fallback': 0}
        self.grams = 'unknown'
        self.narrowed = False


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """禁止 HTTP 301/302/303/307/308 自动重定向，防止 SSRF 与 Authorization 头跨主机外泄。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_REQUIRED_ADDITIVE_KEYWORD_FIELDS: tuple[str, ...] = ('primary_key', 'business_id')
_MAPPING_TYPE_CONFLICT_MARKERS: tuple[str, ...] = (
    'cannot be changed from type',
    'of different type',
    'tried to parse field',
)


def is_mapping_type_conflict_text(error_text: str) -> bool:
    """判断 ES 400 错误正文是否明确报告了映射类型冲突。"""
    low = (error_text or '').lower()
    if not low:
        return False
    return any(marker in low for marker in _MAPPING_TYPE_CONFLICT_MARKERS)


def _read_http_error_text(exc: urllib.error.HTTPError, max_bytes: int = 4096) -> str:
    try:
        raw = exc.read(max_bytes)
        return raw.decode('utf-8', 'replace').strip() if raw else ''
    except Exception:
        return ''
    finally:
        try:
            exc.close()
        except Exception:
            pass


def _extract_remote_mapping_props_list(mapping_resp: object) -> list[dict]:
    if not isinstance(mapping_resp, dict) or not mapping_resp:
        return []
    out: list[dict] = []
    for idx_val in mapping_resp.values():
        if not isinstance(idx_val, dict):
            continue
        mappings = idx_val.get('mappings')
        if not isinstance(mappings, dict):
            continue
        props = mappings.get('properties')
        if isinstance(props, dict):
            out.append(props)
            continue
        for sub in mappings.values():
            if isinstance(sub, dict) and isinstance(sub.get('properties'), dict):
                out.append(sub['properties'])
    return out


def _is_safe_additive_field_spec(spec: dict) -> bool:
    if not isinstance(spec, dict):
        return False
    return spec.get('type') in ('keyword', 'boolean', 'integer', 'long', 'double', 'float')


def inspect_remote_mapping_compatibility(mapping_resp: object, target_props: dict) -> dict:
    """核验远端 GET /<index>/_mapping 返回的存量映射是否与目标 schema 兼容。

    - 任一已有字段（含 metadata 子字段）存在 type 冲突 -> conflict=True；
    - 响应空或不含 mappings.properties -> conflict=True；
    - 无类型冲突但缺少 primary_key / business_id（及 metadata 内同名字段） -> compatible=False 且给出 missing_safe_props；
    - 必需字段均存在且类型为 keyword 且无类型冲突 -> compatible=True。
    """
    props_list = _extract_remote_mapping_props_list(mapping_resp)
    if not props_list:
        return {
            'compatible': False,
            'conflict': True,
            'conflict_detail': 'mapping_response_empty_or_invalid',
            'missing_required': list(_REQUIRED_ADDITIVE_KEYWORD_FIELDS),
            'missing_safe_props': {},
        }

    missing_required: list[str] = []
    missing_safe_props: dict = {}
    meta_target = (
        target_props['metadata'].get('properties')
        if isinstance(target_props.get('metadata'), dict)
        else None
    )

    for remote_props in props_list:
        for fname, exp_spec in target_props.items():
            if fname not in remote_props or not isinstance(exp_spec, dict):
                continue
            act_spec = remote_props[fname]
            if not isinstance(act_spec, dict):
                return {
                    'compatible': False,
                    'conflict': True,
                    'conflict_detail': f'invalid_mapping_spec:{fname}',
                    'missing_required': [],
                    'missing_safe_props': {},
                }
            exp_type = exp_spec.get('type')
            act_type = act_spec.get('type')
            if exp_type:
                if act_type and act_type != exp_type:
                    return {
                        'compatible': False,
                        'conflict': True,
                        'conflict_detail': f'type_conflict:{fname}:{act_type}!={exp_type}',
                        'missing_required': [],
                        'missing_safe_props': {},
                    }
                if not act_type and isinstance(act_spec.get('properties'), dict):
                    return {
                        'compatible': False,
                        'conflict': True,
                        'conflict_detail': f'type_conflict:{fname}:object!={exp_type}',
                        'missing_required': [],
                        'missing_safe_props': {},
                    }
            if fname == 'metadata' and isinstance(meta_target, dict):
                act_meta_props = act_spec.get('properties')
                if isinstance(act_meta_props, dict):
                    for mname, mexp in meta_target.items():
                        if mname not in act_meta_props or not isinstance(mexp, dict):
                            continue
                        mact = act_meta_props[mname]
                        if not isinstance(mact, dict):
                            return {
                                'compatible': False,
                                'conflict': True,
                                'conflict_detail': f'invalid_mapping_spec:metadata.{mname}',
                                'missing_required': [],
                                'missing_safe_props': {},
                            }
                        if mexp.get('type') and mact.get('type') != mexp.get('type'):
                            return {
                                'compatible': False,
                                'conflict': True,
                                'conflict_detail': f'type_conflict:metadata.{mname}:{mact.get("type")}!={mexp.get("type")}',
                                'missing_required': [],
                                'missing_safe_props': {},
                            }

        for req_field in _REQUIRED_ADDITIVE_KEYWORD_FIELDS:
            if req_field not in target_props:
                continue
            spec = remote_props.get(req_field)
            if not isinstance(spec, dict) or spec.get('type') != 'keyword':
                if req_field not in missing_required:
                    missing_required.append(req_field)

        for fname, exp_spec in target_props.items():
            if fname not in remote_props and _is_safe_additive_field_spec(exp_spec):
                missing_safe_props[fname] = exp_spec

        if 'metadata' in remote_props and isinstance(remote_props['metadata'], dict) and isinstance(meta_target, dict):
            act_meta_props = remote_props['metadata'].get('properties')
            if isinstance(act_meta_props, dict):
                for req_field in _REQUIRED_ADDITIVE_KEYWORD_FIELDS:
                    if req_field not in meta_target:
                        continue
                    mspec = act_meta_props.get(req_field)
                    if not isinstance(mspec, dict) or mspec.get('type') != 'keyword':
                        mkey = f'metadata.{req_field}'
                        if mkey not in missing_required:
                            missing_required.append(mkey)
                missing_meta = {
                    mname: mexp
                    for mname, mexp in meta_target.items()
                    if mname not in act_meta_props and _is_safe_additive_field_spec(mexp)
                }
                if missing_meta:
                    missing_safe_props.setdefault('metadata', {'properties': {}})['properties'].update(missing_meta)

    return {
        'compatible': len(missing_required) == 0,
        'conflict': False,
        'conflict_detail': '',
        'missing_required': missing_required,
        'missing_safe_props': missing_safe_props,
    }


def _call_resolve_bond_identity(
    service,
    code: str,
    market: str,
    name: str,
    warnings: list[dict] | None,
    *,
    deadline: float | None = None,
):
    """兼容未接收 warnings= / deadline= 关键字参数的测试替身/旧版回调。"""
    try:
        if deadline is not None:
            return resolve_bond_identity(service, code, market, name, warnings=warnings, deadline=deadline)
        return resolve_bond_identity(service, code, market, name, warnings=warnings)
    except TypeError as exc:
        msg = str(exc)
        if 'deadline' in msg:
            try:
                return resolve_bond_identity(service, code, market, name, warnings=warnings)
            except TypeError as exc2:
                if 'warnings' not in str(exc2):
                    raise
                return resolve_bond_identity(service, code, market, name)
        if 'warnings' not in msg:
            raise
        return resolve_bond_identity(service, code, market, name)


_FORBIDDEN_SYNC_PREFIXES: tuple[str, ...] = ('/etc', '/proc', '/sys', '/dev', '/boot', '/root', '/var/spool')


def validate_outbound_http_url(raw_url: str | None, *, allow_empty: bool = True) -> str:
    """统一校验出站 HTTP/HTTPS URL：仅允许 http/https 且 hostname 非空，拒绝控制字符与 file:///ftp:///data:// 等协议。"""
    if raw_url is None:
        if allow_empty:
            return ''
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    s_raw = str(raw_url)
    if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    s = s_raw.strip()
    if not s:
        if allow_empty:
            return ''
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    if re.search(r'[\x00-\x20\x7f]', s):
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    parts = urllib.parse.urlsplit(s)
    if parts.scheme.lower() not in ('http', 'https') or not parts.hostname:
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    try:
        _ = parts.port
    except ValueError:
        raise ValueError('HTTP_URL_SCHEME_INVALID') from None
    return s


def _url_origin_tuple(url: str | None) -> tuple[str, str, int] | None:
    s = (url or '').strip()
    if not s:
        return None
    parts = urllib.parse.urlsplit(s)
    scheme = parts.scheme.lower()
    host = (parts.hostname or '').lower()
    if not scheme or not host:
        return None
    port = parts.port if parts.port is not None else (443 if scheme == 'https' else 80)
    return (scheme, host, port)


def validate_es_sync_dir(raw_dir: str | Path, *, base_root: Path | None = None) -> Path:
    """校验 ES 同步目录安全边界：允许常规数据与测试目录（ROOT 子目录、/var/lib/...、/tmp/...），拦截控制字符与系统敏感目录。"""
    s_raw = str(raw_dir)
    if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    s = s_raw.strip()
    if not s:
        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    p = Path(s)
    root_dir = base_root if base_root is not None else Path(__file__).resolve().parents[2]
    candidate = p if p.is_absolute() else (root_dir / p)
    resolved = candidate.resolve()
    if '.ssh' in p.parts or '.ssh' in resolved.parts or resolved == Path('/'):
        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    for pref in _FORBIDDEN_SYNC_PREFIXES:
        fp = Path(pref)
        for target_p in ((candidate, resolved) if p.is_absolute() else (resolved,)):
            if target_p == fp or fp in target_p.parents:
                raise ValueError('ES_SYNC_DIR_FORBIDDEN')
        fp_res = fp.resolve()
        if resolved == fp_res or fp_res in resolved.parents:
            raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    return resolved


NUMBERED_MENTION_REMAINDER_RE = re.compile(
    r'^[\u4e00-\u9fff]{2,16}(?:第)?(?:\d{1,4}|[零〇一二两三四五六七八九十百]{1,4})[号期](?:[A-Za-z](?:款|类|份额)?)?$'
)


def _drop_issuer_prefix_of_numbered_mention(found: list[dict], text: str) -> list[dict]:
    """丢弃“从带编号产品名上切下来的、不含编号的字头片段”上的命中（机构字头、无编号系列前缀等）。"""
    out: list[dict] = []
    n = len(text)
    for h in found:
        s, e = h['start'], h['end']
        if (
            h.get('matched_on') != 'code'
            and e < n
            and not PUNCT_BOUNDARY_RE.match(text[e])
            and not extract_financial_features(h['text'], h['entity_type'])['serials']
        ):
            run_end = e
            while run_end < n and not PUNCT_BOUNDARY_RE.match(text[run_end]):
                run_end += 1
            rest = DASH_CONNECTOR_RE.sub('', unicodedata.normalize('NFKC', text[e:run_end]))
            if NUMBERED_MENTION_REMAINDER_RE.match(rest) and not CONNECTOR_SPLIT_RE.search(rest):
                continue
        out.append(h)
    return out


_CB_TRIP_REASONS: frozenset[str] = frozenset({
    'MATCH_DEADLINE',
    'ES_IO_TIMEOUT',
    'ES_HTTP_TIMEOUT',
    'ES_SEARCH_TIMEOUT',
    'ES_CONNECTION_FAILED',
    'ES_SERVICE_UNAVAILABLE',
    'ES_REJECTED',
})


class EsCircuitBreaker:
    """线程安全的 ES 检索熔断器：连续传输/超时/过载故障达到阈值后熔断一段时间，防止单轮 10s×N 级联阻塞。"""

    def __init__(self, *, failure_threshold: int = 3, open_seconds: float = 20.0) -> None:
        self.failure_threshold = max(0, int(failure_threshold))
        self.open_seconds = max(1.0, float(open_seconds))
        self._lock = threading.Lock()
        self._permits = CircuitPermits()
        self._failures = 0
        self._opened_until = 0.0
        self._half_open_probe = False
        self._last_reason = ''

    def try_acquire(self) -> tuple[bool, bool]:
        """申请一次请求许可，返回 (allowed, is_probe)。"""
        with self._lock:
            if self.failure_threshold <= 0 or self._opened_until <= 0.0:
                return True, self._permits.remember(self._permits.issue())
            if time.monotonic() < self._opened_until or self._half_open_probe:
                return False, False
            self._half_open_probe = True
            return True, self._permits.remember(self._permits.issue(probe=True))

    def acquire_permit(self) -> CircuitPermit | None:
        return self._permits.capture(self.try_acquire)

    def allow_request(self) -> bool:
        """兼容旧接口：只返回是否放行（拿到的探针归属请用 :meth:`try_acquire`）。"""
        return self.try_acquire()[0]

    def is_open(self) -> bool:
        """非消耗式探查：熔断窗口内或半开探针已被占用时返回 True（不申请探针）。"""
        if self.failure_threshold <= 0:
            return False
        now = time.monotonic()
        with self._lock:
            if self._opened_until <= 0.0:
                return False
            return now < self._opened_until or self._half_open_probe

    def _reset_locked(self) -> None:
        self._permits.invalidate()
        self._failures = 0
        self._opened_until = 0.0
        self._half_open_probe = False
        self._last_reason = ''

    def record_success(self, *, permit: CircuitPermit | None = None) -> None:
        with self._lock:
            if not self._permits.settle(permit, closed=self._opened_until <= 0.0):
                return
            if self._half_open_probe:
                self._reset_locked()
            else:
                self._failures = 0
                self._last_reason = ''

    def release_probe(self, owned: bool = True, *, permit: CircuitPermit | None = None) -> None:
        """探针归属方异常早退（如输入非法或刷新失败）且未结算时释放半开探针，避免 ES 熔断器永久锁死。

        ``owned=False`` 时为空操作：非探针请求绝不能清掉其他线程正在进行的半开探针。
        """
        if not owned:
            return
        with self._lock:
            if self._half_open_probe and self._permits.settle(permit, closed=False, owned=True):
                self._half_open_probe = False

    def record_failure(self, reason: str = '', *, probe_owned: bool | None = None,
                       permit: CircuitPermit | None = None) -> None:
        """本代可熔断故障才记账，探针遇到其他故障时仅释放名额。"""
        with self._lock:
            if not self._permits.settle(permit, closed=self._opened_until <= 0.0, owned=probe_owned):
                return
            if self.failure_threshold <= 0 or (reason and reason not in _CB_TRIP_REASONS):
                self._half_open_probe = False
                return
            self._last_reason = reason or 'ES_UNAVAILABLE'
            self._failures += 1
            if self._half_open_probe or self._failures >= self.failure_threshold:
                self._permits.invalidate()
                self._opened_until = time.monotonic() + self.open_seconds
                self._half_open_probe = False

    def reset(self) -> None:
        with self._lock:
            self._reset_locked()

    def snapshot(self) -> dict:
        now = time.monotonic()
        with self._lock:
            if self._opened_until > now:
                state = 'open'
                rem = round(self._opened_until - now, 2)
            elif self._half_open_probe:
                state = 'half_open'
                rem = 0.0
            else:
                state = 'closed'
                rem = 0.0
            return {
                'state': state,
                'consecutive_failures': self._failures,
                'failure_threshold': self.failure_threshold,
                'open_remaining_seconds': rem,
                'last_reason': self._last_reason,
            }


_MATCH_CONTROL_CHAR_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]')
_MATCH_SIZE_INT_RE = re.compile(r'[+-]?\d+')


def _shallow_copy_match_result(value: dict) -> dict:
    """轻量复制匹配响应容器（顶层 dict、matches 项字典、tokens 与 grouped_matches 列表），避免双重 copy.deepcopy。"""
    out = dict(value)
    matches = value.get('matches')
    if isinstance(matches, list):
        out['matches'] = [dict(m) if isinstance(m, dict) else m for m in matches]
    tokens = value.get('tokens')
    if isinstance(tokens, list):
        out['tokens'] = list(tokens)
    grouped = value.get('grouped_matches')
    if isinstance(grouped, dict):
        out['grouped_matches'] = {
            k: ({**v, 'items': list(v['items'])} if isinstance(v, dict) and isinstance(v.get('items'), list) else v)
            for k, v in grouped.items()
        }
    return out


class _MatchQueryCache:
    """按索引修订号、终点与 TTL 隔离的线程安全 LRU 查询缓存（仅缓存成功结果，绝不缓存异常）。"""

    def __init__(self, *, max_entries: int = 4096, ttl_seconds: float = 120.0) -> None:
        self.max_entries = max(64, int(max_entries))
        self.ttl_seconds = max(0.0, float(ttl_seconds))
        self._lock = threading.Lock()
        self._store: OrderedDict[tuple, tuple[float, dict]] = OrderedDict()

    def get(self, key: tuple) -> dict | None:
        if self.ttl_seconds <= 0.0:
            return None
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            exp, value = entry
            if now >= exp:
                self._store.pop(key, None)
                return None
            self._store.move_to_end(key)
        return _shallow_copy_match_result(value)

    def has(self, key: tuple) -> bool:
        if self.ttl_seconds <= 0.0:
            return False
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return False
            if now >= entry[0]:
                self._store.pop(key, None)
                return False
            return True

    def put(
        self,
        key: tuple,
        value: dict,
        *,
        ttl_seconds: float | None = None,
        snapshot_owned: bool = False,
    ) -> None:
        eff_ttl = self.ttl_seconds if ttl_seconds is None else max(0.0, float(ttl_seconds))
        if eff_ttl <= 0.0:
            return
        stored = value if snapshot_owned else _shallow_copy_match_result(value)
        exp = time.monotonic() + eff_ttl
        with self._lock:
            self._store[key] = (exp, stored)
            self._store.move_to_end(key)
            while len(self._store) > self.max_entries:
                self._store.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()


def valid_es_index_name(index) -> bool:
    """ES 索引名严格白名单：须以小写字母或数字开头，后续允许 `a-z0-9._-`（总长 1~255），禁止 `_`/`-`/`.` 开头及任何路径、查询、片段字符。"""
    return isinstance(index, str) and re.fullmatch(r'[a-z0-9][a-z0-9._-]{0,254}', index) is not None


class BusinessEsReader:
    """独立的只读业务检索入口。无地址时不加载样本、测试快照或数据库。"""

    def __init__(self, settings, *, remote):
        endpoint = str(settings.get('BUSINESS_ES_BASE_URL') or '').strip() if remote else ''
        index = str(settings.get('BUSINESS_ES_INDEX') or '').strip() if remote else ''
        self.business_disabled = not (endpoint and index)
        self.es_index = index if not self.business_disabled else ''
        self.es_base_url = endpoint if not self.business_disabled else ''
        self._reader = None
        if not self.business_disabled:
            if not valid_es_index_name(index):
                raise ValueError('BUSINESS_ES_INDEX_INVALID')
            # 不接管理入口，不复用其他地址的凭据。无同步目录、无本地快照、无数据库预热。
            self._reader = EsFuzzyService(
                es_base_url=endpoint, es_index=index, es_api_key=settings.get('BUSINESS_ES_API_KEY'),
                es_timeout=int(settings.get('BUSINESS_ES_TIMEOUT_SECONDS') or settings.get('ES_TIMEOUT_SECONDS') or 10),
                ca_file=settings.get('BUSINESS_ES_CA_FILE') or settings.get('HTTP_CA_FILE'),
                use_env_credentials=False, auto_start_scheduler=False, source_mode='file_schedule',
            )

    def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=True):
        if self._reader is None:
            return {'driver': 'raw', 'matches': []}
        types = _business_request_types(payload)
        if not types:
            raise MatchInputError('BUSINESS_ES_TYPE_REQUIRED')
        return self._reader.fuzzy_match_cached(
            {**payload, 'entity_types': list(types)}, respect_circuit_breaker=True,
        )

    def fuzzy_match(self, payload):
        return self.fuzzy_match_cached(payload)

    def lookup_best_entity(self, raw_mention, preferred_types, *, warnings=None):
        if self._reader is None or not _business_request_types({'entity_types': preferred_types}):
            return None
        return self._reader.lookup_best_entity(raw_mention, preferred_types, warnings=warnings)

    def resolve_corpus_entities(self, domain, message, engine_out, **options):
        if self._reader is None:
            return {'driver': 'raw', 'es_index': '', 'count': 0, 'counts_by_type': {},
                    'slots': {}, 'items': [], 'bond_lookup': {}, 'risk_flags': [], 'es_warnings': [], 'elapsed_ms': 0.0}
        return self._reader.resolve_corpus_entities(domain, message, engine_out, **options)

    def close(self):
        if self._reader is not None:
            self._reader.close()


def business_es_override(settings, *, tester=False):
    """显式生产主数据源继续使用原服务。测试仅从明确选定的只读源取数。"""
    mode = str(settings.get('BUSINESS_ES_MODE') or '').strip().lower()
    if not mode:
        if settings.get('BUSINESS_ES_BASE_URL'):
            mode = 'remote'
        elif settings.get('MASTER_DATA_SOURCE_MODE') == 'db_direct':
            mode = 'configured'
        else:
            mode = 'raw' if tester else 'configured'
    if mode not in ('configured', 'raw', 'remote'):
        raise ValueError('BUSINESS_ES_MODE_INVALID')
    return None if mode == 'configured' else BusinessEsReader(settings, remote=mode == 'remote')
