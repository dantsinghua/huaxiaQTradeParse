"""EsFuzzyService 初始化、本地倒排索引、远端 ES HTTP/Mapping 管理与快照持久化 Mixin。"""
from __future__ import annotations

import base64
from collections import defaultdict
import copy
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request

from huaxia.entity_resolution import normalize_entity_code, normalize_entity_name
from huaxia.es_sync_fuzzy import INSTITUTION_GENEALOGY_ALIASES, decompose_institution_name
from huaxia.fuzzy_errors import EsResponseError
from huaxia.fuzzy_http import SearchHandler, ThreadResourceCache
from huaxia.master_db_source import MasterDataDbSource, normalize_source_mode
from .constants import ENABLED_ENTITY_TYPES, LARGE_SYNC_STREAM_THRESHOLD_BYTES, _LOCAL_FULL_SCAN_LIMIT
from .features import _phonetic_brand_key, normalize_cn_serials_in_text, normalize_tenors_in_core_text
from .scoring import _local_name_chars
from .sync_parser import discover_sync_txt_files
from .tokenizer import extract_entity_triplet
from .transport import (
    EsCircuitBreaker,
    NoRedirectHandler,
    _MatchQueryCache,
    _read_http_error_text,
    _track_index_writes,
    _url_origin_tuple,
    inspect_remote_mapping_compatibility,
    is_mapping_type_conflict_text,
    parse_sync_schedule,
    valid_es_index_name,
    validate_es_sync_dir,
    validate_outbound_http_url,
)


class EsFuzzyIndexMixin:
    """初始化、本地倒排索引、远端 ES HTTP/Mapping 管理与快照持久化 Mixin。"""

    def __init__(
        self,
        *,
        es_base_url: str | None = None,
        es_index: str = 'huaxia_entity_master',
        es_api_key: str | None = None,
        es_timeout: int = 10,
        sync_dir: Path | None = None,
        sync_schedule: str | None = None,
        require_ok_file: bool = False,
        auto_start_scheduler: bool = False,
        storage_path: Path | None = None,
        ca_file: str | None = None,
        index_schema_path: Path | None = None,
        source_mode: str | None = None,
        db_source: MasterDataDbSource | None = None,
        preserve_existing: bool | None = None,
        use_env_credentials: bool = True,
        query_cache_ttl: float | None = None,
        cb_failure_threshold: int | None = None,
        cb_open_seconds: float | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._http_lock = threading.Lock()
        self._sync_io_lock = threading.Lock()
        self._db_config_epoch = 0
        self._db_publish_lock = threading.Lock()
        self._db_refresh_lock = threading.Lock()
        self._db_refresh_state_lock = threading.Lock()
        self._db_refresh_in_progress: bool = False
        self._db_bg_retry_after: float = 0.0
        self._last_db_refresh_started_ns: int = 0
        # fuzzy_match_cached → fuzzy_match 的线程内旗标（如：缓存前已做过 db_direct 刷新，fuzzy_match 不再重复刷新）
        self._match_tls = threading.local()
        clean_es_url = validate_outbound_http_url(es_base_url, allow_empty=True).rstrip('/')
        self.es_base_url = clean_es_url
        raw_index = 'huaxia_entity_master' if es_index in (None, '') else es_index
        if not isinstance(raw_index, str):
            raise ValueError('ES_INDEX_INVALID')
        clean_index = raw_index.strip()
        if not valid_es_index_name(clean_index):
            raise ValueError('ES_INDEX_INVALID')
        self.es_index = clean_index
        raw_es_key = (es_api_key or '').strip()
        if not raw_es_key and use_env_credentials:
            es_user = (os.environ.get('ES_USERNAME') or os.environ.get('ES_USER') or '').strip()
            es_pwd = os.environ.get('ES_PASSWORD') or ''
            if es_user:
                b64_cred = base64.b64encode(f'{es_user}:{es_pwd}'.encode('utf-8')).decode('ascii')
                raw_es_key = f'Basic {b64_cred}'
        self.es_api_key = raw_es_key
        self.es_timeout = max(2, int(es_timeout or 10))
        self.sync_dir = validate_es_sync_dir(sync_dir) if sync_dir is not None else None
        self.require_ok_file = bool(require_ok_file)
        if preserve_existing is None:
            raw_pe = (os.environ.get('ES_PRESERVE_EXISTING') or '').strip().lower()
            self.preserve_existing = raw_pe in ('1', 'true', 'yes', 'on')
        else:
            self.preserve_existing = bool(preserve_existing)
        self._schedule_cfg = parse_sync_schedule(sync_schedule)
        self._auto_start_scheduler = bool(auto_start_scheduler)
        self.storage_path = storage_path
        self.ca_file = (ca_file or '').strip() or None
        self._es_ssl_context = None
        self._ssl_lock = threading.Lock()
        self.index_schema_path = index_schema_path
        self.source_mode = normalize_source_mode(source_mode or 'file_schedule')
        if db_source is None:
            db_source = MasterDataDbSource.from_env() if use_env_credentials else MasterDataDbSource()
        self.db_source = db_source
        self._last_db_direct_refresh_ts: float = 0.0
        self._local_tls = threading.local()
        self._search_handlers: set[SearchHandler] = set()
        eff_cache_ttl = (
            float(query_cache_ttl)
            if query_cache_ttl is not None
            else float(os.environ.get('ES_QUERY_CACHE_TTL_SECONDS') or 120.0)
        )
        self._query_cache = _MatchQueryCache(max_entries=4096, ttl_seconds=eff_cache_ttl)
        self.query_cache_enabled = False
        eff_cb_thresh = (
            int(cb_failure_threshold)
            if cb_failure_threshold is not None
            else int(os.environ.get('ES_CB_FAILURE_THRESHOLD') or 3)
        )
        eff_cb_open = (
            float(cb_open_seconds)
            if cb_open_seconds is not None
            else float(os.environ.get('ES_CB_OPEN_SECONDS') or 20.0)
        )
        self.circuit_breaker = EsCircuitBreaker(
            failure_threshold=eff_cb_thresh,
            open_seconds=eff_cb_open,
        )

        # 本地内存索引：entity_type -> {entity_id: doc} + O(1)/倒排加速结构；远端超大文件流式同步时仅保留远端计数与抽样预览（内存 < 100MB）
        self._docs: dict[str, dict[str, dict]] = {t: {} for t in ENABLED_ENTITY_TYPES}
        self._inv: dict[str, dict] = {t: self._empty_inverted_index() for t in ENABLED_ENTITY_TYPES}
        self._remote_counts: dict[str, int] = {t: 0 for t in ENABLED_ENTITY_TYPES}
        self._remote_previews: dict[str, list[dict]] = {t: [] for t in ENABLED_ENTITY_TYPES}
        self._sync_history: dict[str, dict] = {}
        self._last_remote_sync_status: dict = {}
        self._last_db_remote_digest: str | None = None
        self._index_writers = 0
        self._index_revision = 0
        self._last_dir_fingerprint: dict[str, tuple] = {}
        self._last_daily_slot: tuple[int, int, int, int, int] | None = None
        self._executed_daily_slots: set[tuple[int, int, int, int, int]] = set()
        self._last_auto_sync_at: str = ''
        self._last_auto_sync_status: str = ''
        self._last_auto_sync_detail: str = ''
        self._sched_wake = threading.Event()
        self._sched_stop = False
        self._sched_thread: threading.Thread | None = None

        if self.storage_path and self.storage_path.is_file():
            self._load_local_snapshot()
        total_known = sum(len(v) for v in self._docs.values()) + sum(self._remote_counts.values())
        if total_known == 0 and self.source_mode in ('db_schedule', 'db_direct') and self.db_source.is_configured():
            try:
                self.sync_from_database(push_remote=bool(self.es_base_url), force_refresh=True)
                total_known = sum(len(v) for v in self._docs.values())
            except Exception:
                pass
        if total_known == 0 and self.sync_dir and self.sync_dir.is_dir():
            try:
                discovered_init = discover_sync_txt_files(self.sync_dir, require_ok_file=self.require_ok_file)
                init_bytes = sum(p.stat().st_size for p in discovered_init.values()) if discovered_init else 0
                # 超大生产主数据目录（>8MB，如行内 241MB/380万行）不在构造函数与 check-config 中同步阻塞，避免拖慢 /healthz 启动探针
                if 0 < init_bytes <= LARGE_SYNC_STREAM_THRESHOLD_BYTES:
                    self.sync_from_directory(
                        self.sync_dir,
                        push_remote=bool(self.es_base_url),
                        require_ok_file=self.require_ok_file,
                    )
            except Exception:
                pass
        if self._auto_start_scheduler and self._schedule_cfg.get('enabled'):
            self.start_auto_sync_scheduler()

    @staticmethod
    def _empty_inverted_index() -> dict:
        return {
            'doc_list': [],
            'exact_name': defaultdict(list),
            'exact_code': defaultdict(list),
            'code_4gram': defaultdict(list),
            'char_gram': defaultdict(list),
            'by_pk': {},
        }

    @staticmethod
    def _iter_doc_name_alias_pairs(doc: dict, etype: str) -> list[tuple[str, str]]:
        full_name, short_name, _ = extract_entity_triplet(doc, etype)
        pairs: list[tuple[str, str]] = []
        if full_name:
            pairs.append(('name', full_name))
        seen_aliases: set[str] = set()
        for raw_al in [short_name, *(doc.get('aliases') or [])]:
            if isinstance(raw_al, str):
                al = raw_al.strip()
                if al and al not in seen_aliases:
                    seen_aliases.add(al)
                    pairs.append(('alias', al))
        return pairs

    def _build_inverted_index(self, docs_map: dict[str, dict], etype: str, *, has_remote_es: bool) -> dict:
        inv = self._empty_inverted_index()
        doc_list = list(docs_map.values())
        inv['doc_list'] = doc_list
        exact_name = inv['exact_name']
        exact_code = inv['exact_code']
        code_4gram = inv['code_4gram']
        char_gram = inv['char_gram']
        by_pk = inv['by_pk']

        for idx, doc in enumerate(doc_list):
            _, _, code = extract_entity_triplet(doc, etype)
            dpk = str(doc.get('primary_key') or (doc.get('metadata') or {}).get('primary_key') or doc.get('code') or code or '').strip()
            if dpk and dpk not in by_pk:
                by_pk[dpk] = idx
            grams_seen: set[str] = set()
            pairs = self._iter_doc_name_alias_pairs(doc, etype)
            if len(doc_list) <= _LOCAL_FULL_SCAN_LIMIT and not has_remote_es:
                inv.setdefault('local_fields', []).append(tuple(
                    (kind, val, _local_name_chars(val, etype)) for kind, val in pairs
                ))
            for kind, val in pairs:
                n_val = normalize_entity_name(val)
                if not n_val:
                    continue
                exact_name[n_val].append((idx, kind, val))
                # 同时对原始归一串、中文期次转阿拉伯数字串与期限归一串建 1/2-gram 倒排（如“三号”同步索引“3号”，“一年”同步索引“1年”）
                n_ser = normalize_entity_name(normalize_tenors_in_core_text(normalize_cn_serials_in_text(val)))
                gram_sources = list(dict.fromkeys([n_val, n_ser]))
                if etype in ('plan', 'product'):
                    gram_sources.append(_phonetic_brand_key(n_ser))
                if etype == 'institution':
                    di = decompose_institution_name(val)
                    for g_key, (g_stem, g_lic, _) in INSTITUTION_GENEALOGY_ALIASES.items():
                        if di['stem'] == g_stem and (not g_lic or not di['license'] or g_lic == di['license']):
                            gram_sources.append(g_key)
                for gram_src in dict.fromkeys(gram_sources):
                    vlen = len(gram_src)
                    if vlen >= 2:
                        for off in range(vlen - 1):
                            grams_seen.add(gram_src[off : off + 2])
                    for ch in set(gram_src):
                        grams_seen.add(ch)
            for g in grams_seen:
                char_gram[g].append(idx)

            if code:
                n_code = normalize_entity_code(code).casefold()
                if n_code:
                    exact_code[n_code].append((idx, 'code', code))
                    if len(n_code) >= 4:
                        c_grams = {n_code[off : off + 4] for off in range(len(n_code) - 3)}
                        for cg in c_grams:
                            code_4gram[cg].append(idx)
        return inv

    def _rebuild_inverted_index(self, etype: str) -> None:
        self._inv[etype] = self._build_inverted_index(
            self._docs[etype], etype, has_remote_es=bool(self.es_base_url)
        )

    def _snapshot_remote_config(self) -> tuple[str, str, str, int]:
        with self._lock:
            return self.es_base_url, self.es_index, self.es_api_key, self._index_revision

    def _opener(self, base_url: str | None = None):
        eff_url = base_url if base_url is not None else self.es_base_url
        use_https = eff_url.lower().startswith('https://')
        origin = _url_origin_tuple(eff_url)
        http_lock = self.__dict__.setdefault('_http_lock', threading.Lock())
        cache = getattr(self._local_tls, 'handlers', None)
        if cache is None:
            cache = ThreadResourceCache(http_lock, self._search_handlers, 1)
            self._local_tls.handlers = cache
        if cache.get(origin) is not None:
            return self._local_tls.opener
        cache.clear()
        if use_https:
            with self._ssl_lock:
                if self._es_ssl_context is None:
                    self._es_ssl_context = ssl.create_default_context(cafile=self.ca_file)
        sh = SearchHandler(self._es_ssl_context if use_https else None)
        op = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirectHandler(), sh)
        self._local_tls.opener = op
        with http_lock:
            self._search_handlers.add(sh)
        cache.put(origin, sh)
        return op

    def close(self) -> None:
        """关闭本服务在各线程持有的 ES HTTP Keep-Alive 连接。"""
        http_lock = getattr(self, '_http_lock', None) or self._lock
        with http_lock:
            handlers = list(self._search_handlers)
            self._search_handlers.clear()
        self._local_tls.opener = None
        self._local_tls.handlers = None
        for h in handlers:
            try:
                h.close()
            except Exception:
                pass

    def _es_headers(self, content_type: str | None = None, *, api_key: str | None = None) -> dict[str, str]:
        hdrs: dict[str, str] = {'Accept': 'application/json'}
        if content_type:
            hdrs['Content-Type'] = content_type
        key = self.es_api_key if api_key is None else api_key
        if key:
            low = key.lower()
            if low.startswith(('apikey ', 'bearer ', 'basic ')):
                hdrs['Authorization'] = key
            else:
                hdrs['Authorization'] = f'ApiKey {key}'
        return hdrs

    def _es_request(self, path: str, body: bytes | dict | None = None, method: str | None = None, content_type: str = 'application/json') -> dict:
        es_base_url, _, es_api_key, _ = self._snapshot_remote_config()
        if not es_base_url:
            raise RuntimeError('ES_BASE_URL_EMPTY')
        data = None
        if isinstance(body, bytes):
            data = body
        elif body is not None:
            data = json.dumps(body, ensure_ascii=False).encode('utf-8')
        eff_method = method or ('POST' if data is not None else 'GET')
        req = urllib.request.Request(
            f'{es_base_url}{path}',
            data=data,
            headers=self._es_headers(content_type if data is not None else None, api_key=es_api_key),
            method=eff_method,
        )
        timeout = self.es_timeout
        if path == '/_msearch':
            timeout = getattr(self._local_tls, 'search_timeout', timeout)
            req.search_budget = getattr(self._local_tls, 'search_budget', None)
        try:
            opener = self._opener(es_base_url)
        except TypeError:
            opener = self._opener()
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                return json.loads(raw.decode('utf-8')) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                if path == '/_msearch':
                    raise EsResponseError('ES_INVALID_RESPONSE') from exc
                raise

    def _load_target_index_schema(self) -> dict:
        if self.index_schema_path and self.index_schema_path.is_file():
            return json.loads(self.index_schema_path.read_text(encoding='utf-8'))
        return self._default_index_mapping()

    def _ensure_remote_index_raw(self) -> str:
        req = urllib.request.Request(
            f'{self.es_base_url}/{self.es_index}',
            headers=self._es_headers(),
            method='HEAD',
        )
        try:
            with self._opener().open(req, timeout=self.es_timeout) as resp:
                if resp.status == 200:
                    return 'exists'
        except urllib.error.HTTPError as he:
            if he.code != 404:
                raise
        schema = self._load_target_index_schema()
        self._es_request(f'/{self.es_index}', body=schema, method='PUT')
        return 'created'

    def _additive_mapping_key(self) -> tuple[str, str]:
        return (self.es_base_url, self.es_index)

    def _mark_additive_mapping_done(self) -> None:
        with self._lock:
            self.__dict__.setdefault('_additive_mapping_done', set()).add(self._additive_mapping_key())

    def _additive_mapping_is_done(self) -> bool:
        with self._lock:
            return self._additive_mapping_key() in self.__dict__.get('_additive_mapping_done', set())

    def _raise_mapping_conflict(self, detail: str) -> None:
        err = EsResponseError('ES_HTTP_ERROR', 400)
        err.mapping_conflict = True
        err.conflict_detail = detail
        raise err

    def _put_additive_mapping(self) -> dict:
        schema = self._load_target_index_schema()
        mappings = schema.get('mappings') if isinstance(schema, dict) else None
        props = mappings.get('properties') if isinstance(mappings, dict) else None
        if not isinstance(props, dict) or not props:
            return {'ok': True, 'index_status': 'exists', 'mapping_status': 'noop', 'es_index': self.es_index}
        try:
            self._es_request(f'/{self.es_index}/_mapping', body={'properties': props}, method='PUT')
            return {'ok': True, 'index_status': 'exists', 'mapping_status': 'updated_additive', 'es_index': self.es_index}
        except urllib.error.HTTPError as he:
            if he.code != 400:
                raise
            err_text = _read_http_error_text(he)
            if is_mapping_type_conflict_text(err_text):
                self._raise_mapping_conflict(err_text[:240])
            # HTTP 400 非显式类型冲突（如老索引缺少自定义 analyzer）时，必须通过 GET /<index>/_mapping 核验字段类型，
            # 绝不盲目把任意 HTTP 400 标记为兼容。
            try:
                remote_mapping = self._es_request(f'/{self.es_index}/_mapping', method='GET')
            except Exception as get_exc:
                self._raise_mapping_conflict(f'mapping_verify_failed:{type(get_exc).__name__}')
            check = inspect_remote_mapping_compatibility(remote_mapping, props)
            if check['conflict']:
                self._raise_mapping_conflict(check['conflict_detail'])
            if check['compatible']:
                return {
                    'ok': True,
                    'index_status': 'exists',
                    'mapping_status': 'kept_existing_compatible',
                    'es_index': self.es_index,
                    'http_status': 400,
                }
            missing_safe = check.get('missing_safe_props') or {}
            if missing_safe:
                try:
                    self._es_request(f'/{self.es_index}/_mapping', body={'properties': missing_safe}, method='PUT')
                    return {
                        'ok': True,
                        'index_status': 'exists',
                        'mapping_status': 'updated_additive',
                        'es_index': self.es_index,
                    }
                except urllib.error.HTTPError as he2:
                    err2 = _read_http_error_text(he2)
                    self._raise_mapping_conflict(err2[:240] or f'missing_fields_put_http_{he2.code}')
                except Exception as put_exc:
                    self._raise_mapping_conflict(f'missing_fields_put_failed:{type(put_exc).__name__}')
            self._raise_mapping_conflict('missing_required_fields:' + ','.join(check.get('missing_required') or ()))

    def _ensure_additive_mapping_once(self) -> None:
        """既有索引（多为老版本 dynamic:strict）写入前，每个 (base_url, index) 只做一次增量补映射。

        仅保留无 manage 权限时告警一次、继续写入的兼容行为。其他错误保留给调用方，
        下一次写入重新尝试补映射。
        """
        if self._additive_mapping_is_done():
            return
        try:
            res = self._put_additive_mapping()
        except urllib.error.HTTPError as he:
            if he.code != 403:
                raise
            he.close()
            logging.getLogger('huaxia.es_sync_fuzzy').warning('es_mapping_additive_skipped index=%s http_status=%s', self.es_index, he.code)
            self._mark_additive_mapping_done()
            return
        logging.getLogger('huaxia.es_sync_fuzzy').info('es_mapping_additive index=%s status=%s', self.es_index, res.get('mapping_status'))
        self._mark_additive_mapping_done()

    def ensure_remote_index(self) -> str:
        """确保远端索引可写：不存在则按完整 schema 创建；已存在则（每个 base_url+index 一次）增量补映射。"""
        state = self._ensure_remote_index_raw()
        if state == 'created':
            self._mark_additive_mapping_done()
        else:
            self._ensure_additive_mapping_once()
        return state

    def ensure_remote_mapping_additive(self) -> dict:
        """无损初始化或增量演进远端 ES 索引：
        - 索引不存在：PUT 创建完整 settings + mappings；
        - 索引已存在：绝不删除或重建索引，仅通过 PUT /<index>/_mapping 增量补齐新增字段定义，100% 保留已有 ES 数据；
        - 若发生真实字段类型冲突或必需字段缺失，抛出 EsResponseError，绝不把任意 HTTP 400 误标为兼容。
        """
        idx_state = self._ensure_remote_index_raw()
        if idx_state == 'created':
            self._mark_additive_mapping_done()
            return {'ok': True, 'index_status': 'created', 'mapping_status': 'created_with_index', 'es_index': self.es_index}
        res = self._put_additive_mapping()
        self._mark_additive_mapping_done()
        return res

    def remote_document_count(self) -> int:
        resp = self._es_request(f'/{self.es_index}/_count', method='GET')
        return int(resp.get('count') or 0)

    @staticmethod
    def _default_index_mapping() -> dict:
        return {
            'settings': {
                'index': {
                    'number_of_shards': 1,
                    'number_of_replicas': 0,
                    'analysis': {
                        'tokenizer': {
                            'hx_gram_tok': {
                                'type': 'ngram',
                                'min_gram': 1,
                                'max_gram': 2,
                                'token_chars': ['letter', 'digit'],
                            }
                        },
                        'analyzer': {
                            'hx_name': {'type': 'custom', 'tokenizer': 'keyword', 'filter': ['lowercase']},
                            'hx_gram': {'type': 'custom', 'tokenizer': 'hx_gram_tok', 'filter': ['lowercase']},
                        },
                    },
                }
            },
            'mappings': {
                'dynamic': 'strict',
                'properties': {
                    'entity_id': {'type': 'keyword'},
                    'primary_key': {'type': 'keyword'},
                    'business_id': {'type': 'keyword'},
                    'entity_type': {'type': 'keyword'},
                    'name': {
                        'type': 'text',
                        'analyzer': 'hx_name',
                        'fields': {
                            'keyword': {'type': 'keyword', 'ignore_above': 512},
                            'gram': {'type': 'text', 'analyzer': 'hx_gram'},
                        },
                    },
                    'short_name': {'type': 'keyword', 'ignore_above': 512},
                    'code': {'type': 'keyword', 'ignore_above': 256},
                    'aliases': {
                        'type': 'text',
                        'analyzer': 'hx_name',
                        'fields': {
                            'keyword': {'type': 'keyword', 'ignore_above': 512},
                            'gram': {'type': 'text', 'analyzer': 'hx_gram'},
                        },
                    },
                    'codes': {'type': 'keyword'},
                    'version': {'type': 'integer'},
                    'reviewed': {'type': 'boolean'},
                    'status': {'type': 'keyword'},
                    'active': {'type': 'boolean'},
                    'sync_date': {'type': 'keyword'},
                    'source_file': {'type': 'keyword'},
                    'updated_at': {'type': 'date', 'format': 'strict_date_optional_time||yyyy-MM-dd HH:mm:ss.SSSSSS||yyyy-MM-dd HH:mm:ss'},
                    'metadata': {
                        'dynamic': 'strict',
                        'properties': {
                            'active': {'type': 'boolean'},
                            'primary_key': {'type': 'keyword'},
                            'business_id': {'type': 'keyword'},
                            'institution_id': {'type': 'keyword'},
                            'product_id': {'type': 'keyword'},
                            'account_id': {'type': 'keyword'},
                            'plan_id': {'type': 'keyword'},
                            'institution_code': {'type': 'keyword'},
                            'bond_code': {'type': 'keyword'},
                            'plan_code': {'type': 'keyword'},
                            'account_code': {'type': 'keyword'},
                            'account_number': {'type': 'keyword'},
                            'product_code': {'type': 'keyword'},
                            'trader_code': {'type': 'keyword'},
                            'code': {'type': 'keyword'},
                            'short_name': {'type': 'keyword'},
                        },
                    },
                },
            },
        }

    @_track_index_writes
    def _push_docs_to_remote_es(self, docs: list[dict], delete_ids: list[str] | None = None,
                                *, _for_match: bool = False) -> dict:
        idx_state = self.ensure_remote_index()
        allow_delete = (os.environ.get('ES_ALLOW_DELETE') or '').strip().lower() in ('1', 'true', 'yes', 'on')
        eff_deletes = [] if (self.preserve_existing and not allow_delete) else list(delete_ids or [])
        skipped_deletes = len(delete_ids or []) - len(eff_deletes)
        action_units: list[str] = []
        for did in eff_deletes:
            action_units.append(json.dumps({'delete': {'_index': self.es_index, '_id': did}}, ensure_ascii=False))
        for doc in docs:
            meta_json = json.dumps({'index': {'_index': self.es_index, '_id': doc['entity_id']}}, ensure_ascii=False)
            doc_json = json.dumps(doc, ensure_ascii=False)
            action_units.append(f'{meta_json}\n{doc_json}')
        if not action_units:
            return {
                'index_status': idx_state,
                'bulk_actions': 0,
                'bulk_indexed': 0,
                'bulk_deleted': 0,
                'preserve_existing': self.preserve_existing,
                'skipped_deletes': skipped_deletes,
            }
        # 按每批 1000 个完整动作单元拼装 NDJSON 提交 _bulk 并 refresh（严禁按行数切片劈裂 index 元数据与文档行）
        batch_units = 1000
        for i in range(0, len(action_units), batch_units):
            chunk = ('\n'.join(action_units[i : i + batch_units]) + '\n').encode('utf-8')
            resp = self._es_request('/_bulk?refresh=true', body=chunk, method='POST', content_type='application/x-ndjson')
            if _for_match and (not isinstance(resp, dict) or type(resp.get('errors')) is not bool
                               or resp.get('error') is not None):
                raise EsResponseError('ES_INVALID_RESPONSE')
            if resp.get('errors'):
                raise RuntimeError('ELASTICSEARCH_BULK_PARTIAL_ERROR')
        return {
            'index_status': idx_state,
            'bulk_actions': len(action_units),
            'bulk_indexed': len(docs),
            'bulk_deleted': len(eff_deletes),
            'preserve_existing': self.preserve_existing,
            'skipped_deletes': skipped_deletes,
        }

    def _build_local_snapshot_payload(self) -> dict:
        return {
            'updated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            'sync_history': copy.deepcopy(self._sync_history),
            'remote_counts': dict(self._remote_counts),
            'remote_previews': copy.deepcopy(self._remote_previews),
            'last_remote_sync_status': copy.deepcopy(self._last_remote_sync_status),
            'documents': {t: list(dmap.values()) for t, dmap in self._docs.items()},
        }

    def _write_local_snapshot_payload(self, payload: dict) -> None:
        if not self.storage_path:
            return
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.storage_path.with_name(self.storage_path.name + f'.{threading.get_ident()}.tmp')
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
        tmp.replace(self.storage_path)

    def _save_local_snapshot(self) -> None:
        if not self.storage_path:
            return
        with self._lock:
            payload = self._build_local_snapshot_payload()
        self._write_local_snapshot_payload(payload)

    def _load_local_snapshot(self) -> None:
        try:
            data = json.loads(self.storage_path.read_text(encoding='utf-8'))
            self._sync_history = data.get('sync_history') or {}
            rc_in = data.get('remote_counts') or {}
            rp_in = data.get('remote_previews') or {}
            self._last_remote_sync_status = data.get('last_remote_sync_status') or {}
            docs_in = data.get('documents') or {}
            for t in ENABLED_ENTITY_TYPES:
                self._remote_counts[t] = int(rc_in.get(t) or 0)
                self._remote_previews[t] = list(rp_in.get(t) or [])
                self._docs[t] = {d['entity_id']: d for d in (docs_in.get(t) or []) if isinstance(d, dict) and d.get('entity_id')}
                self._rebuild_inverted_index(t)
        except Exception:
            pass
