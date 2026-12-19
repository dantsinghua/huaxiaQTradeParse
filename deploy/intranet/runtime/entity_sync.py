"""Copy the current master-data row of each entity into Elasticsearch.

The source is a table or view with one current row per entity_id. MySQL and
OceanBase MySQL mode share a driver. Dameng and GaussDB (PostgreSQL protocol)
use their own drivers. The index mapping lives in entity_index.json.
"""
import argparse
import importlib
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

for _cand_vendor in (
    Path(__file__).resolve().parents[1] / 'vendor',
    Path(__file__).resolve().parents[3] / 'vendor',
):
    if _cand_vendor.is_dir() and str(_cand_vendor) not in sys.path:
        sys.path.insert(0, str(_cand_vendor))

from huaxia.es_sync_fuzzy import (
    discover_sync_txt_files,
    inspect_remote_mapping_compatibility,
    is_mapping_type_conflict_text,
    parse_es_sync_txt_content,
)
from runtime.es_search import CODE_KEYS, TYPE_LABELS, es_authorization, es_key_from_env
from runtime.feed import ContractError, endpoint, fetch_json, integer, make_opener
from runtime.obs_log import log_error, log_info, log_warn, redact_url, setup_logging


INDEX_PATH = Path(__file__).with_name('entity_index.json')
COLUMNS = (
    'entity_id', 'entity_type', 'name', 'aliases_json', 'codes_json', 'metadata_json',
    'version_no', 'reviewed', 'status', 'active', 'updated_at',
)
PRIMARY_CODE = {
    'institution': 'institution_code',
    'bond': 'bond_code',
    'plan': 'plan_code',
    'account': 'account_code',
    'product': 'product_code',
    'trader': 'trader_code',
}
METADATA_KEYS = {
    'active', 'institution_id', 'product_id', 'account_id', 'plan_id', 'institution_code', 'bond_code',
    'plan_code', 'account_code', 'account_number', 'product_code', 'trader_code', 'code', 'short_name',
    'primary_key', 'business_id',
}
DIALECTS = ('mysql', 'oceanbase', 'dameng', 'gaussdb')
PORTS = {'mysql': 3306, 'oceanbase': 2881, 'dameng': 5236, 'gaussdb': 5432}
IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?')
TIMESTAMP = re.compile(r'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?')


class SyncError(Exception):
    def __init__(self, code):
        super().__init__(code)


def emit(event, **safe):
    print(json.dumps({'event': event, **safe}, ensure_ascii=True), flush=True)


def index_definition():
    body = json.loads(INDEX_PATH.read_text(encoding='utf-8'))
    settings = body['settings']['index']
    if os.environ.get('ES_INDEX_SHARDS', '').strip():
        settings['number_of_shards'] = integer('ES_INDEX_SHARDS', 1, 1, 20)
    if os.environ.get('ES_INDEX_REPLICAS', '').strip():
        settings['number_of_replicas'] = integer('ES_INDEX_REPLICAS', 1, 0, 5)
    return body


def page_sql(dialect, table, resume):
    if dialect not in DIALECTS or not IDENTIFIER.fullmatch(table):
        raise SyncError('SYNC_SOURCE_INVALID')
    columns = ', '.join(COLUMNS)
    if dialect == 'dameng':
        mark, limit = '?', 'FETCH FIRST ? ROWS ONLY'
    else:
        mark, limit = '%s', 'LIMIT %s'
    where = f' WHERE (updated_at > {mark} OR (updated_at = {mark} AND entity_id > {mark}))' if resume else ''
    return f'SELECT {columns} FROM {table}{where} ORDER BY updated_at, entity_id {limit}'


def to_action(row):
    """Return an index action, a delete action, or raise SyncError for a bad row."""
    if not isinstance(row, dict):
        raise SyncError('ROW_INVALID')
    item = {str(key).lower(): value for key, value in row.items()}
    entity_id = _text(item.get('entity_id'), 128)
    entity_type = _text(item.get('entity_type'), 32)
    name = _text(item.get('name'), 512)
    if not entity_id or not name or entity_type not in TYPE_LABELS:
        raise SyncError('ROW_IDENTITY_INVALID')
    version = _whole_number(item.get('version_no'))
    if version is None or version > 2_147_483_647:
        raise SyncError('ROW_VERSION_INVALID')
    aliases = _string_list(item.get('aliases_json'), 'ROW_ALIASES_INVALID')
    codes = _string_list(item.get('codes_json'), 'ROW_CODES_INVALID')
    metadata = _object(item.get('metadata_json'))
    reviewed = _flag(item.get('reviewed'))
    active = _flag(item.get('active'))
    status = _text(item.get('status'), 32)
    if status not in ('active', 'inactive', 'disabled', 'deleted', 'retired'):
        raise SyncError('ROW_STATUS_INVALID')
    updated_at = _timestamp(item.get('updated_at'))
    metadata = {key: metadata[key] for key in METADATA_KEYS if key in metadata}
    if 'active' not in metadata:
        metadata['active'] = active
    primary = PRIMARY_CODE[entity_type]
    if codes and primary not in metadata:
        metadata[primary] = codes[0]
    if codes and 'code' not in metadata:
        metadata['code'] = codes[0]
    for key in CODE_KEYS[entity_type]:
        value = metadata.get(key)
        if isinstance(value, str) and value.strip() and value not in codes:
            codes.append(value)
    document = {
        'entity_id': entity_id,
        'entity_type': entity_type,
        'name': name,
        'short_name': aliases[0] if aliases else '',
        'code': codes[0] if codes else '',
        'aliases': aliases,
        'codes': codes,
        'version': version,
        'reviewed': reviewed,
        'status': status,
        'active': active,
        'updated_at': updated_at,
        'metadata': metadata,
    }
    searchable = reviewed and active and metadata.get('active') is True and status == 'active'
    if not searchable:
        return {'op': 'delete', 'entity_id': entity_id, 'updated_at': updated_at}
    return {'op': 'index', 'entity_id': entity_id, 'updated_at': updated_at, 'document': document}


def bulk_body(index, actions):
    lines = []
    for action in actions:
        if action['op'] == 'delete':
            lines.append(json.dumps({'delete': {'_index': index, '_id': action['entity_id']}}, ensure_ascii=False))
        else:
            lines.append(json.dumps({'index': {'_index': index, '_id': action['entity_id']}}, ensure_ascii=False))
            lines.append(json.dumps(action['document'], ensure_ascii=False))
    return ('\n'.join(lines) + '\n').encode('utf-8') if lines else b''


def load_cursor(path):
    if not path.exists():
        return None
    try:
        value = json.loads(path.read_text(encoding='utf-8'))
        updated_at = value['updated_at']
        entity_id = value['entity_id']
    except (OSError, UnicodeError, ValueError, KeyError, TypeError):
        raise SyncError('SYNC_STATE_INVALID') from None
    if not isinstance(updated_at, str) or not TIMESTAMP.fullmatch(updated_at) or not isinstance(entity_id, str) or not entity_id:
        raise SyncError('SYNC_STATE_INVALID')
    return updated_at, entity_id


def save_cursor(path, updated_at, entity_id):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps({'updated_at': updated_at, 'entity_id': entity_id}, ensure_ascii=False), encoding='utf-8')
    temporary.replace(path)


def _preserve_existing():
    return os.environ.get('ES_PRESERVE_EXISTING', '').strip().lower() in ('1', 'true', 'yes', 'on')


def _allow_deletes():
    value = os.environ.get('ES_ALLOW_DELETE', '').strip().lower()
    return value in ('1', 'true', 'yes', 'on') if value else not _preserve_existing()


def _begin_full_sync(elastic, full):
    # 切别名本身就会隐藏旧数据。即使显式允许逐条删除，保留模式也只能原地更新。
    if full and not _preserve_existing() and _allow_deletes() and getattr(elastic, 'supports_alias_swap', False):
        return elastic.begin_alias_rebuild()
    return None


def _check_full_source(indexed, rejected):
    if rejected:
        raise SyncError('SYNC_REBUILD_REJECTED_ROWS')
    if not indexed:
        raise SyncError('SYNC_REBUILD_EMPTY')


def run_sync(source, elastic, state_path, batch, full):
    started_all = time.monotonic()
    if state_path.exists() and not state_path.is_file():
        raise SyncError('SYNC_STATE_PATH_INVALID')
    try:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=state_path.parent):
            pass
    except OSError:
        raise SyncError('SYNC_STATE_PATH_UNWRITABLE') from None
    cursor = None if full else load_cursor(state_path)
    log_info(
        "SYNC",
        "sync_run_started",
        mode="full" if full else "incremental",
        batch_size=batch,
        state_file=str(state_path),
        resume_cursor=f"{cursor[0]}|{cursor[1]}" if cursor else "START",
    )
    rebuild_plan = _begin_full_sync(elastic, full)
    allow_deletes = _allow_deletes()

    indexed = deleted = rejected = 0
    page_no = 0
    seen_in_staging: set[str] = set()
    try:
        while True:
            page_no += 1
            fetch_started = time.monotonic()
            rows = source.fetch(cursor, batch)
            fetch_ms = (time.monotonic() - fetch_started) * 1000
            if not rows:
                log_info("SYNC", "sync_source_exhausted", page=page_no, db_fetch_ms=fetch_ms)
                break
            actions = []
            progressed = False
            page_rejected = 0
            for row in rows:
                mark = _watermark(row)
                try:
                    action = to_action(row)
                    if action['op'] == 'index' or allow_deletes:
                        actions.append(action)
                except SyncError as row_err:
                    rejected += 1
                    page_rejected += 1
                    raw_eid = row.get('entity_id') if isinstance(row, dict) else None
                    log_warn(
                        "SYNC",
                        "sync_row_rejected",
                        page=page_no,
                        entity_id=str(raw_eid)[:128] if raw_eid is not None else "?",
                        reason=str(row_err),
                    )
                if mark is not None:
                    cursor = mark
                    progressed = True
            if not progressed:
                log_error("SYNC", "sync_page_stuck", page=page_no, rows=len(rows))
                raise SyncError('SYNC_PAGE_STUCK')
            bulk_ms = 0.0
            page_indexed = page_deleted = 0
            if actions:
                bulk_started = time.monotonic()
                if rebuild_plan is not None:
                    staging_index = rebuild_plan[0]
                    staging_actions = []
                    for act in actions:
                        if act['op'] == 'index':
                            staging_actions.append(act)
                            seen_in_staging.add(act['entity_id'])
                        elif act['entity_id'] in seen_in_staging:
                            staging_actions.append(act)
                            seen_in_staging.discard(act['entity_id'])
                    if staging_actions:
                        elastic.bulk_to_index(staging_index, staging_actions)
                    page_indexed = sum(item['op'] == 'index' for item in staging_actions)
                    page_deleted = sum(item['op'] == 'delete' for item in staging_actions)
                else:
                    elastic.bulk(actions)
                    page_indexed = sum(item['op'] == 'index' for item in actions)
                    page_deleted = sum(item['op'] == 'delete' for item in actions)
                bulk_ms = (time.monotonic() - bulk_started) * 1000
                indexed += page_indexed
                deleted += page_deleted
            if rebuild_plan is None:
                save_cursor(state_path, cursor[0], cursor[1])
            log_info(
                "SYNC",
                "sync_page_committed",
                page=page_no,
                fetched=len(rows),
                indexed=page_indexed,
                deleted=page_deleted,
                rejected=page_rejected,
                cursor=f"{cursor[0]}|{cursor[1]}",
                db_fetch_ms=fetch_ms,
                es_bulk_ms=bulk_ms,
            )
            if len(rows) < batch:
                break

        swap_meta = None
        if rebuild_plan is not None:
            _check_full_source(len(seen_in_staging), rejected)
            # 提交请求可能已生效，即使回执丢失也不能再删除这个索引。
            staging, previous = rebuild_plan
            rebuild_plan = None
            swap_meta = elastic.commit_alias_rebuild(staging, previous)
            if cursor is not None:
                save_cursor(state_path, cursor[0], cursor[1])
    except Exception:
        if rebuild_plan is not None:
            elastic.abort_alias_rebuild(rebuild_plan[0])
        raise

    log_info(
        "SYNC",
        "sync_run_finished",
        pages=page_no,
        total_indexed=indexed,
        total_deleted=deleted,
        total_rejected=rejected,
        final_cursor=f"{cursor[0]}|{cursor[1]}" if cursor else None,
        elapsed_ms=(time.monotonic() - started_all) * 1000,
    )
    out = {
        'indexed': indexed,
        'deleted': deleted,
        'rejected': rejected,
        'cursor': None if cursor is None else {'updated_at': cursor[0], 'entity_id': cursor[1]},
    }
    if swap_meta is not None:
        out['alias_swapped'] = True
        out['physical_index'] = swap_meta['physical_index']
        out['removed_indices'] = swap_meta['removed_indices']
    return out


class ElasticIndex:
    supports_alias_swap = True

    def __init__(self, opener, base, index, key, timeout):
        self.opener = opener
        self.base = base.rstrip('/')
        self.index = index
        self.key = key
        self.timeout = timeout
        # 每个实例只做一次「既有索引增量补映射」探测，避免每批 bulk 都多打 HEAD / PUT _mapping
        self._additive_mapping_checked = False

    def _headers(self, content_type=None):
        headers = {}
        if content_type:
            headers['Content-Type'] = content_type
        if self.key:
            headers['Authorization'] = es_authorization(self.key)
        return headers

    def _open(self, url, data=None, method=None, content_type=None):
        request = urllib.request.Request(url, data=data, headers=self._headers(content_type), method=method)
        try:
            return fetch_json(self.opener, request, self.timeout)
        except ContractError:
            raise SyncError('ELASTICSEARCH_RESPONSE_INVALID') from None
        except urllib.error.HTTPError as error:
            body_text = ''
            try:
                raw = error.read(4096)
                body_text = raw.decode('utf-8', 'replace').strip() if raw else ''
            except Exception:
                body_text = ''
            finally:
                try:
                    error.close()
                except Exception:
                    pass
            code = error.code if isinstance(error.code, int) and 100 <= error.code <= 599 else 0
            err = SyncError('ELASTICSEARCH_HTTP_' + str(code) if code else 'ELASTICSEARCH_UNAVAILABLE')
            err.http_body = body_text
            raise err from None
        except (urllib.error.URLError, OSError, TimeoutError):
            raise SyncError('ELASTICSEARCH_UNAVAILABLE') from None

    def exists(self):
        request = urllib.request.Request(self.base + '/' + self.index, headers=self._headers(), method='HEAD')
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                return response.status == 200
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return False
            raise SyncError('ELASTICSEARCH_HTTP_' + str(error.code)) from None
        except (urllib.error.URLError, OSError, TimeoutError):
            raise SyncError('ELASTICSEARCH_UNAVAILABLE') from None

    def inspect_target(self):
        """区分目标名称是别名 ('alias', [backing...])、历史具体物理索引 ('concrete_index', [index]) 还是尚未创建 ('missing', [])。"""
        request = urllib.request.Request(self.base + '/_alias/' + self.index, headers=self._headers(), method='GET')
        try:
            resp = fetch_json(self.opener, request, self.timeout)
            if isinstance(resp, dict) and resp:
                backing = [
                    idx_name
                    for idx_name, meta in resp.items()
                    if isinstance(meta, dict) and self.index in (meta.get('aliases') or {})
                ]
                if backing:
                    return 'alias', sorted(backing)
                if self.index in resp:
                    return 'concrete_index', [self.index]
        except ContractError:
            raise SyncError('ELASTICSEARCH_RESPONSE_INVALID') from None
        except urllib.error.HTTPError as error:
            if error.code != 404:
                code = error.code if isinstance(error.code, int) and 100 <= error.code <= 599 else 0
                raise SyncError('ELASTICSEARCH_HTTP_' + str(code) if code else 'ELASTICSEARCH_UNAVAILABLE') from None
        except (urllib.error.URLError, OSError, TimeoutError):
            raise SyncError('ELASTICSEARCH_UNAVAILABLE') from None

        if self.exists():
            return 'concrete_index', [self.index]
        return 'missing', []

    def _make_physical_index_name(self, exclude=()):
        ts = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')
        base_name = f'{self.index.lower()}_{ts}'
        candidate = base_name
        seq = 1
        while candidate in exclude:
            seq += 1
            candidate = f'{base_name}_{seq}'
        return candidate

    def ensure_mapping_additive(self):
        definition = index_definition()
        props = (definition.get('mappings') or {}).get('properties') if isinstance(definition, dict) else None
        if not isinstance(props, dict) or not props:
            return 'noop'
        try:
            self._open(
                self.base + '/' + self.index + '/_mapping',
                json.dumps({'properties': props}, ensure_ascii=False).encode('utf-8'),
                'PUT',
                'application/json',
            )
            return 'updated_additive'
        except SyncError as exc:
            if str(exc) != 'ELASTICSEARCH_HTTP_400':
                raise
            if is_mapping_type_conflict_text(getattr(exc, 'http_body', '')):
                raise SyncError('ELASTICSEARCH_MAPPING_CONFLICT') from None
            try:
                remote_mapping = self._open(self.base + '/' + self.index + '/_mapping', method='GET')
            except SyncError:
                raise SyncError('ELASTICSEARCH_MAPPING_CONFLICT') from None
            check = inspect_remote_mapping_compatibility(remote_mapping, props)
            if check['conflict']:
                raise SyncError('ELASTICSEARCH_MAPPING_CONFLICT') from None
            if check['compatible']:
                return 'kept_existing_compatible'
            missing_safe = check.get('missing_safe_props') or {}
            if missing_safe:
                try:
                    self._open(
                        self.base + '/' + self.index + '/_mapping',
                        json.dumps({'properties': missing_safe}, ensure_ascii=False).encode('utf-8'),
                        'PUT',
                        'application/json',
                    )
                    return 'updated_additive'
                except SyncError:
                    raise SyncError('ELASTICSEARCH_MAPPING_CONFLICT') from None
            raise SyncError('ELASTICSEARCH_MAPPING_CONFLICT') from None

    def _ensure_mapping_additive_tolerant(self):
        """增量补映射；无 manage 权限等非冲突失败告警不阻断，但真实字段类型冲突（ELASTICSEARCH_MAPPING_CONFLICT）绝不掩盖。"""
        try:
            return self.ensure_mapping_additive()
        except SyncError as exc:
            if str(exc) != 'ELASTICSEARCH_HTTP_403':
                raise
            log_warn("ES", "es_mapping_additive_skipped", index=self.index, reason=str(exc))
            return 'skipped'

    def ensure_existing_mapping_once(self):
        """原地写入既有索引前（每实例一次）：索引已存在则增量补齐新字段映射。"""
        if self._additive_mapping_checked:
            return
        try:
            exists = self.exists()
        except SyncError as exc:
            if str(exc) != 'ELASTICSEARCH_HTTP_403':
                raise
            log_warn("ES", "es_mapping_additive_skipped", index=self.index, reason=str(exc))
            return
        if exists:
            self._ensure_mapping_additive_tolerant()
        else:
            self.create()
        self._additive_mapping_checked = True

    def create(self):
        started = time.monotonic()
        if self.exists():
            # 增量补映射只新增字段、绝不删改已有字段与数据，无论是否 ES_PRESERVE_EXISTING 都执行：
            # 老 dynamic:strict 索引升级后缺 primary_key / business_id 等新字段时，bulk 会报 strict_dynamic_mapping_exception。
            if _preserve_existing():
                self.ensure_mapping_additive()
            else:
                self._ensure_mapping_additive_tolerant()
            self._additive_mapping_checked = True
            log_info("ES", "es_index_already_exists", base_url=redact_url(self.base), index=self.index,
                     elapsed_ms=(time.monotonic() - started) * 1000)
            return 'exists'
        definition = index_definition()
        definition['aliases'] = {self.index: {}}
        physical_index = self._make_physical_index_name()
        settings = definition.get('settings', {}).get('index', {})
        self._open(self.base + '/' + physical_index, json.dumps(definition, ensure_ascii=False).encode('utf-8'),
                   'PUT', 'application/json')
        log_info(
            "ES",
            "es_index_created",
            base_url=redact_url(self.base),
            index=self.index,
            physical_index=physical_index,
            shards=settings.get('number_of_shards'),
            replicas=settings.get('number_of_replicas'),
            elapsed_ms=(time.monotonic() - started) * 1000,
        )
        return 'created'

    def begin_alias_rebuild(self):
        if _preserve_existing() or not _allow_deletes():
            return None
        mode, old_indices = self.inspect_target()
        if mode == 'concrete_index':
            log_warn("ES", "es_alias_swap_skipped_concrete_index", index=self.index)
            return None
        new_index = self._make_physical_index_name(exclude=set(old_indices))
        definition = index_definition()
        self._open(
            self.base + '/' + new_index,
            json.dumps(definition, ensure_ascii=False).encode('utf-8'),
            'PUT',
            'application/json',
        )
        log_info("ES", "es_alias_staging_index_created", alias=self.index, physical_index=new_index, old_indices=old_indices)
        return new_index, old_indices

    def commit_alias_rebuild(self, new_index, old_indices):
        if _preserve_existing() or not _allow_deletes():
            raise SyncError('SYNC_REBUILD_PRESERVE_EXISTING')
        refresh = self._open(self.base + '/' + new_index + '/_refresh', b'', 'POST', 'application/json')
        shards = refresh.get('_shards') if isinstance(refresh, dict) else None
        if (not isinstance(shards, dict) or type(shards.get('failed')) is not int or shards['failed'] != 0
                or type(shards.get('successful')) is not int or shards['successful'] <= 0):
            raise SyncError('ELASTICSEARCH_STAGING_REFRESH_FAILED')
        alias_actions = [
            {'remove': {'index': old_idx, 'alias': self.index}}
            for old_idx in old_indices
            if old_idx != new_index
        ]
        alias_actions.append({'add': {'index': new_index, 'alias': self.index}})
        response = self._open(
            self.base + '/_aliases',
            json.dumps({'actions': alias_actions}, ensure_ascii=False).encode('utf-8'),
            'POST',
            'application/json',
        )
        if not isinstance(response, dict) or response.get('acknowledged') is not True or response.get('errors'):
            raise SyncError('ELASTICSEARCH_ALIAS_SWAP_UNCONFIRMED')
        removed = []
        for old_idx in old_indices:
            if old_idx != new_index:
                self._open(self.base + '/' + old_idx, method='DELETE')
                removed.append(old_idx)
        log_info("ES", "es_alias_swapped", alias=self.index, physical_index=new_index, removed_indices=removed)
        return {'alias': self.index, 'physical_index': new_index, 'removed_indices': removed}

    def abort_alias_rebuild(self, new_index):
        try:
            self._open(self.base + '/' + new_index, method='DELETE')
        except Exception:
            pass

    def full_rebuild_with_alias(self, actions, batch=500):
        """创建带时间戳物理新索引 -> 分批写入全量文档 -> `/_aliases` 原子无损切换 -> 删除旧物理索引（历史具体物理索引或 ES_PRESERVE_EXISTING=1 无损保留模式下自动走原地增量 upsert，绝不删除已有索引或存量文档）。"""
        plan = _begin_full_sync(self, True)
        if plan is None:
            if not _allow_deletes():
                actions = [a for a in actions if a['op'] == 'index']
            indexed = deleted = 0
            for i in range(0, len(actions), batch):
                chunk = actions[i : i + batch]
                self.bulk(chunk)
                indexed += sum(item['op'] == 'index' for item in chunk)
                deleted += sum(item['op'] == 'delete' for item in chunk)
            return {
                'alias_swapped': False,
                'preserve_existing': _preserve_existing(),
                'physical_index': self.index,
                'removed_indices': [],
                'indexed': indexed,
                'deleted': deleted,
            }
        new_index, old_indices = plan
        indexed = 0
        seen_ids: set[str] = set()
        try:
            staging_actions = []
            for act in actions:
                if act['op'] == 'index':
                    staging_actions.append(act)
                    seen_ids.add(act['entity_id'])
                elif act['entity_id'] in seen_ids:
                    staging_actions.append(act)
                    seen_ids.discard(act['entity_id'])
            for i in range(0, len(staging_actions), batch):
                chunk = staging_actions[i : i + batch]
                self.bulk_to_index(new_index, chunk)
                indexed += sum(item['op'] == 'index' for item in chunk)
            _check_full_source(len(seen_ids), 0)
        except Exception:
            self.abort_alias_rebuild(new_index)
            raise
        swap_meta = self.commit_alias_rebuild(new_index, old_indices)
        return {
            'alias_swapped': True,
            'physical_index': swap_meta['physical_index'],
            'removed_indices': swap_meta['removed_indices'],
            'indexed': indexed,
            'deleted': 0,
        }

    def bulk_to_index(self, target_index, actions):
        body = bulk_body(target_index, actions)
        if not body:
            return
        started = time.monotonic()
        response = self._open(self.base + '/_bulk', body, 'POST', 'application/x-ndjson')
        if response.get('errors') is not False:
            log_error("ES", "es_bulk_rejected", index=target_index, actions=len(actions), bytes=len(body))
            raise SyncError('ELASTICSEARCH_BULK_REJECTED')
        log_info(
            "ES",
            "es_bulk_committed",
            index=target_index,
            actions=len(actions),
            bytes=len(body),
            took_ms=response.get('took'),
            elapsed_ms=(time.monotonic() - started) * 1000,
        )

    def bulk(self, actions):
        if not _allow_deletes():
            actions = [a for a in actions if a['op'] == 'index']
        if actions:
            self.ensure_existing_mapping_once()
            self.bulk_to_index(self.index, actions)


class SqlSource:
    def __init__(self, connection, dialect, table):
        self.connection = connection
        self.dialect = dialect
        self.table = table

    def fetch(self, cursor, batch):
        sql = page_sql(self.dialect, self.table, cursor is not None)
        arguments = [batch] if cursor is None else [cursor[0], cursor[0], cursor[1], batch]
        db = self.connection.cursor()
        try:
            db.execute(sql, arguments)
            description = db.description or ()
            names = [str(column[0]).lower() for column in description]
            fetched = db.fetchall()
        finally:
            db.close()
        rows = []
        for row in fetched:
            if isinstance(row, dict):
                rows.append({str(key).lower(): value for key, value in row.items()})
            else:
                rows.append(dict(zip(names, row)))
        return rows


def connect(dialect):
    host = _required('SYNC_HOST')
    user = _required('SYNC_USER')
    password = _required('SYNC_PASSWORD')
    database = _required('SYNC_DATABASE')
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', database):
        raise SyncError('SYNC_DATABASE_INVALID')
    port = PORTS[dialect]
    if os.environ.get('SYNC_PORT', '').strip():
        port = integer('SYNC_PORT', port, 1, 65535)
    started = time.monotonic()
    log_info("DB", "sync_source_connecting", dialect=dialect, host=host, port=port, database=database, user=user)
    try:
        if dialect in ('mysql', 'oceanbase'):
            driver = _driver('pymysql')
            conn = driver.connect(host=host, port=port, user=user, password=password, database=database,
                                  charset='utf8mb4', connect_timeout=10, read_timeout=60,
                                  cursorclass=driver.cursors.DictCursor)
            log_info("DB", "sync_source_connected", dialect=dialect, host=host, port=port, database=database,
                     driver="pymysql", elapsed_ms=(time.monotonic() - started) * 1000)
            return conn
        if dialect == 'dameng':
            driver = _driver('dmPython')
            connection = driver.connect(user=user, password=password, server=host, port=port)
            cursor = connection.cursor()
            try:
                cursor.execute('SET SCHEMA ' + database)
            finally:
                cursor.close()
            log_info("DB", "sync_source_connected", dialect=dialect, host=host, port=port, database=database,
                     driver="dmPython", elapsed_ms=(time.monotonic() - started) * 1000)
            return connection
        drv_name = 'psycopg2' if _importable('psycopg2') else 'psycopg'
        driver = _driver(drv_name)
        connection = driver.connect(host=host, port=port, user=user, password=password, dbname=database,
                                    connect_timeout=10)
        if hasattr(connection, 'set_session'):
            connection.set_session(readonly=True, autocommit=True)
        elif hasattr(connection, 'autocommit'):
            connection.autocommit = True
        log_info("DB", "sync_source_connected", dialect=dialect, host=host, port=port, database=database,
                 driver=drv_name, elapsed_ms=(time.monotonic() - started) * 1000)
        return connection
    except SyncError as exc:
        log_error("DB", "sync_source_driver_error", dialect=dialect, host=host, port=port, reason=str(exc))
        raise
    except Exception as exc:
        log_error("DB", "sync_source_connect_failed", dialect=dialect, host=host, port=port, database=database,
                  error_type=type(exc).__name__, elapsed_ms=(time.monotonic() - started) * 1000)
        raise SyncError('SYNC_CONNECT_FAILED') from None


def elastic_from_env(opener):
    url = endpoint('ES_BASE_URL')
    index = os.environ.get('ES_INDEX', '').strip()
    if not index or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_.-]{0,254}', index):
        raise SyncError('ES_INDEX_INVALID')
    return ElasticIndex(opener, url, index, es_key_from_env(),
                        integer('ES_TIMEOUT_SECONDS', 10, 1, 60))


def _parse_require_ok_env(default: bool) -> bool:
    raw = os.environ.get('SYNC_REQUIRE_OK', '').strip()
    if not raw:
        raw = os.environ.get('ES_SYNC_REQUIRE_OK', '').strip()
    if not raw:
        return default
    low = raw.lower()
    if low in ('1', 'true', 'yes', 'y', 'on'):
        return True
    if low in ('0', 'false', 'no', 'n', 'off'):
        return False
    raise SyncError('SYNC_REQUIRE_OK_INVALID')


def _save_file_sync_state(state_path: Path, file_states: dict) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.with_name(state_path.name + '.tmp')
    tmp.write_text(json.dumps({'mode': 'file', 'files': file_states}, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(state_path)


def run_file_sync(
    sync_dir: Path,
    elastic,
    state_path: Path,
    batch: int,
    full: bool,
    target_date: str | None = None,
    *,
    require_ok_file: bool | None = None,
) -> dict:
    """按 4 类 txt 文件（bond / org / plan / prod）将主数据全量或按文件哈希增量同步至 Elasticsearch。"""
    import hashlib

    started_all = time.monotonic()
    if not sync_dir.is_dir():
        raise SyncError('SYNC_DATA_DIR_NOT_FOUND')
    eff_require_ok = _parse_require_ok_env(default=False) if require_ok_file is None else bool(require_ok_file)
    if eff_require_ok:
        all_candidates = discover_sync_txt_files(sync_dir, target_date=target_date, require_ok_file=False)
        discovered = discover_sync_txt_files(sync_dir, target_date=target_date, require_ok_file=True)
        if full and any(not p.with_suffix('.ok').is_file() for p in all_candidates.values()):
            raise SyncError('SYNC_OK_FILE_MISSING')
        if not discovered:
            raise SyncError('SYNC_OK_FILE_MISSING' if all_candidates else 'SYNC_TXT_FILES_NOT_FOUND')
    else:
        discovered = discover_sync_txt_files(sync_dir, target_date=target_date, require_ok_file=False)
        if not discovered:
            raise SyncError('SYNC_TXT_FILES_NOT_FOUND')

    prev_state: dict = {}
    if state_path.exists():
        try:
            loaded = json.loads(state_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            raise SyncError('SYNC_STATE_INVALID') from None
        if not isinstance(loaded, dict) or not isinstance(loaded.get('files'), dict):
            raise SyncError('SYNC_STATE_INVALID')
        prev_state = loaded['files']
        for meta in prev_state.values():
            if not isinstance(meta, dict) or not isinstance(meta.get('entity_ids', []), list):
                raise SyncError('SYNC_STATE_INVALID')
            if any(not isinstance(eid, str) or not eid for eid in meta.get('entity_ids', [])):
                raise SyncError('SYNC_STATE_INVALID')

    if full and not _preserve_existing() and _allow_deletes() and set(prev_state) - set(discovered):
        raise SyncError('SYNC_REBUILD_MISSING_FILE_KINDS')
    rebuild_plan = _begin_full_sync(elastic, full)
    allow_deletes = _allow_deletes()

    total_indexed = 0
    total_deleted = 0
    total_rejected = 0
    files_processed = {}

    if rebuild_plan is not None:
        staging_index, old_indices = rebuild_plan
        new_file_states = {}
        try:
            for kind, path in sorted(discovered.items()):
                raw_bytes = path.read_bytes()
                f_sha = hashlib.sha256(raw_bytes).hexdigest()
                parsed = parse_es_sync_txt_content(raw_bytes, filename=path.name, file_kind=kind, sync_date=target_date)
                docs = parsed['documents']
                _check_full_source(len(docs), parsed['rejected_count'])
                new_ids = {d['entity_id'] for d in docs}
                actions = [{'op': 'index', 'entity_id': d['entity_id'], 'document': d} for d in docs]
                for i in range(0, len(actions), batch):
                    elastic.bulk_to_index(staging_index, actions[i : i + batch])

                total_indexed += len(docs)
                total_rejected += parsed['rejected_count']
                files_processed[kind] = {
                    'filename': path.name,
                    'sync_date': parsed['sync_date'],
                    'indexed': len(docs),
                    'deleted': 0,
                    'rejected': parsed['rejected_count'],
                }
                new_file_states[kind] = {
                    'filename': path.name,
                    'sync_date': parsed['sync_date'],
                    'sha256': f_sha,
                    'entity_ids': sorted(new_ids),
                }
                log_info(
                    'SYNC',
                    'file_sync_kind_staged',
                    kind=kind,
                    physical_index=staging_index,
                    filename=path.name,
                    indexed=len(docs),
                    rejected=parsed['rejected_count'],
                )
        except Exception:
            elastic.abort_alias_rebuild(staging_index)
            raise
        swap_meta = elastic.commit_alias_rebuild(staging_index, old_indices)
        _save_file_sync_state(state_path, new_file_states)

        log_info(
            'SYNC',
            'file_sync_run_finished',
            files=len(files_processed),
            total_indexed=total_indexed,
            total_deleted=0,
            total_rejected=total_rejected,
            alias_swapped=True,
            physical_index=swap_meta['physical_index'],
            elapsed_ms=(time.monotonic() - started_all) * 1000,
        )
        return {
            'source_mode': 'file',
            'indexed': total_indexed,
            'deleted': 0,
            'rejected': total_rejected,
            'files': files_processed,
            'alias_swapped': True,
            'physical_index': swap_meta['physical_index'],
            'removed_indices': swap_meta['removed_indices'],
        }

    new_file_states = dict(prev_state)
    wrote_state = False
    for kind, path in sorted(discovered.items()):
        raw_bytes = path.read_bytes()
        f_sha = hashlib.sha256(raw_bytes).hexdigest()
        prev_meta = prev_state.get(kind) or {}
        if not full and prev_meta.get('sha256') == f_sha and prev_meta.get('filename') == path.name:
            files_processed[kind] = {'filename': path.name, 'skipped_unchanged': True, 'indexed': 0, 'rejected': 0}
            continue

        parsed = parse_es_sync_txt_content(raw_bytes, filename=path.name, file_kind=kind, sync_date=target_date)
        docs = parsed['documents']
        new_ids = {d['entity_id'] for d in docs}
        old_ids = set(prev_meta.get('entity_ids') or [])
        # 不完整的输入不能作为删除依据。保留模式仍需记住旧编号，以便后续同步可追溯。
        stale_ids = sorted(old_ids - new_ids) if allow_deletes and docs and not parsed['rejected_count'] else []

        actions = [{'op': 'delete', 'entity_id': eid} for eid in stale_ids]
        actions.extend({'op': 'index', 'entity_id': d['entity_id'], 'document': d} for d in docs)

        for i in range(0, len(actions), batch):
            elastic.bulk(actions[i : i + batch])

        total_indexed += len(docs)
        total_deleted += len(stale_ids)
        total_rejected += parsed['rejected_count']
        files_processed[kind] = {
            'filename': path.name,
            'sync_date': parsed['sync_date'],
            'indexed': len(docs),
            'deleted': len(stale_ids),
            'rejected': parsed['rejected_count'],
        }
        new_file_states[kind] = {
            'filename': path.name,
            'sync_date': parsed['sync_date'],
            'sha256': f_sha,
            'entity_ids': sorted(new_ids | (old_ids - set(stale_ids))),
        }
        # 每完成一个 kind 的 bulk 立即原子写盘更新 state_path，防止后续类别失败导致已入库 entity_ids 丢失
        _save_file_sync_state(state_path, new_file_states)
        wrote_state = True
        log_info(
            'SYNC',
            'file_sync_kind_committed',
            kind=kind,
            filename=path.name,
            indexed=len(docs),
            deleted=len(stale_ids),
            rejected=parsed['rejected_count'],
        )

    if not wrote_state:
        _save_file_sync_state(state_path, new_file_states)

    log_info(
        'SYNC',
        'file_sync_run_finished',
        files=len(files_processed),
        total_indexed=total_indexed,
        total_deleted=total_deleted,
        total_rejected=total_rejected,
        elapsed_ms=(time.monotonic() - started_all) * 1000,
    )
    return {
        'source_mode': 'file',
        'indexed': total_indexed,
        'deleted': total_deleted,
        'rejected': total_rejected,
        'files': files_processed,
    }


def main(argv=None):
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument('action', choices=['init-index', 'sync', 'full'])
    command.add_argument('--sync-dir', help='包含 hx_yingmi_{bond,org,plan,prod}_es_sync_${yyyymmdd}.txt 的同步文件目录')
    command.add_argument('--date', help='可选指定同步日期 yyyymmdd（默认自动选取各类型最新日期文件）')
    parsed_args = command.parse_args(argv)
    action = parsed_args.action
    setup_logging('entity-sync')
    try:
        from runtime.redis_client import load_redis
        redis_client = load_redis(log_when_disabled=True)
        opener = make_opener()
        elastic = elastic_from_env(opener)
        if action == 'init-index':
            status = elastic.create()
            if redis_client is not None and status == 'created':
                redis_client.bump_es_index_epoch(elastic.index)
            emit('init-index', status=status, index=elastic.index)
            return 0
        state = Path(os.environ.get('SYNC_STATE_FILE', '').strip() or 'entity-sync-state.json')
        batch = integer('SYNC_BATCH_SIZE', 500, 1, 2000)
        sync_dir_raw = (parsed_args.sync_dir or os.environ.get('SYNC_DATA_DIR') or os.environ.get('ES_SYNC_DIR') or '').strip()
        target_date = (parsed_args.date or os.environ.get('SYNC_DATE') or '').strip() or None
        dialect = os.environ.get('SYNC_DIALECT', '').strip().lower()

        if sync_dir_raw or dialect in ('', 'file', 'txt'):
            if not sync_dir_raw:
                raise SyncError('SYNC_DATA_DIR_REQUIRED')
            require_ok = _parse_require_ok_env(default=True)
            summary = run_file_sync(
                Path(sync_dir_raw),
                elastic,
                state,
                batch,
                action == 'full',
                target_date=target_date,
                require_ok_file=require_ok,
            )
            if redis_client is not None and (summary['indexed'] + summary['deleted']) > 0:
                redis_client.bump_es_index_epoch(elastic.index)
            emit('entity_sync', **summary)
            return 1 if summary['rejected'] else 0

        if dialect not in DIALECTS:
            raise SyncError('SYNC_DIALECT_INVALID')
        table = os.environ.get('SYNC_TABLE', 'hx_entity_source').strip()
        log_info(
            "SYNC",
            "entity_sync_config_loaded",
            action=action,
            dialect=dialect,
            table=table,
            es_url=redact_url(elastic.base),
            es_index=elastic.index,
            batch_size=batch,
            state_file=str(state),
            redis_enabled=redis_client is not None,
        )
        connection = connect(dialect)
        try:
            summary = run_sync(SqlSource(connection, dialect, table), elastic, state, batch, action == 'full')
        finally:
            connection.close()
        if redis_client is not None and (summary['indexed'] + summary['deleted']) > 0:
            redis_client.bump_es_index_epoch(elastic.index)
        emit('entity_sync', dialect=dialect, **summary)
        return 1 if summary['rejected'] else 0
    except (SyncError, ContractError) as error:
        log_error("SYNC", "entity_sync_failed", action=action, reason=str(error))
        emit('error', reason=str(error))
        return 1


def _driver(name):
    try:
        return importlib.import_module(name)
    except ImportError:
        raise SyncError('SYNC_DRIVER_UNAVAILABLE') from None


def _importable(name):
    try:
        importlib.import_module(name)
    except ImportError:
        return False
    return True


def _required(name):
    value = os.environ.get(name, '').strip()
    if not value:
        raise SyncError(name + '_REQUIRED')
    return value


def _lower(row):
    if not isinstance(row, dict):
        return {}
    if all(type(key) is str and key.islower() for key in row):
        return row
    return {str(key).lower(): value for key, value in row.items()}


def _watermark(row):
    item = _lower(row)
    try:
        updated_at = _timestamp(item.get('updated_at'))
    except SyncError:
        return None
    entity_id = _text(item.get('entity_id'), 128)
    if entity_id is None:
        return None
    return updated_at, entity_id


def _whole_number(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    if isinstance(value, Decimal) and value == value.to_integral_value() and value >= 0:
        return int(value)
    return None


def _text(value, limit):
    if isinstance(value, bytes):
        try:
            value = value.decode('utf-8')
        except UnicodeError:
            return None
    if isinstance(value, str):
        value = value.strip()
        if value and len(value) <= limit:
            return value
    return None


def _flag(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and not isinstance(value, bool) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in ('0', '1', 'true', 'false', 'y', 'n'):
        return value.strip().lower() in ('1', 'true', 'y')
    raise SyncError('ROW_FLAG_INVALID')


def _string_list(value, code):
    if isinstance(value, bytes):
        value = value.decode('utf-8')
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            raise SyncError(code) from None
    if not isinstance(value, list) or any(not isinstance(item, str) or not item.strip() for item in value):
        raise SyncError(code)
    return [item.strip() for item in value]


def _object(value):
    if value is None or value == '':
        return {}
    if isinstance(value, bytes):
        value = value.decode('utf-8')
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            raise SyncError('ROW_METADATA_INVALID') from None
    if not isinstance(value, dict):
        raise SyncError('ROW_METADATA_INVALID')
    cleaned = {}
    for key, item in value.items():
        if key not in METADATA_KEYS:
            continue
        if key == 'active':
            cleaned[key] = _flag(item)
        elif isinstance(item, str) and item.strip():
            cleaned[key] = item.strip()
        elif item is not None:
            raise SyncError('ROW_METADATA_INVALID')
    return cleaned


def _timestamp(value):
    if isinstance(value, datetime):
        value = value.strftime('%Y-%m-%d %H:%M:%S.%f')
    if isinstance(value, str) and TIMESTAMP.fullmatch(value.strip()):
        text = value.strip().replace('T', ' ')
        if '.' in text:
            head, fraction = text.split('.', 1)
            text = head + '.' + fraction.ljust(6, '0')
        else:
            text += '.000000'
        return text
    raise SyncError('ROW_UPDATED_AT_INVALID')


if __name__ == '__main__':
    sys.exit(main())
