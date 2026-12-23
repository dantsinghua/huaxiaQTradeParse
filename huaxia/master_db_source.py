"""主数据模糊匹配双模式业务数据库接入适配器（支持 MySQL / Oracle / SQLite 的定时抽取 `db_schedule` 与实时直查 `db_direct`）。

严格遵循《资金业务 Kafka 与数据同步改造说明及计划》第 2.3 与第 4 节：
1. 支持模糊匹配主数据的三种可配置来源模式（`MASTER_DATA_SOURCE_MODE`）：
   - `file_schedule` : 从本地/挂载目录每日定时或轮询同步四类主数据文件（默认兼容既有模式）；
   - `db_schedule`   : 每个交易日按配置时间从行方业务库（MySQL 或 Oracle）全量抽取债券、机构、资管计划、产品，当日解析使用该份数据；
   - `db_direct`     : 解析与模糊匹配时直连查询行方业务库（支持按业务主键直查及短 TTL / 零缓存实时直查），对齐标准名称、代码与业务库主键。
2. 保守兼容银行存量低版本与新版数据库：
   - **MySQL**  : 兼容 MySQL 5.5 / 5.6 / 5.7 / 8.0 / 8.4、OceanBase MySQL、MariaDB、TiDB（标准 `%s` 参数绑定与 `LIMIT %s`）；
   - **Oracle** : 保守兼容低版本 Oracle 11g / 12c 及新版 Oracle 19c / 21c（采用全版本通用 `ROWNUM <= :lim` 子查询与 `:p1` 命名绑定，
                  严禁使用 12c+ 专属 `FETCH FIRST N ROWS ONLY`；驱动自动兼容 `oracledb` Thin 模式与传统 `cx_Oracle`，同时支持 `service_name` 与 `SID`）；
   - **SQLite** : 纯标准库本地业务库驱动，用于离线联调、沙箱仿真与自动化回归测试。
3. 四类实体（`bond` 债券 / `institution` 机构 / `plan` 资管计划 / `product` 产品）的表名、业务主键字段、全称字段、简称字段、代码字段、
   市场字段、状态字段及“是否包含停用数据”（`include_inactive`）全部支持通过配置文件、环境变量或前端管理界面热配置。
"""
from __future__ import annotations

import copy
from datetime import datetime, timezone
import importlib
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any, Callable

ENABLED_MASTER_TYPES: tuple[str, ...] = ('institution', 'bond', 'plan', 'product')
VALID_SOURCE_MODES: tuple[str, ...] = ('file_schedule', 'db_schedule', 'db_direct')
VALID_DB_DIALECTS: tuple[str, ...] = ('mysql', 'oracle', 'sqlite')

_SQL_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?$')

PRIMARY_CODE_META_KEY: dict[str, str] = {
    'institution': 'institution_code',
    'bond': 'bond_code',
    'plan': 'plan_code',
    'product': 'product_code',
}

DEFAULT_TABLE_MAPPINGS: dict[str, dict[str, Any]] = {
    'bond': {
        'enabled': True,
        'table': 'mdm_bond',
        'pk_column': 'bond_id',
        'name_column': 'full_name',
        'short_name_column': 'short_name',
        'code_column': 'bond_code',
        'market_column': 'market',
        'aliases_column': '',
        'status_column': 'status',
        'active_values': ['1', 'active', 'ACTIVE', 'Y', '启用', '有效'],
    },
    'institution': {
        'enabled': True,
        'table': 'mdm_institution',
        'pk_column': 'institution_id',
        'name_column': 'full_name',
        'short_name_column': 'short_name',
        'code_column': 'institution_code',
        'market_column': '',
        'aliases_column': '',
        'status_column': 'status',
        'active_values': ['1', 'active', 'ACTIVE', 'Y', '启用', '有效'],
    },
    'plan': {
        'enabled': True,
        'table': 'mdm_plan',
        'pk_column': 'plan_id',
        'name_column': 'full_name',
        'short_name_column': 'short_name',
        'code_column': 'plan_code',
        'market_column': '',
        'aliases_column': '',
        'status_column': 'status',
        'active_values': ['1', 'active', 'ACTIVE', 'Y', '启用', '有效'],
    },
    'product': {
        'enabled': True,
        'table': 'mdm_product',
        'pk_column': 'product_id',
        'name_column': 'full_name',
        'short_name_column': 'short_name',
        'code_column': 'product_code',
        'market_column': '',
        'aliases_column': '',
        'status_column': 'status',
        'active_values': ['1', 'active', 'ACTIVE', 'Y', '启用', '有效'],
    },
}


def validate_sql_identifier(ident: str, *, allow_empty: bool = False) -> str:
    s = str(ident or '').strip()
    if not s:
        if allow_empty:
            return ''
        raise ValueError('MASTER_DB_IDENTIFIER_EMPTY')
    if not _SQL_IDENT_RE.fullmatch(s):
        raise ValueError(f'MASTER_DB_IDENTIFIER_INVALID:{s}')
    return s


def normalize_source_mode(raw_mode: str | None) -> str:
    s = str(raw_mode or 'file_schedule').strip().lower()
    aliases = {
        'file': 'file_schedule',
        'file_schedule': 'file_schedule',
        'files': 'file_schedule',
        'db_schedule': 'db_schedule',
        'db_daily': 'db_schedule',
        'daily_db': 'db_schedule',
        'db_direct': 'db_direct',
        'direct_db': 'db_direct',
        'direct': 'db_direct',
    }
    if s not in aliases:
        raise ValueError(f'MASTER_DATA_SOURCE_MODE_INVALID:{raw_mode}')
    return aliases[s]


def normalize_table_mappings(raw_mappings: dict[str, Any] | str | None) -> dict[str, dict[str, Any]]:
    parsed: dict[str, Any] = {}
    if isinstance(raw_mappings, str) and raw_mappings.strip():
        loaded = json.loads(raw_mappings)
        if not isinstance(loaded, dict):
            raise ValueError('MASTER_DB_TABLES_JSON_MUST_BE_OBJECT')
        parsed = loaded
    elif isinstance(raw_mappings, dict):
        parsed = raw_mappings

    out = copy.deepcopy(DEFAULT_TABLE_MAPPINGS)
    for etype in ENABLED_MASTER_TYPES:
        ov = parsed.get(etype)
        if not isinstance(ov, dict):
            continue
        cur = out[etype]
        if 'enabled' in ov and ov['enabled'] is not None:
            cur['enabled'] = bool(ov['enabled'])
        for req_col in ('table', 'pk_column', 'name_column', 'code_column'):
            if req_col in ov and ov[req_col] is not None and str(ov[req_col]).strip():
                cur[req_col] = validate_sql_identifier(str(ov[req_col]))
        for opt_col in ('short_name_column', 'market_column', 'aliases_column', 'status_column'):
            if opt_col in ov and ov[opt_col] is not None:
                cur[opt_col] = validate_sql_identifier(str(ov[opt_col]), allow_empty=True)
        if 'active_values' in ov and ov['active_values'] is not None:
            if isinstance(ov['active_values'], str):
                vals = [x.strip() for x in ov['active_values'].split(',') if x.strip()]
            elif isinstance(ov['active_values'], list):
                vals = [str(x).strip() for x in ov['active_values'] if str(x).strip()]
            else:
                raise ValueError(f'ACTIVE_VALUES_INVALID:{etype}')
            if vals:
                cur['active_values'] = vals
    return out


def build_select_sql(
    dialect: str,
    mapping: dict[str, Any],
    *,
    include_inactive: bool = False,
    pk_filter: str | None = None,
    keyword_filter: str | None = None,
    max_rows: int = 500_000,
) -> tuple[str, tuple[Any, ...] | dict[str, Any]]:
    """生成保守兼容低版本与高版本 MySQL (5.5~8.4) / Oracle (11g~23ai) / SQLite 的参数化主数据查询 SQL。"""
    d = str(dialect or 'mysql').strip().lower()
    if d not in VALID_DB_DIALECTS:
        raise ValueError(f'MASTER_DB_DIALECT_INVALID:{dialect}')

    tbl = validate_sql_identifier(mapping['table'])
    pk_col = validate_sql_identifier(mapping['pk_column'])
    name_col = validate_sql_identifier(mapping['name_column'])
    short_col = validate_sql_identifier(mapping.get('short_name_column', ''), allow_empty=True)
    code_col = validate_sql_identifier(mapping['code_column'])
    mkt_col = validate_sql_identifier(mapping.get('market_column', ''), allow_empty=True)
    alias_col = validate_sql_identifier(mapping.get('aliases_column', ''), allow_empty=True)
    status_col = validate_sql_identifier(mapping.get('status_column', ''), allow_empty=True)
    active_vals = [str(x) for x in (mapping.get('active_values') or ['1', 'active', 'ACTIVE', 'Y'])]

    select_parts = [
        f'{pk_col} AS hx_pk',
        f'{name_col} AS hx_full_name',
        f'{short_col} AS hx_short_name' if short_col else "'' AS hx_short_name",
        f'{code_col} AS hx_code',
        f'{mkt_col} AS hx_market' if mkt_col else "'' AS hx_market",
        f'{alias_col} AS hx_aliases' if alias_col else "'' AS hx_aliases",
        f'{status_col} AS hx_status' if status_col else "'1' AS hx_status",
    ]
    cols_sql = ', '.join(select_parts)
    lim = max(1, int(max_rows))

    if d == 'oracle':
        # 保守兼容 Oracle 11g / 12c / 19c / 21c：使用命名参数 `:pN` 与 `ROWNUM <= :lim` 外层包裹（不使用 12c+ 专属 FETCH FIRST）
        ora_params: dict[str, Any] = {}
        ora_wheres: list[str] = []
        p_idx = 1
        if not include_inactive and status_col and active_vals:
            ph_names = []
            for av in active_vals:
                pname = f'p{p_idx}'
                p_idx += 1
                ora_params[pname] = av
                ph_names.append(f':{pname}')
            ora_wheres.append(f"TO_CHAR({status_col}) IN ({', '.join(ph_names)})")
        if pk_filter is not None:
            pname = f'p{p_idx}'
            p_idx += 1
            ora_params[pname] = str(pk_filter)
            ora_wheres.append(f'TO_CHAR({pk_col}) = :{pname}')
        if keyword_filter:
            pname = f'p{p_idx}'
            p_idx += 1
            ora_params[pname] = f'%{keyword_filter}%'
            kw_ors = [f'{name_col} LIKE :{pname}', f'{code_col} LIKE :{pname}']
            if short_col:
                kw_ors.append(f'{short_col} LIKE :{pname}')
            ora_wheres.append('(' + ' OR '.join(kw_ors) + ')')
        where_clause = (' WHERE ' + ' AND '.join(ora_wheres)) if ora_wheres else ''
        ora_params['lim'] = lim
        inner_sql = f'SELECT {cols_sql} FROM {tbl}{where_clause}'
        return f'SELECT * FROM ({inner_sql}) WHERE ROWNUM <= :lim', ora_params

    # MySQL (5.5 / 5.6 / 5.7 / 8.0+ / OceanBase) 与 SQLite
    ph = '%s' if d == 'mysql' else '?'
    pos_params: list[Any] = []
    wheres: list[str] = []
    if not include_inactive and status_col and active_vals:
        phs = ', '.join([ph] * len(active_vals))
        cast_expr = f'CAST({status_col} AS CHAR)' if d == 'mysql' else f'CAST({status_col} AS TEXT)'
        wheres.append(f'{cast_expr} IN ({phs})')
        pos_params.extend(active_vals)
    if pk_filter is not None:
        wheres.append(f'{pk_col} = {ph}')
        pos_params.append(str(pk_filter))
    if keyword_filter:
        like_v = f'%{keyword_filter}%'
        kw_ors = [f'{name_col} LIKE {ph}', f'{code_col} LIKE {ph}']
        pos_params.extend([like_v, like_v])
        if short_col:
            kw_ors.append(f'{short_col} LIKE {ph}')
            pos_params.append(like_v)
        wheres.append('(' + ' OR '.join(kw_ors) + ')')
    where_clause = (' WHERE ' + ' AND '.join(wheres)) if wheres else ''
    pos_params.append(lim)
    return f'SELECT {cols_sql} FROM {tbl}{where_clause} LIMIT {ph}', tuple(pos_params)


def _combine_bond_code_market(code: str, market: str) -> str:
    c = str(code or '').strip()
    m = str(market or '').strip().upper()
    if not c:
        return ''
    if '.' in c or not m:
        return c
    m_map = {'银行间': 'IB', '银行间市场': 'IB', '上交所': 'SH', '上海': 'SH', '深交所': 'SZ', '深圳': 'SZ', '北交所': 'BJ'}
    m_clean = m_map.get(m, m)
    return f'{c}.{m_clean}' if m_clean else c


def row_to_fuzzy_document(
    entity_type: str,
    raw_row: dict[str, Any],
    *,
    active_values: list[str] | None = None,
    sync_date: str = '',
) -> dict[str, Any] | None:
    """将数据库查询行转换为 `EsFuzzyService` 标准主数据文档，保留并对齐业务库主键 `primary_key`。"""
    norm_r = {str(k).lower(): v for k, v in raw_row.items()}
    pk = str(norm_r.get('hx_pk') if norm_r.get('hx_pk') is not None else '').strip()
    full_name = str(norm_r.get('hx_full_name') or '').strip()
    short_name = str(norm_r.get('hx_short_name') or '').strip()
    raw_code = str(norm_r.get('hx_code') or '').strip()
    raw_mkt = str(norm_r.get('hx_market') or '').strip()
    raw_aliases = str(norm_r.get('hx_aliases') or '').strip()
    raw_status = str(norm_r.get('hx_status') if norm_r.get('hx_status') is not None else '1').strip()

    if not full_name and not short_name:
        return None
    if not full_name:
        full_name = short_name
    code = _combine_bond_code_market(raw_code, raw_mkt) if entity_type == 'bond' else raw_code
    eff_pk = pk or code or full_name

    act_set = {str(x).strip().lower() for x in (active_values or ['1', 'active', 'y', '启用', '有效'])}
    is_active = (raw_status.lower() in act_set) if act_set else True

    aliases: list[str] = []
    if short_name:
        aliases.append(short_name)
    if raw_aliases:
        if raw_aliases.startswith('['):
            try:
                arr = json.loads(raw_aliases)
                if isinstance(arr, list):
                    for a in arr:
                        sa = str(a or '').strip()
                        if sa and sa not in aliases:
                            aliases.append(sa)
            except Exception:  # noqa: BLE001
                pass
        else:
            for part in re.split(r'[,，;|/]', raw_aliases):
                sp = part.strip()
                if sp and sp not in aliases:
                    aliases.append(sp)

    codes: list[str] = []
    for c_cand in (code, raw_code):
        if c_cand and c_cand not in codes:
            codes.append(c_cand)

    entity_id = f'{entity_type}:{eff_pk}'
    p_meta_key = PRIMARY_CODE_META_KEY.get(entity_type, 'code')
    id_meta_key = f'{entity_type}_id' if entity_type in ('institution', 'product', 'plan') else 'code'
    meta: dict[str, Any] = {
        'active': is_active,
        'primary_key': eff_pk,
        'business_id': eff_pk,
        p_meta_key: code,
        'code': code,
        'short_name': short_name,
    }
    if id_meta_key != 'code':
        meta[id_meta_key] = eff_pk

    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    return {
        'entity_id': entity_id,
        'primary_key': eff_pk,
        'business_id': eff_pk,
        'entity_type': entity_type,
        'name': full_name,
        'short_name': short_name,
        'code': code,
        'aliases': aliases,
        'codes': codes,
        'version': 1,
        'reviewed': True,
        'status': 'active' if is_active else 'inactive',
        'active': is_active,
        'sync_date': sync_date or datetime.now().strftime('%Y%m%d'),
        'source_file': f'db:{entity_type}',
        'updated_at': now_str,
        'metadata': meta,
    }


class MasterDataDbSource:
    """支持 MySQL (5.5~8.4 / OceanBase)、Oracle (11g~23ai) 及 SQLite 的主数据模糊匹配数据库读取器。"""

    def __init__(
        self,
        *,
        dialect: str = 'mysql',
        host: str = '',
        port: int | None = None,
        database: str = '',
        service_name: str = '',
        sid: str = '',
        user: str = '',
        password: str = '',
        sqlite_path: str | Path = '',
        sqlite_root: str | Path = '',
        include_inactive: bool = False,
        cache_ttl_seconds: int = 30,
        connect_timeout: int = 10,
        max_rows_per_type: int = 500_000,
        table_mappings: dict[str, Any] | str | None = None,
        connection_factory: Callable[[], Any] | None = None,
    ) -> None:
        d = str(dialect or 'mysql').strip().lower()
        if d not in VALID_DB_DIALECTS:
            raise ValueError(f'MASTER_DB_DIALECT_INVALID:{dialect}')
        self.dialect = d
        self.host = str(host or '').strip()
        default_port = 1521 if d == 'oracle' else 3306
        self.port = int(port) if port not in (None, '') else default_port
        self.database = str(database or '').strip()
        self.service_name = str(service_name or (database if d == 'oracle' else '')).strip()
        self.sid = str(sid or '').strip()
        self.user = str(user or '').strip()
        self.password = str(password or '')
        self.sqlite_path = str(sqlite_path or '').strip()
        # 文件授权只来自启动配置，管理请求只能在已授权范围内选文件。
        self._allowed_sqlite_file = Path(self.sqlite_path).resolve() if self.sqlite_path else None
        self._sqlite_root = Path(sqlite_root).resolve() if sqlite_root else None
        self._config_epoch = 0
        self.include_inactive = bool(include_inactive)
        self.cache_ttl_seconds = max(0, int(cache_ttl_seconds))
        self.connect_timeout = max(2, int(connect_timeout))
        self.max_rows_per_type = max(100, int(max_rows_per_type))
        self.table_mappings = normalize_table_mappings(table_mappings)
        self._connection_factory = connection_factory
        self._lock = threading.RLock()
        self._last_fetch_ts: float = 0.0
        self._cached_docs: dict[str, dict[str, dict[str, Any]]] | None = None

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> 'MasterDataDbSource':
        src = os.environ if env is None else env
        d = (src.get('MASTER_DB_DIALECT') or 'mysql').strip().lower()
        if d not in VALID_DB_DIALECTS:
            d = 'mysql'
        raw_port = (src.get('MASTER_DB_PORT') or '').strip()
        inc_inact = (src.get('MASTER_DB_INCLUDE_INACTIVE') or 'false').strip().lower() in ('1', 'true', 'yes')
        ttl = int(src.get('MASTER_DB_CACHE_TTL_SECONDS') or '30')
        return cls(
            dialect=d,
            host=src.get('MASTER_DB_HOST') or src.get('MYSQL_HOST') or '',
            port=int(raw_port) if raw_port.isdigit() else (1521 if d == 'oracle' else int(src.get('MYSQL_PORT') or '3306')),
            database=src.get('MASTER_DB_DATABASE') or src.get('MYSQL_DATABASE') or '',
            service_name=src.get('MASTER_DB_SERVICE_NAME') or '',
            sid=src.get('MASTER_DB_SID') or '',
            user=src.get('MASTER_DB_USER') or src.get('MYSQL_USER') or '',
            password=src.get('MASTER_DB_PASSWORD', src.get('MYSQL_PASSWORD') or ''),
            sqlite_root=src.get('MASTER_DB_SQLITE_ROOT') or '',
            sqlite_path=src.get('MASTER_DB_SQLITE_PATH') or '',
            include_inactive=inc_inact,
            cache_ttl_seconds=ttl,
            table_mappings=src.get('MASTER_DB_TABLES_JSON') or None,
        )

    def is_configured(self) -> bool:
        if self._connection_factory is not None:
            return True
        if self.dialect == 'sqlite':
            return bool(self.sqlite_path)
        if self.dialect == 'oracle':
            return bool(self.host and self.user and (self.service_name or self.sid or self.database))
        return bool(self.host and self.user and self.database)

    def public_config_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                'dialect': self.dialect,
                'configured': self.is_configured(),
                'host': self.host,
                'port': self.port,
                'database': self.database,
                'service_name': self.service_name,
                'sid': self.sid,
                'user': self.user,
                'password_configured': bool(self.password),
                'password_masked': '***' if self.password else '',
                'sqlite_path': self.sqlite_path,
                'include_inactive': self.include_inactive,
                'cache_ttl_seconds': self.cache_ttl_seconds,
                'table_mappings': copy.deepcopy(self.table_mappings),
            }

    @property
    def config_epoch(self) -> int:
        with self._lock:
            return self._config_epoch

    def _endpoint(self) -> tuple:
        return self.dialect, self.host, self.port, self.database, self.service_name, self.sid, self.user, self.sqlite_path

    def _sqlite_file(self) -> Path:
        path = Path(self.sqlite_path).resolve()
        if path != self._allowed_sqlite_file and (
            self._sqlite_root is None or not path.is_relative_to(self._sqlite_root)
        ):
            raise ValueError('MASTER_DB_SQLITE_PATH_FORBIDDEN')
        if not path.is_file():
            raise ValueError('MASTER_DB_SQLITE_FILE_MISSING')
        return path

    def copy_for_probe(self, updates: dict[str, Any] | None = None) -> 'MasterDataDbSource':
        """冻结连接与表映射。副本不继承缓存，也不扩大本机指定的文件范围。"""
        with self._lock:
            old_endpoint = self._endpoint()
            draft = copy.copy(self)
            draft.table_mappings = copy.deepcopy(self.table_mappings)
            draft._lock = threading.RLock()
            draft._cached_docs = None
            draft._last_fetch_ts = 0.0
        if updates:
            draft._apply_settings(updates)
            if draft._endpoint() != old_endpoint and (
                updates.get('password') is None or str(updates['password']).endswith('***')
            ):
                draft.password = ''
            if draft.sqlite_path:
                draft._sqlite_file()
        return draft

    def update_settings(self, updates: dict[str, Any]) -> None:
        with self._lock:
            draft = self.copy_for_probe(updates)
            self.__dict__.update({k: v for k, v in vars(draft).items() if not k.startswith('_')})
            self._config_epoch += 1
            self.invalidate_cache()

    def _apply_settings(self, updates: dict[str, Any]) -> None:
        if 'dialect' in updates and updates['dialect'] is not None:
            d = str(updates['dialect']).strip().lower()
            if d not in VALID_DB_DIALECTS:
                raise ValueError(f'MASTER_DB_DIALECT_INVALID:{d}')
            self.dialect = d
        if 'host' in updates and updates['host'] is not None:
            self.host = str(updates['host']).strip()
        if 'port' in updates and updates['port'] not in (None, ''):
            self.port = int(updates['port'])
        if 'database' in updates and updates['database'] is not None:
            self.database = str(updates['database']).strip()
        if 'service_name' in updates and updates['service_name'] is not None:
            self.service_name = str(updates['service_name']).strip()
        if 'sid' in updates and updates['sid'] is not None:
            self.sid = str(updates['sid']).strip()
        if 'user' in updates and updates['user'] is not None:
            self.user = str(updates['user']).strip()
        if 'password' in updates and updates['password'] is not None:
            pw = str(updates['password'])
            if not pw.endswith('***'):
                self.password = pw
        if 'sqlite_path' in updates and updates['sqlite_path'] is not None:
            self.sqlite_path = str(updates['sqlite_path']).strip()
        if 'include_inactive' in updates and updates['include_inactive'] is not None:
            self.include_inactive = bool(updates['include_inactive'])
        if 'cache_ttl_seconds' in updates and updates['cache_ttl_seconds'] is not None:
            self.cache_ttl_seconds = max(0, int(updates['cache_ttl_seconds']))
        if 'table_mappings' in updates and updates['table_mappings'] is not None:
            merged_in = copy.deepcopy(self.table_mappings)
            raw_tm = updates['table_mappings']
            if isinstance(raw_tm, str) and raw_tm.strip():
                raw_tm = json.loads(raw_tm)
            if not isinstance(raw_tm, dict):
                raise ValueError('MASTER_DB_TABLES_JSON_MUST_BE_OBJECT')
            for k, v in raw_tm.items():
                if k in merged_in:
                    if not isinstance(v, dict):
                        raise ValueError('MASTER_DB_TABLE_MAPPING_INVALID')
                    merged_in[k].update(v)
            self.table_mappings = normalize_table_mappings(merged_in)
        if not 1 <= self.port <= 65535:
            raise ValueError('MASTER_DB_PORT_INVALID')

    def invalidate_cache(self) -> None:
        with self._lock:
            self._cached_docs = None
            self._last_fetch_ts = 0.0

    def _open_connection(self) -> Any:
        if self._connection_factory is not None:
            return self._connection_factory()
        if not self.is_configured():
            raise RuntimeError(f'MASTER_DB_NOT_CONFIGURED:{self.dialect}')

        if self.dialect == 'sqlite':
            uri = self._sqlite_file().as_uri() + '?mode=ro'
            conn = sqlite3.connect(uri, uri=True, timeout=float(self.connect_timeout))
            conn.execute('PRAGMA query_only=ON')
            conn.row_factory = sqlite3.Row
            return conn

        if self.dialect == 'mysql':
            pymysql = importlib.import_module('pymysql')
            pymysql_cursors = importlib.import_module('pymysql.cursors')
            return pymysql.connect(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database,
                charset='utf8mb4',
                autocommit=True,
                connect_timeout=self.connect_timeout,
                read_timeout=45,
                write_timeout=45,
                cursorclass=pymysql_cursors.DictCursor,
            )

        # Oracle: 优先尝试无需 Instant Client 的 `oracledb` (Thin 模式，兼容 Oracle 12c~23ai，Thick 模式兼容 11g)，回退 `cx_Oracle` (兼容 11g~19c)
        ora_mod = None
        for mod_name in ('oracledb', 'cx_Oracle'):
            try:
                ora_mod = importlib.import_module(mod_name)
                break
            except ImportError:
                continue
        if ora_mod is None:
            raise RuntimeError('ORACLE_DRIVER_NOT_INSTALLED:install python-oracledb or cx_Oracle')

        svc = self.service_name or self.database
        if self.sid and hasattr(ora_mod, 'makedsn'):
            dsn = ora_mod.makedsn(self.host, self.port, sid=self.sid)
        elif svc and hasattr(ora_mod, 'makedsn'):
            dsn = ora_mod.makedsn(self.host, self.port, service_name=svc)
        else:
            dsn = f'{self.host}:{self.port}/{svc or self.sid}'
        conn_kwargs: dict[str, Any] = {'user': self.user, 'password': self.password, 'dsn': dsn}
        if ora_mod.__name__ == 'oracledb':
            conn_kwargs['tcp_connect_timeout'] = float(self.connect_timeout)
        try:
            conn = ora_mod.connect(**conn_kwargs)
        except TypeError:
            conn = ora_mod.connect(user=self.user, password=self.password, dsn=dsn)
        if hasattr(conn, 'call_timeout'):
            try:
                conn.call_timeout = 45000
            except Exception:  # noqa: BLE001
                pass
        return conn

    @staticmethod
    def _fetchall_as_dicts(cur: Any) -> list[dict[str, Any]]:
        rows = cur.fetchall() or ()
        if not rows:
            return []
        first = rows[0]
        if isinstance(first, dict):
            return [dict(r) for r in rows]
        if hasattr(first, 'keys'):
            return [dict(r) for r in rows]
        desc = getattr(cur, 'description', None) or ()
        col_names = [str(d[0]).lower() for d in desc]
        return [{col_names[i]: r[i] for i in range(min(len(col_names), len(r)))} for r in rows]

    def probe_connection(self) -> dict[str, Any]:
        return self.copy_for_probe()._probe_connection()

    def _probe_connection(self) -> dict[str, Any]:
        """探测业务数据库连通性、服务端版本与四类主数据表的可读行数。"""
        t0 = time.perf_counter()
        conn = self._open_connection()
        try:
            cur = conn.cursor()
            try:
                if self.dialect == 'oracle':
                    cur.execute('SELECT BANNER AS ver FROM v$version WHERE ROWNUM <= 1')
                elif self.dialect == 'mysql':
                    cur.execute('SELECT VERSION() AS ver')
                else:
                    cur.execute('SELECT sqlite_version() AS ver')
                vrows = self._fetchall_as_dicts(cur)
                ver_str = str((vrows[0].get('ver') if vrows else '') or '')
            except Exception:  # noqa: BLE001
                ver_str = ''

            table_counts: dict[str, Any] = {}
            for etype in ENABLED_MASTER_TYPES:
                mp = self.table_mappings[etype]
                if not mp.get('enabled', True):
                    continue
                sql, params = build_select_sql(
                    self.dialect,
                    mp,
                    include_inactive=self.include_inactive,
                    max_rows=5,
                )
                cur.execute(sql, params)
                sample_rows = self._fetchall_as_dicts(cur)
                table_counts[etype] = {
                    'table': mp['table'],
                    'pk_column': mp['pk_column'],
                    'reachable': True,
                    'sample_count': len(sample_rows),
                }
            cur.close()
            return {
                'ok': True,
                'dialect': self.dialect,
                'server_version': ver_str,
                'tables': table_counts,
                'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
            }
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def fetch_all_documents(self, *, force_refresh: bool = False) -> dict[str, dict[str, dict[str, Any]]]:
        """按配置表结构与 `include_inactive` 规则从业务库拉取全部四类主数据文档（带可选短 TTL 缓存）。"""
        now = time.monotonic()
        with self._lock:
            if (
                not force_refresh
                and self._cached_docs is not None
                and self.cache_ttl_seconds > 0
                and (now - self._last_fetch_ts) < self.cache_ttl_seconds
            ):
                return copy.deepcopy(self._cached_docs)
            snapshot = self.copy_for_probe()
        docs_by_type = snapshot._fetch_all_documents()
        with self._lock:
            if snapshot.config_epoch != self._config_epoch:
                raise RuntimeError('MASTER_DB_CONFIG_CHANGED')
            self._cached_docs = docs_by_type
            self._last_fetch_ts = time.monotonic()
        return copy.deepcopy(docs_by_type)

    def _fetch_all_documents(self) -> dict[str, dict[str, dict[str, Any]]]:
        sync_date = datetime.now().strftime('%Y%m%d')
        docs_by_type: dict[str, dict[str, dict[str, Any]]] = {t: {} for t in ENABLED_MASTER_TYPES}
        conn = self._open_connection()
        try:
            cur = conn.cursor()
            try:
                for etype in ENABLED_MASTER_TYPES:
                    mp = self.table_mappings[etype]
                    if not mp.get('enabled', True):
                        continue
                    sql, params = build_select_sql(
                        self.dialect,
                        mp,
                        include_inactive=self.include_inactive,
                        max_rows=self.max_rows_per_type,
                    )
                    cur.execute(sql, params)
                    rows = self._fetchall_as_dicts(cur)
                    act_vals = mp.get('active_values') or ['1', 'active', 'ACTIVE', 'Y']
                    for r in rows:
                        doc = row_to_fuzzy_document(etype, r, active_values=act_vals, sync_date=sync_date)
                        if doc is not None:
                            docs_by_type[etype][doc['entity_id']] = doc
            finally:
                try:
                    cur.close()
                except Exception:  # noqa: BLE001
                    pass
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

        return docs_by_type

    def lookup_by_primary_key(self, entity_type: str, primary_key: str) -> dict[str, Any] | None:
        snapshot = self.copy_for_probe()
        result = snapshot._lookup_by_primary_key(entity_type, primary_key)
        if snapshot.config_epoch != self.config_epoch:
            raise RuntimeError('MASTER_DB_CONFIG_CHANGED')
        return result

    def _lookup_by_primary_key(self, entity_type: str, primary_key: str) -> dict[str, Any] | None:
        """直查模式：按行方业务库主键（`pk_column`）精确直查单条实体。"""
        et = str(entity_type or '').strip().lower()
        pk = str(primary_key or '').strip()
        if et not in ENABLED_MASTER_TYPES or not pk:
            return None
        mp = self.table_mappings[et]
        if not mp.get('enabled', True):
            return None
        sql, params = build_select_sql(
            self.dialect,
            mp,
            include_inactive=self.include_inactive,
            pk_filter=pk,
            max_rows=1,
        )
        conn = self._open_connection()
        try:
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                rows = self._fetchall_as_dicts(cur)
                if not rows:
                    return None
                return row_to_fuzzy_document(et, rows[0], active_values=mp.get('active_values'))
            finally:
                try:
                    cur.close()
                except Exception:  # noqa: BLE001
                    pass
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
