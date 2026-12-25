"""EsFuzzyService 定时调度、配置热更新、文件/流式/数据库主数据同步与状态快照 Mixin。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import itertools
import json
import logging
import os
from pathlib import Path
import sqlite3
import threading
import time

from huaxia.fuzzy_errors import EsResponseError, MasterRefreshError, fuzzy_error_response
from huaxia.master_db_source import normalize_source_mode
from .constants import (
    DAILY_SCHEDULE_GRACE_MINUTES,
    DEFAULT_STREAM_CHUNK_BYTES,
    ENABLED_ENTITY_TYPES,
    ENTITY_TYPE_ALIASES,
    ENTITY_TYPE_LABELS,
    ENTITY_TYPE_TO_FILE_KIND,
    FILE_KIND_TO_ENTITY_TYPE,
    LARGE_SYNC_STREAM_THRESHOLD_BYTES,
    STREAM_BULK_BATCH_UNITS,
)
from .sync_parser import (
    discover_sync_txt_files,
    expand_uploaded_sync_items,
    infer_file_kind_and_date,
    parse_es_sync_txt_content,
)
from .tokenizer import extract_entity_triplet
from .transport import (
    _track_index_writes,
    _url_origin_tuple,
    compute_next_scheduled_time,
    parse_sync_schedule,
    valid_es_index_name,
    validate_es_sync_dir,
    validate_outbound_http_url,
)


class EsFuzzySyncMixin:
    """定时同步调度、多源主数据同步、主键查询与 db_direct 后台刷新 Mixin。"""

    @staticmethod
    def _compute_dir_fingerprint(directory: Path, require_ok_file: bool = False) -> dict[str, tuple]:
        if not directory.is_dir():
            return {}
        discovered = discover_sync_txt_files(directory, require_ok_file=require_ok_file)
        fp: dict[str, tuple] = {}
        for kind, p in discovered.items():
            try:
                st = p.stat()
                fp[kind] = (p.name, st.st_size, st.st_mtime_ns, p.with_suffix('.ok').is_file())
            except OSError:
                continue
        return fp

    def start_auto_sync_scheduler(self) -> None:
        with self._lock:
            self._auto_start_scheduler = True
            if self._sched_thread is not None and self._sched_thread.is_alive():
                self._sched_wake.set()
                return
            self._sched_stop = False
            self._sched_wake.clear()
            t = threading.Thread(target=self._scheduler_loop, name='hx-es-auto-sync', daemon=True)
            self._sched_thread = t
            t.start()

    def stop_auto_sync_scheduler(self) -> None:
        with self._lock:
            self._sched_stop = True
            self._sched_wake.set()
            t = self._sched_thread
            self._sched_thread = None
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=1.5)

    def run_scheduled_sync_once(
        self,
        *,
        force: bool = False,
        now_dt: datetime | None = None,
        reason: str = 'scheduled',
    ) -> dict:
        """执行单次计划主数据同步：根据 `source_mode` 自动执行【数据库定时抽取 (MySQL/Oracle)】或【目录文件抓取】。"""
        now_str = (now_dt or datetime.now()).strftime('%Y-%m-%d %H:%M:%S')
        with self._lock:
            cur_mode = self.source_mode
            target_dir = self.sync_dir
            req_ok = self.require_ok_file
            push_rem = bool(self.es_base_url)

        if cur_mode in ('db_schedule', 'db_direct'):
            if not self.db_source.is_configured():
                with self._lock:
                    self._last_auto_sync_at = now_str
                    self._last_auto_sync_status = 'waiting_for_db_config'
                    self._last_auto_sync_detail = f'业务数据库尚未配置完成 ({self.db_source.dialect})'
                return {'triggered': False, 'status': 'waiting_for_db_config', 'source_mode': cur_mode}
            try:
                res_db = self.sync_from_database(push_remote=push_rem, force_refresh=True)
                with self._lock:
                    self._last_auto_sync_at = now_str
                    self._last_auto_sync_status = 'synced'
                    self._last_auto_sync_detail = f"[{reason}|DB:{self.db_source.dialect}] 抽取四类主数据共 {res_db['total_indexed']} 条"
                return {'triggered': True, 'status': 'synced', 'source_mode': cur_mode, 'result': res_db}
            except Exception as exc:
                with self._lock:
                    self._last_auto_sync_at = now_str
                    self._last_auto_sync_status = 'error'
                    self._last_auto_sync_detail = f'{type(exc).__name__}:{exc}'
                return {'triggered': False, 'status': 'error', 'source_mode': cur_mode, 'error': str(exc)}

        if target_dir is None or not target_dir.is_dir():
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'waiting_for_dir'
                self._last_auto_sync_detail = f'目录尚未就绪: {target_dir}'
            return {'triggered': False, 'status': 'waiting_for_dir', 'sync_dir': str(target_dir or '')}

        cur_fp = self._compute_dir_fingerprint(target_dir, require_ok_file=req_ok)
        if not cur_fp:
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'no_ready_files'
                self._last_auto_sync_detail = '目录内暂无符合条件或已带 .ok 的同步文件'
            return {'triggered': False, 'status': 'no_ready_files', 'sync_dir': str(target_dir)}

        with self._lock:
            unchanged = bool(self._last_dir_fingerprint and cur_fp == self._last_dir_fingerprint)
        if unchanged and not force:
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'unchanged_skipped'
                self._last_auto_sync_detail = f'文件未变化，跳过重复同步 ({len(cur_fp)} 类)'
            return {'triggered': False, 'status': 'unchanged_skipped', 'files_checked': len(cur_fp)}

        try:
            res = self.sync_from_directory(target_dir, push_remote=push_rem, require_ok_file=req_ok)
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'synced'
                self._last_auto_sync_detail = f"[{reason}] 同步 {res['files_synced']} 类文件，入库 {res['total_indexed']} 条"
            return {'triggered': True, 'status': 'synced', 'result': res}
        except Exception as exc:
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'error'
                self._last_auto_sync_detail = f'{type(exc).__name__}:{exc}'
            return {'triggered': False, 'status': 'error', 'error': str(exc)}

    def _poll_daily_schedule_once(
        self,
        now_dt: datetime | None = None,
        *,
        grace_minutes: int = DAILY_SCHEDULE_GRACE_MINUTES,
    ) -> bool:
        """检查当前时刻是否落在任一定点槽位 `[HH:MM, HH:MM + grace_minutes)` 宽限补跑窗口内；若该槽位尚未执行过则立即触发。"""
        now = now_dt or datetime.now()
        grace_delta = timedelta(minutes=max(1, int(grace_minutes)))
        due_slots: list[tuple[int, int, int, int, int]] = []
        with self._lock:
            cfg = dict(self._schedule_cfg)
            if not cfg.get('enabled') or cfg.get('mode') != 'daily':
                return False
            times = cfg.get('times') or []
            cutoff_date = (now - timedelta(days=7)).date()
            self._executed_daily_slots = {
                s for s in self._executed_daily_slots if datetime(s[0], s[1], s[2]).date() >= cutoff_date
            }
            for day_offset in (-1, 0):
                d = (now + timedelta(days=day_offset)).date()
                for hh, mm in times:
                    anchor = datetime(d.year, d.month, d.day, hh, mm, 0)
                    elapsed = now - anchor
                    if timedelta(0) <= elapsed < grace_delta:
                        slot_key = (d.year, d.month, d.day, hh, mm)
                        if slot_key not in self._executed_daily_slots:
                            due_slots.append(slot_key)
            if not due_slots:
                return False
            for sk in due_slots:
                self._executed_daily_slots.add(sk)
            self._last_daily_slot = due_slots[-1]

        last_hh, last_mm = due_slots[-1][3], due_slots[-1][4]
        # 每日定点槽位采用全量强制同步（force=True），确保即使上游原地覆盖同名同步文件也能完整刷入最新主数据
        self.run_scheduled_sync_once(
            force=True,
            now_dt=now,
            reason=f'daily@{last_hh:02d}:{last_mm:02d}',
        )
        return True

    def _scheduler_loop(self) -> None:
        while True:
            with self._lock:
                if self._sched_stop:
                    return
                cfg = dict(self._schedule_cfg)
            if not cfg.get('enabled'):
                self._sched_wake.wait(timeout=30.0)
                self._sched_wake.clear()
                continue

            if cfg.get('mode') == 'interval':
                wait_s = max(1.0, float(cfg.get('interval_seconds') or 60))
                woke = self._sched_wake.wait(timeout=wait_s)
                self._sched_wake.clear()
                if woke:
                    continue
                with self._lock:
                    if self._sched_stop or self._schedule_cfg.get('mode') != 'interval':
                        continue
                self.run_scheduled_sync_once(force=False, reason=f"interval@{cfg.get('schedule_raw')}")
            elif cfg.get('mode') == 'daily':
                self._poll_daily_schedule_once()
                self._sched_wake.wait(timeout=15.0)
                self._sched_wake.clear()

    def update_config(
        self,
        *,
        es_base_url: str | None = None,
        es_index: str | None = None,
        es_api_key: str | None = None,
        sync_dir: str | Path | None = None,
        sync_schedule: str | None = None,
        require_ok_file: bool | None = None,
        source_mode: str | None = None,
        master_db: dict | None = None,
    ) -> dict:
        new_sched = parse_sync_schedule(sync_schedule) if sync_schedule is not None else None
        new_src_mode = normalize_source_mode(source_mode) if source_mode is not None else None
        validated_es_url = (
            validate_outbound_http_url(es_base_url, allow_empty=True).rstrip('/')
            if es_base_url is not None
            else None
        )
        validated_sync_dir: Path | None = None
        clear_sync_dir = False
        if sync_dir is not None:
            s_raw = str(sync_dir)
            if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
                raise ValueError('ES_SYNC_DIR_FORBIDDEN')
            if s_raw.strip():
                validated_sync_dir = validate_es_sync_dir(s_raw)
            else:
                clear_sync_dir = True

        if es_index is not None and not isinstance(es_index, str):
            raise ValueError('ES_INDEX_INVALID')
        if isinstance(es_index, str) and es_index.strip() and not valid_es_index_name(es_index.strip()):
            # 索引名直接拼进请求路径，禁止借 `..`、`/`、`?`、`#` 携带 ApiKey 访问集群管理端点。
            raise ValueError('ES_INDEX_INVALID')
        if es_api_key is not None and not isinstance(es_api_key, str):
            raise ValueError('ES_API_KEY_INVALID')
        if master_db is not None and not isinstance(master_db, dict):
            raise ValueError('MASTER_DB_CONFIG_INVALID')
        with self._db_publish_lock, self._lock:
            # 所有其他入参已校验，先尝试提交完整的主数据配置，失败时不切换 ES。
            if master_db is not None:
                self.db_source.update_settings(master_db)
            self._db_config_epoch += 1
            old_origin = _url_origin_tuple(self.es_base_url)
            prev_es_url = self.es_base_url
            prev_es_index = self.es_index
            prev_source_mode = self.source_mode
            has_new_real_key = bool(
                es_api_key is not None
                and es_api_key.strip()
                and '...' not in es_api_key
                and not es_api_key.endswith('***')
            )
            if validated_es_url is not None:
                new_origin = _url_origin_tuple(validated_es_url)
                if validated_es_url and new_origin != old_origin and not has_new_real_key:
                    self.es_api_key = ''
                self.es_base_url = validated_es_url
            if es_index is not None and es_index.strip():
                self.es_index = es_index.strip()
            if es_api_key is not None and '...' not in es_api_key and not es_api_key.endswith('***'):
                self.es_api_key = es_api_key.strip()
            if validated_sync_dir is not None:
                if validated_sync_dir != self.sync_dir:
                    self.sync_dir = validated_sync_dir
                    self._last_dir_fingerprint = {}
            elif clear_sync_dir:
                self.sync_dir = None
                self._last_dir_fingerprint = {}
            if require_ok_file is not None:
                self.require_ok_file = bool(require_ok_file)
            if new_src_mode is not None:
                self.source_mode = new_src_mode
            if (
                self.es_base_url != prev_es_url
                or self.es_index != prev_es_index
                or self.source_mode != prev_source_mode
                or new_src_mode is not None
                or master_db is not None
            ):
                self._last_db_remote_digest = None
                self._last_remote_sync_status = {}
                self._last_db_direct_refresh_ts = 0.0
                self._last_db_refresh_started_ns = 0
                self._db_bg_retry_after = 0.0
            if new_sched is not None:
                self._schedule_cfg = new_sched
                self._last_daily_slot = None
                self._executed_daily_slots.clear()
            self._index_revision += 1
            should_start = bool(self._auto_start_scheduler and self._schedule_cfg.get('enabled'))
            self._sched_wake.set()
        self._query_cache.clear()
        self.circuit_breaker.reset()
        if should_start:
            self.start_auto_sync_scheduler()
        return self.status_snapshot()

    def sync_files_payload(
        self,
        files: list[dict],
        *,
        replace_type: bool = True,
        push_remote: bool = True,
        enforce_ok_file: bool | None = None,
    ) -> dict:
        """同步一组解析文件（支持直接上传 `.txt`、`.txt+.ok` 组合或整包 `.zip` 压缩包）。
        文件解析、远端 ES 批量写入、倒排构建与磁盘快照均在 `self._lock` 之外执行，绝不阻塞并发检索与 `/healthz`。
        """
        t0 = time.perf_counter()
        expanded_files, ok_markers = expand_uploaded_sync_items(files)
        if not expanded_files:
            raise ValueError('NO_VALID_SYNC_TXT_FILES_IN_UPLOAD')

        # 1. 纯 CPU 解析在锁外完成
        parsed_items: list[tuple[str, dict, dict[str, dict]]] = []
        parsed_summaries: list[dict] = []
        for item in expanded_files:
            fname = str(item.get('filename') or '').strip()
            raw_content = item.get('content', '')
            fkind = item.get('file_kind')
            sdate = item.get('sync_date')
            parsed = parse_es_sync_txt_content(raw_content, filename=fname, file_kind=fkind, sync_date=sdate)
            etype = parsed['entity_type']
            ok_present = bool(
                item.get('ok_file_present')
                or (parsed['file_kind'], parsed['sync_date']) in ok_markers
            )
            if enforce_ok_file is True and not ok_present:
                raise ValueError(f'SYNC_OK_FILE_MISSING:{fname}')
            parsed['ok_file_present'] = ok_present
            new_map = {d['entity_id']: d for d in parsed['documents']}
            meta_summary = {k: v for k, v in parsed.items() if k != 'documents'}
            parsed_items.append((etype, meta_summary, new_map))
            parsed_summaries.append(meta_summary)

        # 2. 串行化同步写操作（不占用检索读锁 self._lock）
        with self._sync_io_lock:
            with self._lock:
                staged_docs_by_type: dict[str, dict[str, dict]] = {
                    t: dict(self._docs[t]) for t in ENABLED_ENTITY_TYPES
                }
                existing_keys_by_type: dict[str, set[str]] = {
                    t: set(self._docs[t].keys()) for t in ENABLED_ENTITY_TYPES
                }
                has_remote = bool(self.es_base_url)

            allow_delete = (os.environ.get('ES_ALLOW_DELETE') or '').strip().lower() in ('1', 'true', 'yes', 'on')
            preserve_local = bool(self.preserve_existing and not allow_delete)
            staged_upserts_by_type: dict[str, dict[str, dict]] = {}
            staged_history: dict[str, dict] = {}
            touched_types: list[str] = []
            now_iso = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
            for etype, meta_summary, new_map in parsed_items:
                if etype not in touched_types:
                    touched_types.append(etype)
                if replace_type and not preserve_local:
                    staged_docs_by_type[etype] = new_map
                    staged_upserts_by_type[etype] = new_map
                else:
                    staged_docs_by_type[etype].update(new_map)
                    staged_upserts_by_type.setdefault(etype, {}).update(new_map)
                staged_history[etype] = {**meta_summary, 'synced_at': now_iso}

            all_new_docs: list[dict] = []
            delete_ids: list[str] = []
            for etype in touched_types:
                if replace_type and not preserve_local:
                    old_ids = existing_keys_by_type[etype] - set(staged_docs_by_type[etype].keys())
                    delete_ids.extend(sorted(old_ids))
                all_new_docs.extend(staged_upserts_by_type.get(etype, {}).values())

            # 3. 远端 ES HTTP _bulk 推送与本地倒排索引构建均在 self._lock 外完成
            remote_result = {'mode': 'local_index_only'}
            if push_remote and has_remote:
                remote_result = {'mode': 'es_http_bulk', **self._push_docs_to_remote_es(all_new_docs, delete_ids)}

            staged_inv: dict[str, dict] = {
                etype: self._build_inverted_index(staged_docs_by_type[etype], etype, has_remote_es=has_remote)
                for etype in touched_types
            }

            # 4. 微秒级原子引用切换
            snapshot_payload: dict | None = None
            with self._lock:
                for etype in touched_types:
                    self._docs[etype] = staged_docs_by_type[etype]
                    self._inv[etype] = staged_inv[etype]
                    self._remote_counts[etype] = len(staged_docs_by_type[etype])
                    self._remote_previews[etype] = list(staged_docs_by_type[etype].values())[:16]
                self._sync_history.update(staged_history)
                self._last_remote_sync_status = remote_result
                self._index_revision += 1
                if self.storage_path:
                    snapshot_payload = self._build_local_snapshot_payload()
            self._query_cache.clear()
            if snapshot_payload is not None:
                self._write_local_snapshot_payload(snapshot_payload)

        return {
            'ok': True,
            'driver': 'es-http' if self.es_base_url else 'es-local-index',
            'es_index': self.es_index,
            'files_synced': len(parsed_summaries),
            'ok_markers_seen': len(ok_markers),
            'total_indexed': sum(s['indexed_count'] for s in parsed_summaries),
            'total_rejected': sum(s['rejected_count'] for s in parsed_summaries),
            'files': parsed_summaries,
            'remote_es': remote_result,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
            'counts_by_type': self.counts_by_type(),
        }

    @_track_index_writes
    def _stream_sync_directory_to_remote_es(
        self,
        discovered: dict[str, Path],
        *,
        require_ok_file: bool = False,
        chunk_bytes: int = DEFAULT_STREAM_CHUNK_BYTES,
    ) -> dict:
        """针对行内超大生产主数据文件（如 241MB / 380万+行）的低内存流式分块同步：
        按 chunk_bytes 二进制流式切行、每 5000 条原子动作单元直接提交远端 ES `_bulk`，常驻内存稳定 < 100MB，杜绝 12GB OOM。
        """
        t0 = time.perf_counter()
        eff_chunk = max(256, int(chunk_bytes or DEFAULT_STREAM_CHUNK_BYTES))
        ok_seen = 0
        for kind, path in discovered.items():
            has_ok = path.with_suffix('.ok').is_file()
            if has_ok:
                ok_seen += 1
            elif require_ok_file:
                raise ValueError(f'SYNC_OK_FILE_MISSING:{path.name}')

        idx_state = self.ensure_remote_index()
        parsed_summaries: list[dict] = []
        staged_history: dict[str, dict] = {}
        staged_counts: dict[str, int] = {}
        staged_previews: dict[str, list[dict]] = {}
        total_bulk_actions = 0

        def _flush_units(units: list[str]) -> None:
            nonlocal total_bulk_actions
            if not units:
                return
            payload = ('\n'.join(units) + '\n').encode('utf-8')
            resp = self._es_request('/_bulk', body=payload, method='POST', content_type='application/x-ndjson')
            if resp.get('errors'):
                raise RuntimeError('ELASTICSEARCH_BULK_PARTIAL_ERROR')
            total_bulk_actions += len(units)
            units.clear()

        for kind, path in discovered.items():
            _, resolved_date = infer_file_kind_and_date(path.name, explicit_kind=kind)
            etype = FILE_KIND_TO_ENTITY_TYPE[kind]
            has_ok = path.with_suffix('.ok').is_file()
            seen_id_digests: set[bytes] = set()
            file_total_lines = 0
            file_indexed = 0
            file_rejected = 0
            file_rejected_rows: list[dict] = []
            skipped_hdr = False
            first_non_empty_checked = False
            preview_docs: list[dict] = []
            pending_units: list[str] = []

            with path.open('rb') as fp:
                rem = b''
                while True:
                    buf = fp.read(eff_chunk)
                    if not buf:
                        raw_block = rem
                        rem = b''
                    else:
                        merged = rem + buf
                        nl_pos = merged.rfind(b'\n')
                        if nl_pos < 0:
                            rem = merged
                            continue
                        raw_block = merged[: nl_pos + 1]
                        rem = merged[nl_pos + 1 :]

                    if raw_block:
                        # 仅首块允许剥离表头；后续块若首行碰巧同名也不误跳过，因此前置一行注释哑元行隔离行号1判断
                        parse_in = raw_block if not first_non_empty_checked else (b'#_chunk\n' + raw_block)
                        part = parse_es_sync_txt_content(
                            parse_in,
                            filename=path.name,
                            file_kind=kind,
                            sync_date=resolved_date,
                        )
                        if not first_non_empty_checked and (part['total_lines'] > 0 or part['skipped_header']):
                            first_non_empty_checked = True
                            skipped_hdr = bool(part['skipped_header'])
                        file_total_lines += part['total_lines']
                        file_rejected += part['rejected_count']
                        if len(file_rejected_rows) < 50 and part['rejected_rows']:
                            file_rejected_rows.extend(part['rejected_rows'][: 50 - len(file_rejected_rows)])

                        for doc in part['documents']:
                            eid = doc['entity_id']
                            digest = hashlib.blake2b(eid.encode('utf-8'), digest_size=8).digest()
                            if digest not in seen_id_digests:
                                seen_id_digests.add(digest)
                                file_indexed += 1
                            if len(preview_docs) < 16:
                                preview_docs.append(doc)
                            meta_json = json.dumps({'index': {'_index': self.es_index, '_id': eid}}, ensure_ascii=False)
                            doc_json = json.dumps(doc, ensure_ascii=False)
                            pending_units.append(f'{meta_json}\n{doc_json}')
                            if len(pending_units) >= STREAM_BULK_BATCH_UNITS:
                                _flush_units(pending_units)

                    if not buf and not rem:
                        break

            _flush_units(pending_units)
            seen_id_digests.clear()

            summary = {
                'file_kind': kind,
                'entity_type': etype,
                'entity_type_label': ENTITY_TYPE_LABELS[etype],
                'sync_date': resolved_date,
                'filename': path.name,
                'total_lines': file_total_lines,
                'skipped_header': skipped_hdr,
                'indexed_count': file_indexed,
                'rejected_count': file_rejected,
                'rejected_rows': file_rejected_rows,
                'ok_file_present': has_ok,
            }
            parsed_summaries.append(summary)
            staged_history[etype] = {
                **summary,
                'synced_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            }
            staged_counts[etype] = file_indexed
            staged_previews[etype] = preview_docs

        self._es_request(f'/{self.es_index}/_refresh', body=b'', method='POST')
        remote_result = {
            'mode': 'es_http_stream_bulk',
            'index_status': idx_state,
            'bulk_actions': total_bulk_actions,
            'bulk_indexed': sum(s['indexed_count'] for s in parsed_summaries),
            'bulk_deleted': 0,
        }

        snapshot_payload: dict | None = None
        with self._lock:
            for etype, cnt in staged_counts.items():
                # 释放该类型超大本地内存字典，完全交由远端 ES 集群检索，仅保留计数与抽样预览供页面展示
                self._docs[etype] = {}
                self._inv[etype] = self._empty_inverted_index()
                self._remote_counts[etype] = cnt
                self._remote_previews[etype] = staged_previews.get(etype, [])
            self._sync_history.update(staged_history)
            self._last_remote_sync_status = remote_result
            self._index_revision += 1
            if self.storage_path:
                snapshot_payload = self._build_local_snapshot_payload()
        self._query_cache.clear()
        if snapshot_payload is not None:
            self._write_local_snapshot_payload(snapshot_payload)

        return {
            'ok': True,
            'driver': 'es-http',
            'es_index': self.es_index,
            'files_synced': len(parsed_summaries),
            'ok_markers_seen': ok_seen,
            'total_indexed': sum(s['indexed_count'] for s in parsed_summaries),
            'total_rejected': sum(s['rejected_count'] for s in parsed_summaries),
            'files': parsed_summaries,
            'remote_es': remote_result,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
            'counts_by_type': self.counts_by_type(),
        }

    def sync_from_directory(
        self,
        directory: Path | None = None,
        *,
        target_date: str | None = None,
        push_remote: bool = True,
        require_ok_file: bool = False,
        stream_chunk_bytes: int | None = None,
    ) -> dict:
        raw_target = directory if directory is not None else self.sync_dir
        target_dir = validate_es_sync_dir(raw_target) if raw_target is not None else None
        if target_dir is None or not target_dir.is_dir():
            raise FileNotFoundError(f'ES_SYNC_DIR_NOT_FOUND:{target_dir}')
        discovered = discover_sync_txt_files(target_dir, target_date=target_date, require_ok_file=require_ok_file)
        if not discovered:
            raise FileNotFoundError(f'NO_SYNC_TXT_FILES_FOUND_IN:{target_dir}')

        total_bytes = sum(p.stat().st_size for p in discovered.values())
        if push_remote and self.es_base_url and (stream_chunk_bytes is not None or total_bytes > LARGE_SYNC_STREAM_THRESHOLD_BYTES):
            res = self._stream_sync_directory_to_remote_es(
                discovered,
                require_ok_file=require_ok_file,
                chunk_bytes=stream_chunk_bytes or DEFAULT_STREAM_CHUNK_BYTES,
            )
            with self._lock:
                self._last_dir_fingerprint = self._compute_dir_fingerprint(target_dir, require_ok_file=require_ok_file)
            return res

        files_payload = [
            {
                'filename': path.name,
                'content': path.read_bytes(),
                'file_kind': kind,
                'ok_file_present': path.with_suffix('.ok').is_file(),
            }
            for kind, path in discovered.items()
        ]
        res = self.sync_files_payload(
            files_payload,
            replace_type=True,
            push_remote=push_remote,
            enforce_ok_file=require_ok_file,
        )
        with self._lock:
            self._last_dir_fingerprint = self._compute_dir_fingerprint(target_dir, require_ok_file=require_ok_file)
        return res

    def sync_from_database(
        self,
        *,
        push_remote: bool = True,
        force_refresh: bool = True,
        _for_match: bool = False,
    ) -> dict:
        """从行方配置的业务数据库（MySQL / Oracle / SQLite）抽取四类主数据并构建模糊匹配与业务主键索引。
        DB 读取、远端 ES _bulk、倒排索引构建与快照写盘全部在 `self._lock` 外完成，避免阻塞并发检索。
        """
        t0 = time.perf_counter()
        with self._lock:
            source = self.db_source
            config_epoch = self._db_config_epoch
            source_epoch = getattr(source, 'config_epoch', None)

        def check_generation():
            if (config_epoch != self._db_config_epoch or source is not self.db_source
                    or source_epoch != getattr(source, 'config_epoch', None)):
                raise RuntimeError('MASTER_DB_CONFIG_CHANGED')

        docs_by_type = source.fetch_all_documents(force_refresh=force_refresh)
        now_iso = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        sync_date = datetime.now().strftime('%Y%m%d')

        with self._sync_io_lock:
            with self._lock:
                check_generation()
                existing_docs_by_type = {t: dict(self._docs[t]) for t in ENABLED_ENTITY_TYPES}
                existing_keys_by_type = {t: set(existing_docs_by_type[t].keys()) for t in ENABLED_ENTITY_TYPES}
                remote_url = self.es_base_url
                remote_index = self.es_index
                has_remote = bool(remote_url)

            allow_delete = (os.environ.get('ES_ALLOW_DELETE') or '').strip().lower() in ('1', 'true', 'yes', 'on')
            preserve_local = bool(self.preserve_existing and not allow_delete)

            merged_docs_by_type: dict[str, dict[str, dict]] = {}
            all_new_docs: list[dict] = []
            delete_ids: list[str] = []
            for etype in ENABLED_ENTITY_TYPES:
                new_map = dict(docs_by_type.get(etype) or {})
                if preserve_local:
                    merged = dict(existing_docs_by_type[etype])
                    merged.update(new_map)
                    merged_docs_by_type[etype] = merged
                else:
                    merged_docs_by_type[etype] = new_map
                    old_ids = existing_keys_by_type[etype] - set(new_map.keys())
                    delete_ids.extend(sorted(old_ids))
                all_new_docs.extend(new_map.values())

            # P1-19 / P1-C3: 后台 SWR 刷新时计算包含目标索引与文档核心字段(primary_key/aliases/codes/metadata)的完整指纹，
            # 仅当目标集群/索引与全部业务主数据完全一致时才跳过无意义的远端 ES /_bulk?refresh=true
            db_digest = None
            if push_remote and has_remote:
                h_db = hashlib.sha256()
                h_db.update(f"{remote_url}|{remote_index}\n".encode('utf-8'))
                for etype in ENABLED_ENTITY_TYPES:
                    for eid in sorted(merged_docs_by_type[etype]):
                        doc = merged_docs_by_type[etype][eid]
                        aliases_s = json.dumps(doc.get('aliases') or [], ensure_ascii=False, separators=(',', ':'))
                        codes_s = json.dumps(doc.get('codes') or [], ensure_ascii=False, separators=(',', ':'))
                        meta_raw = doc.get('metadata') if isinstance(doc.get('metadata'), dict) else {}
                        meta_s = json.dumps(meta_raw, ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str)
                        h_db.update(
                            f"{etype}|{eid}|{doc.get('primary_key','')}|{doc.get('name','')}|{doc.get('short_name','')}|"
                            f"{doc.get('code','')}|{aliases_s}|{codes_s}|{meta_s}|"
                            f"{doc.get('active',True)}|{doc.get('reviewed',True)}\n".encode('utf-8')
                        )
                db_digest = h_db.hexdigest()

            remote_result = {'mode': 'local_index_only'}
            skip_unchanged_bulk = bool(
                not force_refresh
                and _for_match
                and push_remote
                and has_remote
                and db_digest
                and not delete_ids
                and db_digest == getattr(self, '_last_db_remote_digest', None)
                and isinstance(self._last_remote_sync_status, dict)
                and self._last_remote_sync_status.get('mode') in ('es_http_bulk', 'es_http_bulk_unchanged')
            )
            if skip_unchanged_bulk:
                remote_result = {'mode': 'es_http_bulk_unchanged', 'skipped': True, 'indexed': 0}
            elif push_remote and has_remote:
                respect_cb = bool(_for_match and getattr(getattr(self, '_match_tls', None), 'db_refresh_respect_cb', False))
                cb = self.circuit_breaker if respect_cb else None
                push_permit = None
                if cb is not None:
                    push_permit = cb.acquire_permit()
                    if push_permit is None:
                        err = EsResponseError('ES_CIRCUIT_OPEN')
                        err._cb_recorded = True
                        raise err
                try:
                    options = {'_for_match': True} if _for_match else {}
                    with self._db_publish_lock:
                        check_generation()
                        remote_result = {'mode': 'es_http_bulk', **self._push_docs_to_remote_es(all_new_docs, delete_ids, **options)}
                    self._last_db_remote_digest = db_digest
                    if cb is not None and push_permit is not None:
                        push_permit.finish(cb.record_success)
                except (OSError, http.client.HTTPException, RuntimeError, json.JSONDecodeError, UnicodeDecodeError) as exc:
                    if not _for_match:
                        raise
                    # 直查的数据库读取已经成功，后续 ES 写入失败不能记作数据库故障。
                    mapped_exc: Exception
                    if isinstance(exc, EsResponseError):
                        mapped_exc = exc
                    elif isinstance(exc, RuntimeError):
                        if exc.args != ('ELASTICSEARCH_BULK_PARTIAL_ERROR',):
                            raise
                        mapped_exc = EsResponseError('ES_BULK_ERROR')
                    elif isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError)):
                        mapped_exc = EsResponseError('ES_INVALID_RESPONSE')
                    else:
                        _, detail = fuzzy_error_response(exc)
                        mapped_exc = EsResponseError(detail['reason'], detail.get('upstream_status'))
                    if cb is not None and push_permit is not None:
                        reason = getattr(mapped_exc, 'reason', '')
                        if reason != 'ES_CIRCUIT_OPEN':
                            push_permit.finish(cb.record_failure, reason, probe_owned=push_permit.probe)
                        mapped_exc._cb_recorded = True
                    if mapped_exc is exc:
                        raise
                    raise mapped_exc from exc
                finally:
                    if cb is not None and push_permit is not None and push_permit.probe and not push_permit.settled:
                        push_permit.finish(cb.release_probe, owned=True)

            staged_inv = {
                etype: self._build_inverted_index(merged_docs_by_type[etype], etype, has_remote_es=has_remote)
                for etype in ENABLED_ENTITY_TYPES
            }

            snapshot_payload: dict | None = None
            with self._lock:
                check_generation()
                for etype in ENABLED_ENTITY_TYPES:
                    final_map = merged_docs_by_type[etype]
                    self._docs[etype] = final_map
                    self._inv[etype] = staged_inv[etype]
                    self._remote_counts[etype] = len(final_map)
                    self._remote_previews[etype] = list(final_map.values())[:16]
                    self._sync_history[etype] = {
                        'entity_type': etype,
                        'entity_type_label': ENTITY_TYPE_LABELS[etype],
                        'filename': f"db://{self.db_source.dialect}/{self.db_source.table_mappings[etype]['table']}",
                        'sync_date': sync_date,
                        'indexed_count': len(final_map),
                        'synced_at': now_iso,
                    }
                self._last_remote_sync_status = remote_result
                self._last_db_direct_refresh_ts = time.monotonic()
                self._index_revision += 1
                if self.storage_path:
                    snapshot_payload = self._build_local_snapshot_payload()
            self._query_cache.clear()
            if snapshot_payload is not None:
                self._write_local_snapshot_payload(snapshot_payload)

        counts = self.counts_by_type()
        return {
            'ok': True,
            'source_mode': self.source_mode,
            'dialect': self.db_source.dialect,
            'driver': 'es-http' if self.es_base_url else f'db-{self.db_source.dialect}',
            'es_index': self.es_index,
            'files_synced': len(ENABLED_ENTITY_TYPES),
            'total_indexed': sum(counts.values()),
            'counts_by_type': counts,
            'remote_sync': remote_result,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def lookup_by_primary_key(self, entity_type: str, primary_key: str) -> dict | None:
        """按行方业务库主键查询主数据实体（`db_direct` 模式下直查业务库，其余模式查已同步本地主数据索引）。"""
        et = ENTITY_TYPE_ALIASES.get(str(entity_type or '').strip(), str(entity_type or '').strip().lower())
        pk = str(primary_key or '').strip()
        if et not in ENABLED_ENTITY_TYPES or not pk:
            return None
        if self.source_mode == 'db_direct' and self.db_source.is_configured():
            doc = self.db_source.lookup_by_primary_key(et, pk)
            if doc is not None:
                full_n, short_n, code_v = extract_entity_triplet(doc, et)
                return {
                    'entity_id': doc['entity_id'],
                    'primary_key': doc.get('primary_key') or pk,
                    'entity_type': et,
                    'entity_type_label': ENTITY_TYPE_LABELS[et],
                    'full_name': full_n,
                    'short_name': short_n,
                    'code': code_v,
                    'active': bool(doc.get('active', True)),
                    'source_mode': 'db_direct',
                }
        with self._lock:
            dmap = self._docs.get(et) or {}
            cand = dmap.get(f'{et}:{pk}') or dmap.get(pk)
            if cand is None:
                inv = self._inv.get(et) or {}
                by_pk = inv.get('by_pk') or {}
                doc_list = inv.get('doc_list') or []
                p_idx = by_pk.get(pk)
                if p_idx is not None and 0 <= p_idx < len(doc_list):
                    cand = doc_list[p_idx]
            if cand is None:
                for d in dmap.values():
                    dpk = str(d.get('primary_key') or (d.get('metadata') or {}).get('primary_key') or d.get('code') or '')
                    if dpk == pk:
                        cand = d
                        break
            if cand is None:
                return None
            full_n, short_n, code_v = extract_entity_triplet(cand, et)
            return {
                'entity_id': cand['entity_id'],
                'primary_key': str(cand.get('primary_key') or (cand.get('metadata') or {}).get('primary_key') or code_v or cand['entity_id']),
                'entity_type': et,
                'entity_type_label': ENTITY_TYPE_LABELS[et],
                'full_name': full_n,
                'short_name': short_n,
                'code': code_v,
                'active': bool(cand.get('active', True)),
                'source_mode': self.source_mode,
            }

    def counts_by_type(self) -> dict[str, int]:
        with self._lock:
            out: dict[str, int] = {}
            for t in ENABLED_ENTITY_TYPES:
                local_n = len(self._docs[t])
                out[t] = local_n if local_n > 0 else (self._remote_counts.get(t, 0) if self.es_base_url else 0)
            return out

    def status_snapshot(self, preview_per_type: int = 8) -> dict:
        with self._lock:
            counts = self.counts_by_type()
            previews: dict[str, list[dict]] = {}
            for t in ENABLED_ENTITY_TYPES:
                if self._docs[t]:
                    items = list(itertools.islice(self._docs[t].values(), preview_per_type))
                else:
                    items = (self._remote_previews.get(t, []) if self.es_base_url else [])[:preview_per_type]
                previews[t] = [
                    {
                        'entity_id': d['entity_id'],
                        'primary_key': str(d.get('primary_key') or (d.get('metadata') or {}).get('primary_key') or d.get('code') or d['entity_id']),
                        'entity_type': t,
                        'entity_type_label': ENTITY_TYPE_LABELS[t],
                        'full_name': d['name'],
                        'short_name': d.get('short_name', ''),
                        'code': d.get('code', ''),
                        'sync_date': d.get('sync_date', ''),
                        'source_file': d.get('source_file', ''),
                    }
                    for d in items
                ]
            return {
                'driver': 'es-http' if self.es_base_url else (f'db-direct-{self.db_source.dialect}' if self.source_mode == 'db_direct' and self.db_source.is_configured() else 'es-local-index'),
                'source_mode': self.source_mode,
                'master_db': self.db_source.public_config_snapshot(),
                'es_base_url': self.es_base_url,
                'es_index': self.es_index,
                'es_api_key_configured': bool(self.es_api_key),
                'search_timeout_seconds': self.es_timeout if self.es_base_url else None,
                'preserve_existing': self.preserve_existing,
                'sync_dir': str(self.sync_dir) if self.sync_dir else '',
                'sync_scheduler': {
                    'enabled': bool(self._schedule_cfg.get('enabled')),
                    'mode': self._schedule_cfg.get('mode', 'off'),
                    'schedule_raw': self._schedule_cfg.get('schedule_raw', ''),
                    'schedule_label': self._schedule_cfg.get('schedule_label', '手动触发'),
                    'require_ok_file': self.require_ok_file,
                    'next_scheduled_at': compute_next_scheduled_time(self._schedule_cfg),
                    'last_auto_sync_at': self._last_auto_sync_at,
                    'last_auto_sync_status': self._last_auto_sync_status,
                    'last_auto_sync_detail': self._last_auto_sync_detail,
                },
                'enabled_types': [
                    {'code': t, 'label': ENTITY_TYPE_LABELS[t], 'file_pattern': f'hx_yingmi_{ENTITY_TYPE_TO_FILE_KIND[t]}_es_sync_${{yyyymmdd}}.txt'}
                    for t in ENABLED_ENTITY_TYPES
                ],
                'enabled_fields': [
                    {'code': 'name', 'label': '全称'},
                    {'code': 'alias', 'label': '简称'},
                    {'code': 'code', 'label': '代码'},
                ],
                'counts_by_type': counts,
                'total_documents': sum(counts.values()),
                'sync_history': self._sync_history,
                'remote_sync': self._last_remote_sync_status,
                'circuit_breaker': self.circuit_breaker.snapshot(),
                'previews': previews,
            }

    def _db_direct_refresh_needed(self) -> bool:
        if self.source_mode != 'db_direct' or not self.db_source.is_configured():
            return False
        ttl = self.db_source.cache_ttl_seconds
        return (
            (ttl == 0)
            or (self._last_db_direct_refresh_ts <= 0.0)
            or ((time.monotonic() - self._last_db_direct_refresh_ts) >= ttl)
        )

    def _run_db_direct_sync(self, *, force_refresh: bool, respect_circuit_breaker: bool = False) -> None:
        tls = self.__dict__.setdefault('_match_tls', threading.local())
        prev_cb = getattr(tls, 'db_refresh_respect_cb', False)
        tls.db_refresh_respect_cb = bool(respect_circuit_breaker)
        try:
            self.sync_from_database(
                push_remote=bool(self.es_base_url),
                force_refresh=force_refresh,
                _for_match=True,
            )
        except (OSError, http.client.HTTPException, sqlite3.Error, ImportError) as exc:
            raise MasterRefreshError('MASTER_REFRESH_FAILED') from exc
        except Exception as exc:
            if exc.args == ('MASTER_DB_CONFIG_CHANGED',):
                raise MasterRefreshError('MASTER_DB_CONFIG_CHANGED') from exc
            if type(exc).__module__.split('.')[0] in ('pymysql', 'oracledb', 'cx_Oracle'):
                raise MasterRefreshError('MASTER_REFRESH_FAILED') from exc
            raise
        finally:
            tls.db_refresh_respect_cb = prev_cb

    def _ensure_db_direct_fresh(self, *, respect_circuit_breaker: bool = False) -> None:
        """数据库直查模式下的单飞 / 非阻塞 stale-while-revalidate / TTL=0 并发合流刷新。"""
        if not self._db_direct_refresh_needed():
            return
        ttl = self.db_source.cache_ttl_seconds
        state_lock = self.__dict__.setdefault('_db_refresh_state_lock', threading.Lock())

        # 热态 TTL 过期（已有可用内存索引且 ttl > 0）：采用 stale-while-revalidate，
        # 立即使用当前不可变索引服务本次请求，同时仅拉起单个后台守护线程异步刷新。
        if ttl > 0 and self._last_db_direct_refresh_ts > 0.0:
            with state_lock:
                if not self._db_direct_refresh_needed():
                    return
                if getattr(self, '_db_refresh_in_progress', False):
                    return
                if time.monotonic() < getattr(self, '_db_bg_retry_after', 0.0):
                    return
                self._db_refresh_in_progress = True
                refresh_epoch = self._db_config_epoch

            def _bg_swr_refresh() -> None:
                try:
                    with self._db_refresh_lock:
                        if not self._db_direct_refresh_needed():
                            return
                        refresh_start_ns = time.monotonic_ns()
                        self._run_db_direct_sync(
                            force_refresh=False,
                            respect_circuit_breaker=respect_circuit_breaker,
                        )
                        with self._lock:
                            if refresh_epoch == self._db_config_epoch:
                                self._last_db_refresh_started_ns = refresh_start_ns
                                self._db_bg_retry_after = 0.0
                except Exception as exc:  # noqa: BLE001
                    with self._lock:
                        if refresh_epoch == self._db_config_epoch:
                            self._db_bg_retry_after = time.monotonic() + min(5.0, max(0.5, ttl * 0.25))
                    logging.getLogger('huaxia.es_sync_fuzzy').warning(
                        '[ES_FUZZY] db_direct background refresh failed: %s',
                        type(exc).__name__,
                    )
                finally:
                    with state_lock:
                        self._db_refresh_in_progress = False

            try:
                threading.Thread(target=_bg_swr_refresh, name='es-db-direct-swr', daemon=True).start()
            except Exception:
                with state_lock:
                    self._db_refresh_in_progress = False
            return

        # 冷启动（尚无已加载索引）或 ttl == 0（显式同步直查）：
        # 记录进入时间 t_enter_ns；ttl == 0 下若等待锁期间已有晚于 t_enter_ns 启动的刷新完成，直接复用其结果合流，
        # 避免 N 个并发线程串行触发 N 次 4 表全量重装。
        t_enter_ns = time.monotonic_ns()
        with self._db_refresh_lock:
            if not self._db_direct_refresh_needed():
                return
            if ttl == 0 and getattr(self, '_last_db_refresh_started_ns', 0) > t_enter_ns:
                return
            refresh_start_ns = time.monotonic_ns()
            refresh_epoch = self._db_config_epoch
            self._run_db_direct_sync(
                force_refresh=(ttl == 0),
                respect_circuit_breaker=respect_circuit_breaker,
            )
            with self._lock:
                if refresh_epoch == self._db_config_epoch:
                    self._last_db_refresh_started_ns = refresh_start_ns

    def _include_inactive_docs(self) -> bool:
        return bool(self.source_mode in ('db_schedule', 'db_direct') and self.db_source.include_inactive)
