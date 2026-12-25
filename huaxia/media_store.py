"""对话附件转存（POST /v1/files）：外部 IM 采集端把聊天里的图片、语音、视频、文件原样转发到这里。

- 请求体：原始字节（?name=&type=），或 multipart/form-data（字段 file，其余字段 name/type/self_id/message_id 可选）；
- 存储：按 sha256 内容寻址 `<root>/<sha[:2]>/<sha>`，旁挂 `<sha>.json` 元数据；file_id = sha256；
- 类型：image / record / video / file，未给出时按 MIME 与文件头推断。
"""
from __future__ import annotations

from datetime import datetime, timezone
from email import policy
from email.parser import BytesParser
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import threading

FILE_TYPES = ('image', 'record', 'video', 'file')
_SHA_RE = re.compile(r'^[a-f0-9]{64}$')


class FileUploadError(ValueError):
    """上传不合法。status 为 HTTP 状态码，str(exc) 为错误码；校验失败时 payload 带原子退回信令。"""

    def __init__(self, code: str, status: int = 422, *, payload: dict | None = None) -> None:
        super().__init__(code)
        self.status = status
        self.payload = payload


def _sniff_type(data: bytes) -> tuple[str | None, str]:
    head = data[:16]
    if head.startswith(b'\x89PNG\r\n\x1a\n'):
        return 'image', 'image/png'
    if head.startswith(b'\xff\xd8\xff'):
        return 'image', 'image/jpeg'
    if head[:6] in (b'GIF87a', b'GIF89a'):
        return 'image', 'image/gif'
    if head.startswith(b'BM'):
        return 'image', 'image/bmp'
    if head[:4] == b'RIFF' and head[8:12] == b'WEBP':
        return 'image', 'image/webp'
    if head.startswith(b'#!AMR'):
        return 'record', 'audio/amr'
    if head.startswith(b'#!SILK') or head.startswith(b'\x02#!SILK'):
        return 'record', 'audio/silk'
    if head.startswith(b'ID3') or head.startswith(b'OggS') or (head[:4] == b'RIFF' and head[8:12] == b'WAVE'):
        return 'record', 'audio/mpeg' if head.startswith(b'ID3') else ('audio/ogg' if head.startswith(b'OggS') else 'audio/wav')
    if head[4:8] == b'ftyp':
        return 'video', 'video/mp4'
    if head.startswith(b'%PDF'):
        return 'file', 'application/pdf'
    return None, ''


def infer_file_type(mime: str, name: str, data: bytes) -> tuple[str, str]:
    sniffed, sniff_mime = _sniff_type(data)
    m = (mime or '').split(';', 1)[0].strip().lower()
    if m.startswith('image/'):
        return 'image', m
    if m.startswith('audio/'):
        return 'record', m
    if m.startswith('video/'):
        return 'video', m
    if sniffed:
        return sniffed, sniff_mime
    ext = os.path.splitext(name or '')[1].lower()
    if ext in ('.png', '.jpg', '.jpeg', '.gif', '.bmp', '.webp'):
        return 'image', m or 'image/' + ext[1:].replace('jpg', 'jpeg')
    if ext in ('.amr', '.silk', '.mp3', '.wav', '.ogg', '.m4a'):
        return 'record', m or 'application/octet-stream'
    if ext in ('.mp4', '.mov', '.avi', '.mkv'):
        return 'video', m or 'application/octet-stream'
    return 'file', m if m and m != 'application/octet-stream' else (sniff_mime or 'application/octet-stream')


def _clean_name(name: str) -> str:
    base = re.split(r'[\\/]', str(name or ''))[-1].strip()
    base = ''.join(ch for ch in base if ord(ch) >= 32 and ch != '\x7f')
    return base[:255]


def _normalize_expected_sha256(raw: str | None) -> str:
    val = str(raw or '').strip().lower()
    if not val:
        return ''
    if val.startswith('sha256:'):
        val = val[7:].strip()
    if not _SHA_RE.match(val):
        raise FileUploadError(
            'FILE_SHA256_INVALID',
            422,
            payload={
                'accepted': False,
                'status': 'atomic_rollback',
                'atomic_rollback': True,
                'retryable': True,
                'action': 'REUPLOAD_FILE',
                'error': 'FILE_SHA256_INVALID',
            },
        )
    return val


def _normalize_expected_size(raw: str | None) -> int | None:
    val = str(raw or '').strip()
    if not val:
        return None
    try:
        parsed = int(val)
    except ValueError:
        parsed = -1
    if parsed < 0:
        raise FileUploadError(
            'FILE_SIZE_INVALID',
            422,
            payload={
                'accepted': False,
                'status': 'atomic_rollback',
                'atomic_rollback': True,
                'retryable': True,
                'action': 'REUPLOAD_FILE',
                'error': 'FILE_SIZE_INVALID',
            },
        )
    return parsed


def parse_upload(
    content_type: str,
    body: bytes,
    query: dict[str, list[str]],
    headers: dict[str, str] | None = None,
) -> dict:
    """把 HTTP 请求解析为 {data, name, type, mime, self_id, message_id, expected_sha256, expected_size}。"""
    fields = {k: (v[0] if v else '') for k, v in (query or {}).items()}
    hdr_low = {str(k).lower(): str(v) for k, v in (headers or {}).items() if v is not None}
    ctype = (content_type or '').strip()
    mime = ctype
    name = fields.get('name') or fields.get('filename') or ''
    data = body
    if ctype.lower().startswith('multipart/form-data'):
        try:
            msg = BytesParser(policy=policy.HTTP).parsebytes(
                b'Content-Type: ' + ctype.encode('latin-1') + b'\r\nMIME-Version: 1.0\r\n\r\n' + body
            )
        except Exception:
            raise FileUploadError('MULTIPART_INVALID') from None
        if not msg.is_multipart():
            raise FileUploadError('MULTIPART_INVALID')
        data = None
        for part in msg.iter_parts():
            pname = part.get_param('name', header='content-disposition')
            if pname == 'file' and data is None:
                data = part.get_payload(decode=True) or b''
                name = name or (part.get_filename() or '')
                mime = part.get_content_type() if part.get('Content-Type') else ''
            elif pname in ('name', 'filename', 'type', 'self_id', 'message_id', 'sha256', 'expected_sha256', 'size', 'expected_size'):
                val = part.get_payload(decode=True)
                fields.setdefault(pname, (val or b'').decode('utf-8', 'replace').strip())
                if pname in ('name', 'filename') and not name:
                    name = fields[pname]
        if data is None:
            raise FileUploadError('MULTIPART_FILE_FIELD_REQUIRED')
    if not data:
        raise FileUploadError('EMPTY_FILE', 400)
    ftype = (fields.get('type') or '').strip().lower()
    if ftype and ftype not in FILE_TYPES:
        raise FileUploadError('FILE_TYPE_INVALID')
    expected_sha = _normalize_expected_sha256(
        fields.get('expected_sha256') or fields.get('sha256') or hdr_low.get('x-file-sha256')
    )
    expected_size = _normalize_expected_size(
        fields.get('expected_size') or fields.get('size') or hdr_low.get('x-file-size')
    )
    inferred, inferred_mime = infer_file_type(mime, name, data)
    return {
        'data': bytes(data),
        'name': _clean_name(name),
        'type': ftype or inferred,
        'mime': (mime.split(';', 1)[0].strip().lower() if mime and not mime.lower().startswith('multipart/') and mime.lower() != 'application/octet-stream' else inferred_mime)[:128],
        'self_id': str(fields.get('self_id') or '').strip()[:128],
        'message_id': str(fields.get('message_id') or '').strip()[:255],
        'expected_sha256': expected_sha,
        'expected_size': expected_size,
    }


class MediaStore:
    def __init__(self, root: Path, *, max_bytes: int = 100 * 1024 * 1024, db_store=None) -> None:
        self.root = Path(root)
        self.max_bytes = int(max_bytes)
        self.db_store = db_store
        # 同一附件的上传、校验、清理及台账更新串行，其他附件可并发。
        self._locks = tuple(threading.RLock() for _ in range(64))
        self._stripe_damage_tokens: tuple[dict[str, list[list[bool]]], ...] = tuple({} for _ in range(64))
        self._verify_purge_ctx = threading.local()

    def _stripe_index(self, sha: str) -> int:
        return int(sha[:2], 16) % len(self._locks)

    def _file_lock(self, sha: str):
        return self._locks[self._stripe_index(sha)]

    @staticmethod
    def _publish(path: Path, data: bytes) -> None:
        fd, tmp = tempfile.mkstemp(prefix='.up-', dir=str(path.parent))
        try:
            with os.fdopen(fd, 'wb') as fh:
                fh.write(data)
            os.replace(tmp, path)
        finally:
            Path(tmp).unlink(missing_ok=True)

    def _blob_path(self, sha: str) -> Path:
        return self.root / sha[:2] / sha

    def save(self, upload: dict) -> dict:
        data = upload['data']
        if len(data) > self.max_bytes:
            raise FileUploadError('FILE_TOO_LARGE', 413)
        expected_size = upload.get('expected_size')
        if expected_size is not None and len(data) != int(expected_size):
            raise FileUploadError(
                'FILE_SIZE_MISMATCH',
                422,
                payload={
                    'accepted': False,
                    'status': 'atomic_rollback',
                    'atomic_rollback': True,
                    'retryable': True,
                    'action': 'REUPLOAD_FILE',
                    'error': 'FILE_SIZE_MISMATCH',
                    'expected_size': int(expected_size),
                    'actual_size': len(data),
                },
            )
        sha = hashlib.sha256(data).hexdigest()
        expected_sha = str(upload.get('expected_sha256') or '').strip().lower()
        if expected_sha and sha != expected_sha:
            raise FileUploadError(
                'FILE_SHA256_MISMATCH',
                422,
                payload={
                    'accepted': False,
                    'status': 'atomic_rollback',
                    'atomic_rollback': True,
                    'retryable': True,
                    'action': 'REUPLOAD_FILE',
                    'error': 'FILE_SHA256_MISMATCH',
                    'expected_sha256': expected_sha,
                    'actual_sha256': sha,
                },
            )
        path = self._blob_path(sha)
        meta_path = path.with_name(sha + '.json')
        with self._file_lock(sha):
            existed = False
            if path.is_file():
                try:
                    h = hashlib.sha256()
                    total_existing = 0
                    with path.open('rb') as fh:
                        while True:
                            chunk = fh.read(65536)
                            if not chunk:
                                break
                            total_existing += len(chunk)
                            h.update(chunk)
                    existed = total_existing == len(data) and h.hexdigest() == sha
                except OSError:
                    existed = False
            if not existed:
                path.parent.mkdir(parents=True, exist_ok=True)
                self._publish(path, data)
            meta = {
                'file_id': sha, 'sha256': sha, 'size': len(data), 'mime': upload.get('mime') or '',
                'type': upload.get('type') or 'file', 'name': upload.get('name') or '',
                'self_id': upload.get('self_id') or '', 'message_id': upload.get('message_id') or '',
                'storage_path': str(path), 'created_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            }
            publish_meta = True
            if existed and meta_path.is_file():
                try:
                    loaded_meta = json.loads(meta_path.read_text(encoding='utf-8'))
                    if isinstance(loaded_meta, dict) and int(loaded_meta.get('size', len(data))) == len(data):
                        meta = {**meta, **loaded_meta, 'size': len(data), 'sha256': sha, 'file_id': sha}
                        publish_meta = False
                except (OSError, ValueError, TypeError):
                    pass
            if publish_meta:
                self._publish(meta_path, json.dumps(meta, ensure_ascii=False).encode('utf-8'))
            # 标记在途的损坏清理令牌：新完整副本已落盘，避免 verify() 锁外 purge() 误删刚补传的有效文件。
            pending_tokens = self._stripe_damage_tokens[self._stripe_index(sha)].get(sha)
            if pending_tokens:
                for tok in pending_tokens:
                    tok[0] = True
        # P0-10: 先释放文件锁再写库，避免与 DB 事务形成 AB-BA 锁顺序反转
        if self.db_store is not None:
            self.db_store.record_file(meta)
        out = {k: meta[k] for k in ('file_id', 'sha256', 'size', 'mime', 'type', 'name')}
        out['duplicate'] = existed
        out['verified'] = True
        return out

    def purge(self, file_id: str | None) -> bool:
        """按附件串行清理。任一步失败，均不能声称已完整清理。"""
        if not file_id or not _SHA_RE.match(str(file_id)):
            return False
        fid = str(file_id)
        ctx = getattr(self._verify_purge_ctx, 'token', None)
        damage_token = ctx[1] if (ctx is not None and ctx[0] == fid) else None
        removed = False
        repaired = False
        path = self._blob_path(fid)
        meta_path = path.with_name(fid + '.json')
        with self._file_lock(fid):
            if damage_token is not None and damage_token[0]:
                repaired = True
            else:
                for p in (path, meta_path):
                    try:
                        p.unlink()
                        removed = True
                    except FileNotFoundError:
                        pass
                    except OSError:
                        return False
        if repaired or (damage_token is not None and damage_token[0]):
            return False
        if self.db_store is not None and hasattr(self.db_store, 'delete_file'):
            try:
                if self.db_store.delete_file(fid):
                    removed = True
            except Exception:
                return False
        return removed

    def verify(self, file_id: str | None) -> dict:
        """严格校验附件完整性（64位sha256寻址、文件存在、字节非空、实际sha256一致、旁挂size一致）。

        若发现磁盘字节被截断/篡改或旁挂元数据损坏，立即原子清除损坏文件与 hx_files 记录，
        确保上游收到退回信号后重传即可干净恢复。
        """
        raw_fid = str(file_id or '').strip()
        if raw_fid.lower().startswith('sha256:'):
            raw_fid = raw_fid[7:].strip().lower()
        if not raw_fid or not _SHA_RE.match(raw_fid):
            return {
                'ok': False,
                'file_id': raw_fid,
                'reason': 'FILE_ID_NOT_SHA256',
                'corrupted_purged': False,
            }
        path = self._blob_path(raw_fid)
        meta_path = path.with_name(raw_fid + '.json')
        damage_info: tuple[str, dict] | None = None
        damage_token: list[bool] | None = None
        with self._file_lock(raw_fid):
            if not path.is_file():
                return {
                    'ok': False,
                    'file_id': raw_fid,
                    'reason': 'FILE_NOT_UPLOADED',
                    'corrupted_purged': False,
                }
            try:
                data = path.read_bytes()
            except OSError:
                data = None
            loaded_meta: dict | None = None
            meta_corrupt = False
            try:
                obj = json.loads(meta_path.read_text(encoding='utf-8'))
                if isinstance(obj, dict):
                    loaded_meta = obj
                else:
                    meta_corrupt = True
            except FileNotFoundError:
                pass
            except OSError:
                return {'ok': False, 'file_id': raw_fid, 'reason': 'FILE_META_READ_FAILED',
                        'corrupted_purged': False, 'retryable': True}
            except ValueError:
                meta_corrupt = True
            if data is None:
                return {
                    'ok': False,
                    'file_id': raw_fid,
                    'reason': 'FILE_READ_FAILED',
                    'corrupted_purged': False,
                }
            if not data:
                damage_info = ('FILE_EMPTY_CORRUPTED', {})
            else:
                actual_sha = hashlib.sha256(data).hexdigest()
                if actual_sha != raw_fid:
                    damage_info = ('FILE_SHA256_CORRUPTED', {'actual_sha256': actual_sha})
                elif meta_corrupt:
                    damage_info = ('FILE_META_CORRUPTED', {})
                elif loaded_meta is not None and loaded_meta.get('size') is not None:
                    try:
                        expected_sz = int(loaded_meta['size'])
                    except (ValueError, TypeError, OverflowError):
                        expected_sz = -1
                    if expected_sz != len(data):
                        damage_info = ('FILE_META_SIZE_MISMATCH', {'expected_size': expected_sz, 'actual_size': len(data)})
            if damage_info is None:
                inferred_type, inferred_mime = infer_file_type((loaded_meta or {}).get('mime') or '', (loaded_meta or {}).get('name') or '', data)
                meta = {
                    'file_id': raw_fid,
                    'sha256': raw_fid,
                    'size': len(data),
                    'type': (loaded_meta or {}).get('type') or inferred_type,
                    'name': (loaded_meta or {}).get('name') or '',
                    'mime': (loaded_meta or {}).get('mime') or inferred_mime,
                    'storage_path': str(path),
                }
                return {
                    'ok': True,
                    'file_id': raw_fid,
                    'sha256': raw_fid,
                    'size': len(data),
                    'meta': meta,
                    'bytes': data,
                }
            damage_token = [False]
            self._stripe_damage_tokens[self._stripe_index(raw_fid)].setdefault(raw_fid, []).append(damage_token)
        # P0-10: 在文件锁外调用 purge()，避免持 _file_lock 执行 db_store.delete_file() 触发 AB-BA 死锁
        d_reason, d_extra = damage_info
        prev_ctx = getattr(self._verify_purge_ctx, 'token', None)
        self._verify_purge_ctx.token = (raw_fid, damage_token)
        try:
            cleared = self.purge(raw_fid)
        finally:
            self._verify_purge_ctx.token = prev_ctx
            with self._file_lock(raw_fid):
                stripe_tokens = self._stripe_damage_tokens[self._stripe_index(raw_fid)]
                toks = stripe_tokens.get(raw_fid)
                if toks is not None:
                    try:
                        toks.remove(damage_token)
                    except ValueError:
                        pass
                    if not toks:
                        stripe_tokens.pop(raw_fid, None)
        return {'ok': False, 'file_id': raw_fid, 'reason': d_reason,
                'corrupted_purged': cleared, 'purge_failed': not cleared, **d_extra}

    def meta(self, file_id: str | None) -> dict | None:
        if not file_id or not _SHA_RE.match(file_id):
            return None
        path = self._blob_path(file_id)
        with self._file_lock(file_id):
            meta_path = path.with_name(file_id + '.json')
            try:
                size = path.stat().st_size
            except OSError:
                return None
            try:
                meta = json.loads(meta_path.read_text(encoding='utf-8'))
            except (OSError, ValueError):
                meta = None
            if not isinstance(meta, dict):
                meta = {'file_id': file_id, 'sha256': file_id, 'type': 'file', 'name': '', 'mime': ''}
            meta['size'] = size
            return meta

    def read(self, file_id: str | None) -> bytes | None:
        if not file_id or not _SHA_RE.match(file_id):
            return None
        path = self._blob_path(file_id)
        try:
            data = path.read_bytes()
        except OSError:
            return None
        return data if hashlib.sha256(data).hexdigest() == file_id else None
