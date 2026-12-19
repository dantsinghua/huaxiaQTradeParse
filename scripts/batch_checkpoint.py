"""跑批 JSONL 检查点的二进制偏移与完整性校验。"""
from __future__ import annotations

import errno
import hashlib
import json
import os
import tempfile
import threading
from array import array
from contextlib import ExitStack, contextmanager
from functools import wraps
from pathlib import Path
from typing import BinaryIO


def digest(value) -> str:
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def append_row(fp: BinaryIO, row: dict) -> tuple[int, int]:
    """调用方串行写入。写全并刷新后才能发布偏移。"""
    data = (json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8')
    offset = fp.tell()
    if fp.write(data) != len(data):
        raise OSError('INCOMPLETE_CHECKPOINT_WRITE')
    fp.flush()
    return offset, len(data)


def read_row(fp: BinaryIO, location: tuple[int, int]) -> dict:
    offset, length = location
    if fp.tell() != offset:
        fp.seek(offset)
    data = fp.read(length)
    if len(data) != length:
        raise OSError('INCOMPLETE_CHECKPOINT_READ')
    row = json.loads(data)
    if not isinstance(row, dict):
        raise ValueError('INVALID_CHECKPOINT_ROW')
    return row


def iter_rows(fp: BinaryIO):
    """保留截断行的边界，不能把损坏行前后的两段拼为同一次执行。"""
    while True:
        offset = fp.tell()
        data = fp.readline()
        if not data:
            return
        try:
            row = json.loads(data)
        except ValueError:
            row = None
        yield (offset, len(data)), row if isinstance(row, dict) else None


def prepare_append(fp: BinaryIO) -> None:
    """上次中断可能留下未换行的尾记录，隔开它与这次写入。"""
    fp.seek(0, 2)
    if fp.tell():
        fp.seek(-1, 2)
        if fp.read(1) != b'\n':
            fp.write(b'\n')
            fp.flush()
    fp.seek(0, 2)


def publish_workbook(preferred: Path, write, verify):
    """先在同一文件系统完整写入并回读，通过后才替换旧工作簿。"""
    preferred.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=preferred.parent, prefix='.report-') as temp:
        staged = Path(temp) / preferred.name
        write(staged)
        checked = verify(staged)
        target = preferred
        try:
            os.replace(staged, target)
        except PermissionError:
            if not target.exists():
                raise
            version = 2
            while target.exists():
                target = preferred.with_name(f'{preferred.stem}_v{version}{preferred.suffix}')
                version += 1
            os.replace(staged, target)
    return target, checked


class ReportRows:
    """工作表多次顺序读取、抽取原表附注或逐格核对时，内存仅保存行边界。"""

    def __init__(self, fp: BinaryIO):
        self._fp = fp
        self._offsets = array('Q', [0])

    def append(self, row: dict) -> None:
        data = json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')
        if self._fp.tell() != self._offsets[-1]:
            self._fp.seek(self._offsets[-1])
        if self._fp.write(data) != len(data):
            raise OSError('INCOMPLETE_REPORT_ROW')
        self._offsets.append(self._fp.tell())

    def __len__(self) -> int:
        return len(self._offsets) - 1

    def extend(self, rows) -> None:
        for row in rows:
            self.append(row)

    def __getitem__(self, index: int | slice) -> dict | list[dict]:
        if isinstance(index, slice):
            return [self[i] for i in range(*index.indices(len(self)))]
        if index < 0:
            index += len(self)
        if index < 0 or index >= len(self):
            raise IndexError(index)
        start = self._offsets[index]
        return read_row(self._fp, (start, self._offsets[index + 1] - start))


@contextmanager
def _batch_lock(path):
    """Windows 的字节区间锁与 WSL 的 flock 不互认，须在打开时拒绝另一方共享。"""
    if os.name == 'nt':
        import ctypes
        from ctypes import wintypes

        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        open_file = kernel.CreateFileW
        open_file.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                              wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        open_file.restype = wintypes.HANDLE
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        # GENERIC_READ | GENERIC_WRITE, 不共享, OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL。
        handle = open_file(os.fspath(path), 0xC0000000, 0, None, 4, 0x80, None)
        if handle == wintypes.HANDLE(-1).value:
            code = ctypes.get_last_error()
            if code in (32, 33):
                raise RuntimeError('BATCH_OUTPUT_BUSY')
            raise ctypes.WinError(code)
        try:
            yield
        finally:
            kernel.CloseHandle(handle)
        return

    import fcntl
    try:
        fp = path.open('a+b')
    except PermissionError as exc:
        # DrvFS 会把 Windows 独占句柄造成的共享冲突报告为 EACCES。
        if path.is_file() and os.access(path, os.W_OK):
            raise RuntimeError('BATCH_OUTPUT_BUSY') from exc
        raise
    with fp:
        try:
            fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise RuntimeError('BATCH_OUTPUT_BUSY') from exc
            raise
        yield


def exclusive_batch_output(run):
    """两个 CLI 共用目录锁。锁文件不截断也不删除，进程退出后内核自动释放锁。"""
    @wraps(run)
    def guarded(output_dir, *args, **kwargs):
        output_dir.mkdir(parents=True, exist_ok=True)
        with _batch_lock(output_dir / '.huaxia-batch.lock'):
            with ExitStack() as reports:
                def report_rows():
                    return ReportRows(reports.enter_context(tempfile.TemporaryFile(dir=output_dir)))

                return run(output_dir, *args, _report_rows=report_rows, **kwargs)
    return guarded


def parser_identity(driver) -> dict | None:
    """只取稳定的非凭据字段，区分解析服务、回退驱动与内嵌管线配置。"""
    if driver is None:
        return None

    def attributes(obj, keys):
        return {key: value for key in keys
                if isinstance((value := getattr(obj, key, None)), (str, int, float))}

    def identity(obj):
        pipeline = getattr(obj, 'pipeline', None)
        client = getattr(pipeline, 'dify_client', None) or getattr(pipeline, 'llm_client', None)
        return {
            'driver': attributes(obj, ('mode', 'base_url', 'endpoint', 'endpoint_path', 'fallback',
                                       '_explicit_no_fallback', 'deadline_ms', 'grace_ms', 'timeout_s')),
            'pipeline': attributes(pipeline, ('driver_mode', 'money_mode', 'spot_mode', 'llm_enabled', 'policy_mode')),
            'client': attributes(client, ('base_url', 'workflow_name')),
        }

    fallback = getattr(driver, 'fallback_embedded', None)
    return {'primary': identity(driver), 'fallback': identity(fallback) if fallback is not None else None}


class BatchWorkflowVersion:
    """同一批所有会话共用版本。未固定版本时，首个有效响应只能绑定本次新执行。"""

    def __init__(self, configured: str | None, published: str | None):
        if configured and published and configured != published:
            raise ValueError('DIFY_WORKFLOW_ID_MISMATCH')
        self.workflow_id = configured or published or None
        self._lock = threading.Lock()

    def check(self, proof: dict) -> None:
        actual = proof.get('workflow_id') if isinstance(proof, dict) else None
        if not isinstance(actual, str) or not actual.strip():
            raise ValueError('DIFY_WORKFLOW_ID_MISSING')
        with self._lock:
            if self.workflow_id is None:
                self.workflow_id = actual
            elif self.workflow_id != actual:
                raise ValueError('DIFY_WORKFLOW_ID_MISMATCH')

    def defer(self, slots: dict, total: int) -> dict:
        """没有发布编号时只暂存候选，等本批必须执行的会话返回版本再决定。

        没有必跑会话，或历史本身包含多个版本，均全部重跑。暂存项不计入已完成。
        """
        if self.workflow_id or not slots:
            return {}
        candidates = slots.copy()
        slots.clear()
        if len(candidates) == total or len({s['version'] for s in candidates.values()}) != 1:
            return {}
        return candidates

    def confirms(self, candidates: dict) -> bool:
        return bool(self.workflow_id and candidates) and all(
            slot['version'] == ('dify', self.workflow_id) for slot in candidates.values()
        )


def bind_checkpoint_version(slot: dict, mode: str, evidence: dict, trace: dict, required: tuple,
                            *, provisional: bool = False) -> bool:
    """只接受同一执行版本。应用编号、运行编号和配置值均不能替代实际工作流编号。"""
    if not isinstance(evidence, dict) or not isinstance(trace, dict):
        return False
    if mode == 'dify':
        actual = evidence.get('workflow_id')
        if ((not provisional and not any(required)) or not isinstance(actual, str) or not actual.strip()
                or any(v and actual != v for v in required)):
            return False
        version = (mode, actual)
    else:
        # 本地规则不依赖 Dify。若驱动实际调用了模型，则须另有可比对的真实工作流版本。
        actual = trace.get('workflow_id')
        calls = trace.get('llm_calls') or ()
        used_model = any(
            not isinstance(call, dict) or call.get('status') not in ('skipped_policy', 'skipped_deadline')
            or call.get('attempts') or call.get('run_id')
            for call in calls
        )
        if used_model or str(trace.get('exec_tag') or '').startswith('dify-http:'):
            if not any(required) or not actual or any(v and actual != v for v in required):
                return False
        version = (mode, trace.get('driver'), trace.get('schema_version'), trace.get('rule_version'),
                   actual, evidence.get('workflow_id'))
    return slot.setdefault('version', version) == version
