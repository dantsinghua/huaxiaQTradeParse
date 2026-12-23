"""只读取测试台上传的 Excel 97–2003 工作簿中的可见工作表和常量值。"""
from __future__ import annotations

import math
import re
import struct
from decimal import Decimal
from collections.abc import Iterator
from dataclasses import dataclass

_MAGIC = bytes.fromhex('D0CF11E0A1B11AE1')
_FREE = 0xFFFFFFFF
_END = 0xFFFFFFFE
_BAD = '.xls 工作簿损坏或格式不受支持'
_LARGE = 'Excel 内容过大，请拆分后再导入'
_ENCRYPTED = '不支持加密的 .xls 工作簿'
_MACRO = '不支持含宏的 .xls 工作簿'
_LINK = '不支持含外部链接的 .xls 工作簿'


def _check(condition: bool) -> None:
    if not condition:
        raise ValueError(_BAD)


def _uint(data, offset: int) -> int:
    return struct.unpack_from('<I', data, offset)[0]


def _chain(pool, size: int, fat: bytes, start: int, used: set[int], length: int | None = None) -> bytes:
    """读取 CFB 的普通或迷你扇区链。共享已用扇区集合，拒绝环和流重叠。"""
    parts = []
    while start != _END:
        pos = start * size
        _check(start not in used and pos + size <= len(pool))
        _check(length is None or len(parts) * size < length)
        used.add(start)
        parts.append(pool[pos:pos + size])
        start = _uint(fat, start * 4)
    if length is not None:
        _check(len(parts) * size >= length)
    return b''.join(parts)[:length]


def _workbook(raw: bytes) -> bytes:
    """依 MS-CFB 读取根目录下的 Workbook 流，不打开嵌入对象。"""
    if len(raw) > 16 * 1024 * 1024:
        raise ValueError('Excel 文件不能超过 16 MiB')
    if not raw.startswith(_MAGIC):
        raise ValueError('仅支持 Excel 97–2003 格式的 .xls 文件')
    version, endian, shift, mini_shift = struct.unpack_from('<4H', raw, 26)
    _check((version, shift) in ((3, 9), (4, 12)) and endian == 0xFFFE and mini_shift == 6)
    size = 1 << shift
    _check(len(raw) % size == 0 and raw.find(_MAGIC, size) == -1)
    pool = memoryview(raw)[size:]
    slots = len(pool) // size
    n_dir, n_fat, directory, _, cutoff, mini, n_mini, difat, n_difat = struct.unpack_from('<9I', raw, 40)
    _check(cutoff == 4096 and 0 < n_fat <= slots and n_mini <= slots)
    width = size // 4 - 1
    _check(n_difat == (max(0, n_fat - 109) + width - 1) // width)
    fat_ids = list(struct.unpack_from('<109I', raw, 76)[:n_fat])
    used = set()
    for _ in range(n_difat):
        _check(difat < slots and difat not in used)
        used.add(difat)
        ids = struct.unpack_from(f'<{width + 1}I', pool, difat * size)
        fat_ids.extend(ids[:min(width, n_fat - len(fat_ids))])
        difat = ids[-1]
    _check(difat in (_END, _FREE))
    _check(len(set(fat_ids)) == n_fat and max(fat_ids) < slots and used.isdisjoint(fat_ids))
    fat = b''.join(pool[i * size:(i + 1) * size] for i in fat_ids)
    _check(len(fat) >= slots * 4 and all(_uint(fat, i * 4) == 0xFFFFFFFD for i in fat_ids))
    used.update(fat_ids)

    entries = _chain(pool, size, fat, directory, used, n_dir * size if version == 4 else None)
    _check(entries[66] == 5)
    pending = [_uint(entries, 76)]
    seen = {0}
    stream = None
    while pending:
        index = pending.pop()
        if index == _FREE:
            continue
        _check(index not in seen and index < len(entries) // 128)
        seen.add(index)
        entry = entries[index * 128:(index + 1) * 128]
        n, kind, _, left, right = struct.unpack_from('<HBBII', entry, 64)
        _check(kind in (1, 2) and 2 <= n <= 64 and n % 2 == 0 and entry[n - 2:n] == b'\0\0')
        pending.extend((left, right))
        name = entry[:n - 2].decode('utf-16-le').lower()
        if name in ('encryptedpackage', 'encryptioninfo'):
            raise ValueError(_ENCRYPTED)
        if name in ('_vba_project_cur', 'macros', 'vba'):
            raise ValueError(_MACRO)
        if name in ('workbook', 'book'):
            _check(kind == 2 and stream is None)
            stream = struct.unpack_from('<IQ', entry, 116)
    if stream is None:
        raise ValueError(_BAD)
    start, length = stream
    _check(0 < length <= len(pool))
    if length >= cutoff:
        return _chain(pool, size, fat, start, used, length)
    mini_fat = _chain(pool, size, fat, mini, used, n_mini * size)
    root, root_len = struct.unpack_from('<IQ', entries, 116)
    mini_pool = _chain(pool, size, fat, root, used, root_len)
    return _chain(mini_pool, 64, mini_fat, start, set(), length)


def _records(book: bytes, start: int, end: int, kind: int) -> Iterator[tuple[int, bytes]]:
    """按 BIFF8 子流边界读取记录，跳过内嵌图表的子流。"""
    pos = start
    depth = 0
    while pos < end:
        op, length = struct.unpack_from('<HH', book, pos)
        _check(length <= 8224 and pos + 4 + length <= end)
        data = book[pos + 4:pos + 4 + length]
        if pos == start:
            _check(op == 0x0809 and struct.unpack_from('<HH', data) == (0x0600, kind))
        pos += 4 + length
        if op == 0x0809:  # BOF
            _check(depth == 0 or (kind == 0x10 and depth == 1))
            depth += 1
        elif op == 0x000A:  # EOF
            _check(length == 0)
            depth -= 1
            if depth == 0:
                return
        elif op == 0x002F:
            raise ValueError(_ENCRYPTED)
        elif op == 0x00D3:
            raise ValueError(_MACRO)
        elif op == 0x01B8:  # HLink 的 moniker 指向外部对象，纯表内定位可忽略。
            _check(_uint(data, 24) == 2)
            if _uint(data, 28) & 1:
                raise ValueError(_LINK)
        elif op == 0x01AE and data[2:] != b'\x01\x04':  # 非当前工作簿的 SupBook
            raise ValueError(_LINK)
        elif depth == 1:
            yield op, data
    raise ValueError(_BAD)


class _Strings:
    """MS-XLS 的 SST 字符串可跨多个 CONTINUE，只有字符区续段带新编码标志。"""

    def __init__(self, data: bytes, records: Iterator[tuple[int, bytes]]):
        self.records = records
        self.data = data
        self.pos = 0

    def _advance(self) -> None:
        op, data = next(self.records, (None, b''))
        _check(op == 0x003C and len(data) > 0)
        self.data, self.pos = data, 0

    def _read(self, n: int) -> bytes:
        result = bytearray()
        while n:
            if self.pos == len(self.data):
                self._advance()
            size = min(n, len(self.data) - self.pos)
            result.extend(self.data[self.pos:self.pos + size])
            self.pos += size
            n -= size
        return bytes(result)

    def string(self) -> str:
        count, flags = struct.unpack('<HB', self._read(3))
        _check(count <= 32767 and not flags & ~0x0D)
        runs = struct.unpack('<H', self._read(2))[0] if flags & 8 else 0
        extra = _uint(self._read(4), 0) if flags & 4 else 0
        wide = flags & 1
        chars = bytearray()
        while count:
            if self.pos == len(self.data):
                self._advance()
                wide = self._read(1)[0]
                _check(wide in (0, 1))
            n = min(count, (len(self.data) - self.pos) // (1 + wide))
            _check(n > 0)
            data = self._read(n * (1 + wide))
            chars.extend(data if wide else data.decode('latin-1').encode('utf-16-le'))
            count -= n
        self._read(runs * 4 + extra)
        return chars.decode('utf-16-le')


def _rk(data: bytes, offset: int) -> int | float:
    """RK 的高 30 位为带符号整数或 IEEE 754 双精度数的高位。"""
    bits = struct.unpack_from('<i', data, offset)[0]
    if bits & 2:
        number = bits >> 2
    else:
        number = struct.unpack('<d', struct.pack('<Ii', 0, bits & ~3))[0]
    return number / 100 if bits & 1 else number


@dataclass
class _Budget:
    sheet: int = 0
    data_rows: int = 0
    row_slots: int = 0
    text_chars: int = 0


def is_percent_format(code: str) -> bool:
    """识别 Excel 的百分比数值格式。引号内和反斜杠转义的百分号仅为显示后缀。"""
    return '%' in re.sub(r'"[^"]*"|\\.|_.|\*.', '', code)


def _rows(records: Iterator[tuple[int, bytes]], strings: list[str], widths: dict[int, int],
          budget: _Budget, percent_headers=(), percent_styles=()) -> list[list[object]]:
    rows: list[list[object]] = []
    nonempty = 0
    rates = []

    def location(row: int, message: str) -> ValueError:
        return ValueError(f'第 {budget.sheet} 个工作表第 {row + 1} 行：{message}')

    def put(r: int, c: int, value: object, xf: int | None = None) -> None:
        nonlocal nonempty
        if isinstance(value, float):
            _check(math.isfinite(value))
        if percent_headers and xf in percent_styles and type(value) in (int, float):
            rates.append((r, c))
        if xf is not None and xf in widths and isinstance(value, (int, float)) and value == int(value):
            value = str(int(value)).zfill(widths[xf])
        if isinstance(value, str):
            budget.text_chars += len(value)
            if budget.text_chars > 64 * 1024 * 1024:
                raise ValueError(_LARGE)
            if not value.strip():
                return
        if c >= 128:
            raise location(r, 'Excel 数据列不能超过 128 列')
        if r >= len(rows):
            budget.row_slots += r + 1 - len(rows)
            if budget.row_slots > 500000:
                raise ValueError(_LARGE)
            rows.extend([] for _ in range(r + 1 - len(rows)))
        row = rows[r]
        if not row:
            if nonempty:
                budget.data_rows += 1  # 每张表的第一个非空行是表头
                if budget.data_rows > 50000:
                    raise location(r, 'Excel 非空数据行不能超过 50000 行')
            nonempty += 1
        if c >= len(row):
            row.extend([None] * (c + 1 - len(row)))
        _check(row[c] is None)
        row[c] = value

    for op, data in records:
        if op in (0x0006, 0x0206, 0x0406, 0x0221, 0x04BC, 0x0236):
            message = '.xls 含公式，请粘贴为值后再导入'
            if len(data) < 2:
                raise ValueError(message)
            raise location(struct.unpack_from('<H', data)[0], message)
        if op not in (0x00FD, 0x0203, 0x027E, 0x00BD, 0x0205, 0x0204, 0x00D6):
            continue
        r, c, xf = struct.unpack_from('<HHH', data)
        if op == 0x00FD:  # LABELSST
            _check(len(data) == 10)
            put(r, c, strings[_uint(data, 6)])
        elif op == 0x0203:  # NUMBER
            _check(len(data) == 14)
            put(r, c, struct.unpack_from('<d', data, 6)[0], xf)
        elif op == 0x027E:  # RK
            _check(len(data) == 10)
            put(r, c, _rk(data, 6), xf)
        elif op == 0x00BD:  # MULRK
            last = struct.unpack_from('<H', data, len(data) - 2)[0]
            _check(c <= last and len(data) == 6 + 6 * (last - c + 1))
            for col in range(c, last + 1):
                pos = 4 + 6 * (col - c)
                put(r, col, _rk(data, pos + 2), struct.unpack_from('<H', data, pos)[0])
        elif op == 0x0205:  # BOOLERR
            _check(len(data) == 8)
            if data[7]:
                raise location(r, '.xls 含错误值，请修正后再导入')
            _check(data[6] <= 1)
            put(r, c, bool(data[6]))
        else:  # LABEL / RSTRING
            put(r, c, _Strings(data[6:], records).string())
    if rates:
        header = next(row for row in rows if row)
        for r, c in rates:
            if c < len(header) and str(header[c]).strip().casefold() in percent_headers:
                rows[r][c] = Decimal(str(rows[r][c])) * 100
    return rows


def _normalize_dates(rows: list[list[object]]) -> None:
    """将 1904 日期制的日期序号转为 1900 日期制，保留纯时间和其他列的数值。"""
    header = next(row for row in rows if row)
    for col, title in enumerate(header):
        if str(title).strip() in ('消息时间', '发送时间', '清算日期'):
            for row in rows:
                value = row[col] if col < len(row) else None
                if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 1:
                    row[col] = value + 1462


def iter_xls_sheets(raw: bytes, *, percent_headers=()) -> Iterator[tuple[str, list[list[object]]]]:
    """按标签顺序返回实际数据。保留空行和单元格坐标，裁掉纯样式的空尾。"""
    try:
        book = _workbook(raw)
        records = _records(book, 0, len(book), 5)
        sheets = []
        strings: list[str] = []
        formats = {}
        percentages = {9, 10}
        xfs = []
        date1904 = False
        for op, data in records:
            if op == 0x0085:  # BoundSheet8
                offset, state, kind, count, wide = struct.unpack_from('<IBBBB', data)
                _check(state <= 2 and wide <= 1 and 1 <= count <= 31 and offset < len(book))
                _check(len(data) == 8 + count * (1 + wide))
                if kind in (1, 6):
                    raise ValueError(_MACRO)
                _check(kind in (0, 2))
                name = data[8:].decode('utf-16-le' if wide else 'latin-1')
                sheets.append((offset, name, state == 0 and kind == 0))
                if len(sheets) > 1024:
                    raise ValueError(_LARGE)
            elif op == 0x00FC:  # SST
                total, unique = struct.unpack_from('<II', data)
                _check(not strings and unique <= total)
                if unique > 1000000:
                    raise ValueError(_LARGE)
                reader = _Strings(data[8:], records)
                strings = [reader.string() for _ in range(unique)]
            elif op == 0x0022:  # Date1904
                _check(data in (b'\0\0', b'\1\0'))
                date1904 = bool(data[0])
            elif op == 0x041E:  # FORMAT，仅恢复纯补零和百分数，不执行格式表达式。
                code = _Strings(data[2:], records).string()
                if is_percent_format(code):
                    percentages.add(struct.unpack_from('<H', data)[0])
                if 2 <= len(code) <= 32 and not code.strip('0'):
                    formats[struct.unpack_from('<H', data)[0]] = len(code)
            elif op == 0x00E0:  # XF
                _check(len(xfs) < 65536)
                xfs.append(struct.unpack_from('<H', data, 2)[0])

        offsets = sorted(s[0] for s in sheets)
        _check(len(set(offsets)) == len(sheets) and any(s[2] for s in sheets))
        ends = dict(zip(offsets, offsets[1:] + [len(book)]))
        widths = {i: formats[fmt] for i, fmt in enumerate(xfs) if fmt in formats}
        percent_styles = {i for i, fmt in enumerate(xfs) if fmt in percentages}
        budget = _Budget()
        for offset, name, visible in sheets:
            if not visible:
                continue
            budget.sheet += 1
            rows = _rows(_records(book, offset, ends[offset], 0x10), strings, widths, budget,
                         percent_headers, percent_styles)
            if date1904 and rows:
                _normalize_dates(rows)
            yield name, rows
    except (struct.error, IndexError, UnicodeError, OverflowError):
        raise ValueError(_BAD) from None
