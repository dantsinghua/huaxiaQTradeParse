"""终端 ZIP 月表解析，仅按工作簿已给出的方向和会话双方整理。"""

from __future__ import annotations

import io
import re
import warnings
from collections import Counter
from datetime import datetime, timedelta, timezone
from zipfile import BadZipFile, ZipFile

from openpyxl import load_workbook
from openpyxl.utils.exceptions import InvalidFileException

_LOCAL = timezone(timedelta(hours=8))
_SENT = {'发', '发送', '发出'}
_RECEIVED = {'收', '接收', '收到'}
_COLUMNS = (
    r'(?:消息|信息|内容|聊天|时间|记录|收发|发送|收取|接收|对话|通讯|通信|会话|发言|接收方|发送方)*(?:方向|属性|类型|收发|方式|角色)',
    r'(?:本方|我方|交易员|员工|用户|个人)?姓名',
    r'(?:对方|对手方|好友|联系人|对手|客户)(?:用户)?类型',
    r'(?:对方|对手方|好友|联系人|对手|客户)(?:姓名|昵称)(?:[|｜／/](?:昵称|姓名))?',
    r'备注(?:名|名称)?',
    r'(?:对方|对手方|好友|联系人|对手|客户)(?:公司|机构|部门|企业|组织)(?:名称)?',
    r'(?:消息|信息|发送|接收|收发|聊天|记录)?时间',
    r'(?:消息|信息|聊天|会话)?内容',
)


def _check(condition):
    if not condition:
        raise ValueError('invalid_terminal_export')


def _members(archive, *, workbook):
    items = archive.infolist()
    limit = (40 if workbook else 256) * 1024 * 1024
    _check(0 < len(items) <= 1024 and sum(i.file_size for i in items) <= limit)
    for item in items:
        _check(not item.flag_bits & 1 and item.file_size <= 32 * 1024 * 1024)
        if item.is_dir():
            continue
        # 始终按 ZipInfo 读取，从不解压路径、加载宏或解析外链。
        name = item.filename.lower()
        if workbook:
            if name.endswith(('.xml', '.rels')):
                xml = archive.read(item).replace(b'\x00', b'').lower()
                _check(b'<!doctype' not in xml and b'<!entity' not in xml)
        else:
            _check(name.endswith('.xlsx'))
    return items


def _open(raw, *, cache=False):
    return load_workbook(io.BytesIO(raw), read_only=True, data_only=cache, keep_links=False, keep_vba=False)


_MAX_ROWS = 100_000


def _text(cell, cached):
    value = cell.value
    if cell.data_type == 'f':
        _check(isinstance(value, str))
        # 缓存表只保留非空/错误格；缺失即视为无缓存值。
        if cached is not None and cached.data_type == 'e':
            return value, 'formula_error_literal'
        if cached is None or cached.value is None:
            return value, 'formula_uncached_literal'
        return str(cached.value), 'formula_cached'
    if value is None:
        return '', 'empty'
    if cell.data_type == 'n':
        return str(value), 'numeric'
    _check(isinstance(value, str))
    return value, 'string'


def _cached_col8(cached, sheet):
    """单次流式扫描某 sheet 第 8 列缓存值，只保留非空/错误格。

    `<dimension>` 可伪造，reset 后真实行号由 XML 决定；必须带 `max_row` 上限，
    否则稀疏行号（如 r=500000）会让只读迭代补出几十万空行进内存。
    """
    cws = cached.worksheets[sheet - 1]
    cws.reset_dimensions()
    sheet_map = {}
    for r_idx, c_row in enumerate(cws.iter_rows(min_row=2, max_row=_MAX_ROWS + 1, min_col=8, max_col=8), 2):
        _check(r_idx <= _MAX_ROWS)
        cell = c_row[0] if c_row else None
        if cell is not None and (cell.value is not None or cell.data_type == 'e'):
            sheet_map[r_idx] = cell
    return sheet_map


def _sheet_rows(raw, member):
    with ZipFile(io.BytesIO(raw)) as book:
        _members(book, workbook=True)
    workbook = _open(raw)
    cached = None
    try:
        _check(bool(workbook.worksheets))
        for sheet, ws in enumerate(workbook.worksheets, 1):
            _check((ws.max_column or 0) <= 64 and (ws.max_row or 0) <= _MAX_ROWS)
            ws.reset_dimensions()
            # 每个 sheet 独立缓存第 8 列，切 sheet 即释放，不跨 sheet 保留。
            sheet_map = None
            rows = iter(ws.iter_rows(max_row=_MAX_ROWS + 1))
            header = next(rows, ())
            _check(
                len(header) == len(_COLUMNS)
                and all(
                    c.data_type == 's' and re.fullmatch(rule, c.value or '') for rule, c in zip(_COLUMNS, header)
                )
            )
            for row, cells in enumerate(rows, 2):
                # 先查行号再跳空行：伪造的稀疏远端行号不能靠空行静默走完。
                _check(row <= _MAX_ROWS)
                if all(c.value is None for c in cells):
                    continue
                _check(7 <= len(cells) <= len(_COLUMNS))
                _check(all(c.data_type == 's' or c.value is None for c in cells[:6]))
                side, our, peer_type, peer, remark, org, when = (c.value for c in cells[:7])
                _check(isinstance(when, datetime) and when.tzinfo is None)
                _check(side in _SENT or side in _RECEIVED)
                _check(our and our.strip() and peer and peer.strip() and peer_type)
                sent = side in _SENT
                group = bool(re.search(r'群|多人|多方|聊天室|讨论组', peer_type))
                text, kind = '', 'empty'
                if len(cells) == len(_COLUMNS):
                    cache_cell = None
                    if cells[7].data_type == 'f':
                        if cached is None:
                            cached = _open(raw, cache=True)
                        # 单次流式扫描第 8 列缓存值，避免只读工作表 .cell(row, 8) 每行从头重扫 O(R^2)
                        if sheet_map is None:
                            sheet_map = _cached_col8(cached, sheet)
                        cache_cell = sheet_map.get(row)
                    text, kind = _text(cells[7], cache_cell)
                yield {
                    'member': member,
                    'sheet': sheet,
                    'row': row,
                    'time': when.replace(tzinfo=_LOCAL).isoformat(),
                    'direction': 'sent' if sent else 'received',
                    'our': our,
                    'peer': peer,
                    'peer_org': org,
                    'peer_type': peer_type,
                    'peer_remark': remark,
                    'chat_type': 'group' if group else 'direct',
                    'sender': our if sent else (None if group else peer),
                    'receiver': peer if sent else our,
                    'role_basis': 'group_sender_unknown' if group and not sent else 'direction_columns',
                    'text': text,
                    'text_kind': kind,
                }
    finally:
        workbook.close()
        if cached is not None:
            cached.close()


def _records(path):
    records = []
    with ZipFile(path) as archive:
        for member, info in enumerate(_members(archive, workbook=False), 1):
            if not info.is_dir():
                records.extend(_sheet_rows(archive.read(info), member))
    _check(bool(records))
    records.sort(key=lambda x: (x['time'], x['member'], x['sheet'], x['row']))
    # 导出没有账户 ID。只对相同的完整双方标识分组，不模糊匹配姓名或推断职业。
    # 匿名编号按最早出现顺序分配。同一原件复跑时稳定，不带姓名或可反查的姓名散列。
    sessions = {}
    seq, daily = Counter(), Counter()
    for record in records:
        key = (record['chat_type'], record['our'], record['peer'], record['peer_org'])
        session = sessions.setdefault(key, f'T{len(sessions) + 1:04d}')
        day_session = f'{session}-{record["time"][:10]}'
        seq[session] += 1
        daily[day_session] += 1
        record.update(session=session, seq=seq[session], day_session=day_session, day_seq=daily[day_session])
    return records


def read_terminal(path) -> list[dict]:
    """读取只读 ZIP。工作簿无消息/引用 ID 时不构造这两个字段。"""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return _records(path)
    except (
        BadZipFile,
        InvalidFileException,
        OSError,
        ValueError,
        TypeError,
        LookupError,
        ArithmeticError,
        SyntaxError,
        RuntimeError,
    ):
        raise ValueError('terminal_import_failed') from None
