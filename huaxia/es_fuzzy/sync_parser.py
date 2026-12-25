"""ES 四类主数据同步文件解析、目录发现与 ZIP 上传包展开。"""
from __future__ import annotations

import base64
import csv
from datetime import datetime, timezone
import hashlib
import io
from pathlib import Path
import zipfile

from .constants import (
    ENTITY_TYPE_LABELS,
    ENTITY_TYPE_TO_FILE_KIND,
    FILE_KIND_TO_ENTITY_TYPE,
    HEADER_FIRST_COL_KEYWORDS,
    MAX_SYNC_ZIP_ENTRIES,
    MAX_SYNC_ZIP_SINGLE_BYTES,
    MAX_SYNC_ZIP_TOTAL_BYTES,
    PRIMARY_CODE_META_KEY,
    SYNC_FILENAME_RE,
    SYNC_OK_FILENAME_RE,
    SYNC_PREFIX_RE,
)


def decode_sync_bytes(raw: bytes) -> str:
    """兼容 UTF-8 / UTF-8-BOM 与行内常见的 GB18030 / GBK 编码导出的 .txt 同步文件。"""
    for enc in ('utf-8-sig', 'gb18030'):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode('utf-8', errors='replace')


def combine_bond_code(code_raw: str, market_raw: str) -> str:
    """将债券 `代码` 与 `市场` 两个字段组合为单一债券代码字段（如 `110066` + `IB` -> `110066.IB`）。"""
    code = (code_raw or '').strip()
    market = (market_raw or '').strip().lstrip('.').upper()
    if not code:
        return ''
    if not market:
        return code
    suffix = '.' + market
    if code.upper().endswith(suffix):
        return code[: len(code) - len(suffix)] + suffix
    return f'{code}.{market}'


def _split_sync_line(line: str) -> list[str]:
    """按制表符 -> 竖线 -> 标准逗号 CSV -> 中文逗号优先级切分字段，防止 TSV/竖线分隔行内的英文逗号劈裂机构名。"""
    if '\t' in line:
        return [cell.strip() for cell in line.split('\t')]
    if '|' in line:
        return [cell.strip() for cell in line.split('|')]
    if ',' in line:
        row = next(csv.reader([line]), [])
        return [cell.strip() for cell in row]
    if '，' in line:
        return [cell.strip() for cell in line.split('，')]
    return [line.strip()]


def infer_file_kind_and_date(filename: str, explicit_kind: str | None = None, explicit_date: str | None = None) -> tuple[str, str]:
    base = Path(filename).name
    m_exact = SYNC_FILENAME_RE.match(base)
    if m_exact:
        kind = m_exact.group(1).lower()
        dt = explicit_date or m_exact.group(2)
        return kind, dt
    m_pref = SYNC_PREFIX_RE.search(base)
    if m_pref:
        kind = (explicit_kind or m_pref.group(1)).lower()
        dt = explicit_date or m_pref.group(2) or datetime.now().strftime('%Y%m%d')
        return kind, dt
    if explicit_kind:
        ek = explicit_kind.strip().lower()
        if ek in ENTITY_TYPE_TO_FILE_KIND:
            ek = ENTITY_TYPE_TO_FILE_KIND[ek]
        if ek in FILE_KIND_TO_ENTITY_TYPE:
            return ek, explicit_date or datetime.now().strftime('%Y%m%d')
    raise ValueError(
        f'UNRECOGNIZED_SYNC_FILENAME: {base}（期望文件名格式为 hx_yingmi_{{bond|org|plan|prod}}_es_sync_${{yyyymmdd}}.txt）'
    )


def parse_es_sync_txt_content(
    content: str | bytes,
    *,
    filename: str,
    file_kind: str | None = None,
    sync_date: str | None = None,
) -> dict:
    """解析单个 ES 同步 `.txt` 文件内容并转换为标准 ES 索引文档列表。"""
    text = decode_sync_bytes(content) if isinstance(content, bytes) else content
    kind, resolved_date = infer_file_kind_and_date(filename, explicit_kind=file_kind, explicit_date=sync_date)
    entity_type = FILE_KIND_TO_ENTITY_TYPE[kind]
    meta_code_key = PRIMARY_CODE_META_KEY[entity_type]
    now_ts = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.000000')

    documents_by_id: dict[str, dict] = {}
    rejected_rows: list[dict] = []
    skipped_header = False
    total_non_empty = 0

    for line_no, raw_line in enumerate(text.splitlines(), 1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        cols = _split_sync_line(stripped)
        if line_no == 1 or total_non_empty == 0:
            first_col_norm = cols[0].strip().lower().lstrip('\ufeff') if cols else ''
            if first_col_norm in HEADER_FIRST_COL_KEYWORDS:
                skipped_header = True
                continue
        total_non_empty += 1

        if kind == 'bond':
            # 字段顺序：债券全称,债券简称,代码,市场 -> 代码.市场 组合为一个债券代码字段进入 ES
            if len(cols) < 3:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'BOND_COLUMNS_LESS_THAN_3'})
                continue
            if len(cols) > 4:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'BOND_COLUMNS_EXCEED_LIMIT'})
                continue
            full_name = cols[0]
            short_name = cols[1]
            raw_code = cols[2]
            raw_market = cols[3] if len(cols) == 4 else ''
            code = combine_bond_code(raw_code, raw_market)
        else:
            # 机构 / 资管计划 / 产品 字段顺序：全称,简称,代码
            if len(cols) < 3:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': f'{kind.upper()}_COLUMNS_LESS_THAN_3'})
                continue
            if len(cols) > 3:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': f'{kind.upper()}_COLUMNS_EXCEED_LIMIT'})
                continue
            full_name = cols[0]
            short_name = cols[1]
            code = cols[2]

        if not full_name and not short_name:
            rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'NAME_AND_SHORT_NAME_BOTH_EMPTY'})
            continue
        if not full_name:
            full_name = short_name
        if not code:
            rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'CODE_EMPTY'})
            continue

        id_seed = code if len(code) <= 96 else hashlib.sha1(code.encode('utf-8')).hexdigest()[:20]
        entity_id = f'{entity_type}-{id_seed}'

        aliases = []
        if short_name:
            aliases.append(short_name)

        metadata = {
            'active': True,
            meta_code_key: code,
            'code': code,
        }
        if short_name:
            metadata['short_name'] = short_name

        doc = {
            'entity_id': entity_id,
            'entity_type': entity_type,
            'name': full_name,
            'short_name': short_name,
            'code': code,
            'aliases': aliases,
            'codes': [code],
            'version': 1,
            'reviewed': True,
            'status': 'active',
            'active': True,
            'sync_date': resolved_date,
            'source_file': Path(filename).name,
            'updated_at': now_ts,
            'metadata': metadata,
        }
        documents_by_id[entity_id] = doc

    docs = list(documents_by_id.values())
    return {
        'file_kind': kind,
        'entity_type': entity_type,
        'entity_type_label': ENTITY_TYPE_LABELS[entity_type],
        'sync_date': resolved_date,
        'filename': Path(filename).name,
        'total_lines': total_non_empty,
        'skipped_header': skipped_header,
        'indexed_count': len(docs),
        'rejected_count': len(rejected_rows),
        'rejected_rows': rejected_rows[:50],
        'documents': docs,
    }


def discover_sync_txt_files(
    sync_dir: Path,
    target_date: str | None = None,
    *,
    require_ok_file: bool = False,
) -> dict[str, Path]:
    """在目录中按 4 类文件前缀自动发现指定日期（或最新 `${yyyymmdd}`）的同步文件（支持 `.ok` 就绪标志文件校验）。"""
    if not sync_dir.is_dir():
        return {}
    by_kind: dict[str, list[tuple[str, Path]]] = {'bond': [], 'org': [], 'plan': [], 'prod': []}
    for p in sorted(sync_dir.iterdir()):
        if not p.is_file():
            continue
        m = SYNC_FILENAME_RE.match(p.name)
        if not m:
            continue
        kind = m.group(1).lower()
        dt = m.group(2)
        if target_date and dt != target_date:
            continue
        if require_ok_file and not p.with_suffix('.ok').is_file():
            continue
        by_kind[kind].append((dt, p))

    selected: dict[str, Path] = {}
    for kind, candidates in by_kind.items():
        if candidates:
            candidates.sort(key=lambda item: item[0])
            selected[kind] = candidates[-1][1]
    return selected


def expand_uploaded_sync_items(files: list[dict]) -> tuple[list[dict], set[tuple[str, str]]]:
    """展开上传列表中可能包含的 `.zip` 压缩包（如 `语料解析项目接口测试数据20261208.zip`）、`.ok` 标志文件及 base64 内容（含 Zip 炸弹限流防护）。"""
    expanded: list[dict] = []
    ok_markers: set[tuple[str, str]] = set()
    total_uncompressed_bytes = 0
    for item in files:
        if not isinstance(item, dict):
            continue
        fname = Path(str(item.get('filename') or '').strip()).name
        raw_content = item.get('content', '')
        if item.get('encoding') == 'base64' and isinstance(raw_content, str):
            raw_bytes: bytes | str = base64.b64decode(raw_content)
        else:
            raw_bytes = raw_content

        m_ok = SYNC_OK_FILENAME_RE.match(fname)
        if m_ok or fname.lower().endswith('.ok'):
            if m_ok:
                ok_markers.add((m_ok.group(1).lower(), m_ok.group(2)))
            continue

        is_zip = fname.lower().endswith('.zip') or (isinstance(raw_bytes, (bytes, bytearray)) and bytes(raw_bytes[:4]) == b'PK\x03\x04')
        if is_zip:
            zbytes = raw_bytes if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes).encode('latin1')
            with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
                infos = zf.infolist()
                if len(infos) > MAX_SYNC_ZIP_ENTRIES:
                    raise ValueError('SYNC_ZIP_SIZE_LIMIT_EXCEEDED')
                for zinfo in sorted(infos, key=lambda z: z.filename):
                    if zinfo.is_dir():
                        continue
                    read_budget = min(MAX_SYNC_ZIP_SINGLE_BYTES, MAX_SYNC_ZIP_TOTAL_BYTES - total_uncompressed_bytes)
                    if read_budget < 0:
                        raise ValueError('SYNC_ZIP_SIZE_LIMIT_EXCEEDED')
                    with zf.open(zinfo) as zfp:
                        entry_bytes = zfp.read(read_budget + 1)
                    if len(entry_bytes) > read_budget:
                        raise ValueError('SYNC_ZIP_SIZE_LIMIT_EXCEEDED')
                    total_uncompressed_bytes += len(entry_bytes)

                    zbase = Path(zinfo.filename).name
                    if not zbase or zbase.startswith('.'):
                        continue
                    zm_ok = SYNC_OK_FILENAME_RE.match(zbase)
                    if zm_ok or zbase.lower().endswith('.ok'):
                        if zm_ok:
                            ok_markers.add((zm_ok.group(1).lower(), zm_ok.group(2)))
                        continue
                    if SYNC_FILENAME_RE.match(zbase) or SYNC_PREFIX_RE.search(zbase):
                        expanded.append({
                            'filename': zbase,
                            'content': entry_bytes,
                        })
            continue

        expanded.append({
            'filename': fname,
            'content': raw_bytes,
            'file_kind': item.get('file_kind'),
            'sync_date': item.get('sync_date'),
            'ok_file_present': bool(item.get('ok_file_present', False)),
        })
    return expanded, ok_markers
