"""现券 Bad Case 评测常量、字段定义、通用归一化工具与基准集加载。"""
from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.spot_badcase import _facade_attr

BENCHMARK_PATH = ROOT / 'datasets' / 'spot_bond' / 'badcase_benchmark_v2.json'
LEDGER_PATH = ROOT / '现券BadCase调研与修复文档' / '04-工作簿2全量BadCase与18段格式化行情对照台账.md'
MESSAGES_PATH = ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl'
DEFAULT_DSL_PATH = ROOT / 'dify' / 'huaxia-spot-bond-context.yml'
DEFAULT_OUT_DIR = ROOT / 'outputs' / 'badcase_eval'

REPORT_SCHEMA = 'huaxia.spot-badcase-eval-report.v1'
COMPARE_SCHEMA = 'huaxia.spot-badcase-eval-compare.v1'
SCORING_VERSION = 'badcase-scorer-1.1'  # 1.1（2026-12-11）：落实现券 Bad Case 裁决单（S1–S5，全部按建议 A）

FIELDS = (
    'bond_code', 'market', 'bond_name', 'our_direction', 'yield_pct',
    'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'filled_volume_wan',
)
NUM_FIELDS = frozenset({'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'filled_volume_wan'})
FIELD_CN = {
    'bond_code': '债券代码', 'market': '市场', 'bond_name': '债券简称', 'our_direction': '本方方向',
    'yield_pct': '本方收益率', 'counter_yield_pct': '对手收益率', 'volume_wan': '本方数量',
    'counter_volume_wan': '对手数量', 'filled_volume_wan': '已成交量',
}
DIRECTION_WORDS = frozenset({'bid', 'ofr', 'bilateral'})
MARKETS = frozenset({'SH', 'SZ', 'IB'})
NUM_TOL = 1e-6

# 01 号文档 §1.2 的 5 大问题域 -> 错误子类（基准集实际有 25 个 primary_type；文档称“20 类”，但表内同样列了 25 行）
DOMAINS: 'OrderedDict[str, list[str]]' = OrderedDict([
    ('D1 主客体槽位污染与空值被填', ['我方价与对手价写反或空字段被填上', '对方缩略语改写了我方数量']),
    ('D2 格式化行情边界与残留', ['格式化行情误落成报价', '行情误写后的状态残留', '格式化行情与同条缩略语优先级错误']),
    ('D3 确认拍板、试探疑问与状态演进', [
        '疑问句之后的价格残留', '确认语没有按对手量更新我方量', '确认语没有按对手价更新我方价',
        '试探失败后未回到原报价', '疑问句改写了报价', '成交价未按对手最新报价', 'ref撤销未识别',
    ]),
    ('D4 方向反转与多券/成交生命周期', [
        '方向识别错误或方向丢失', '成交被写进报价对象', '上下文债券粘连', '成交后上下文仍粘在已成交券',
        '多券一次性询价未拆分', '上下文债券与方向都没带上', '一次性多笔成交未拆分', '在位数字被关联进报价',
        '对手数量标注与原文错位',
    ]),
    ('D5 非标数字与词法边界', ['简称前缀被当成收益率', '债券代码碎片被当成收益率', '价格被当成数量', '未知短回复被当成价格']),
])
SUBTYPE_TO_DOMAIN = {st: dom for dom, sts in DOMAINS.items() for st in sts}

_NUM_RE = re.compile(r'^-?\d+(?:\.\d+)?$')
_BOND_NAME_LINE_RE = re.compile(r'^\d{2}[\u4e00-\u9fffA-Za-z0-9()（）]+$')
_SPLIT_ANNOTATION_RE = re.compile(r'拆|多条|批量|两笔|多笔')
_CANCEL_ANNOTATION_RE = re.compile(r'ref|撤销|撤掉|撤回', re.I)

BASE_TIME = datetime(2026, 12, 8, 9, 0, 0, tzinfo=timezone(timedelta(hours=8)))


def _norm(v: Any) -> str:
    if v is None:
        return ''
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, float):
        return ('%.6f' % v).rstrip('0').rstrip('.')
    return str(v).strip()


def _is_empty(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def _num_eq(v: Any, expected: float) -> bool:
    if _is_empty(v):
        return False
    try:
        return abs(float(v) - float(expected)) < NUM_TOL
    except (TypeError, ValueError):
        return False


def _sha256_file(p: Path) -> str | None:
    try:
        return hashlib.sha256(p.read_bytes()).hexdigest()
    except OSError:
        return None


def _now_iso() -> str:
    return datetime.now(timezone(timedelta(hours=8))).isoformat(timespec='seconds')


def _sha256_py_package(pkg_dir: Path, root_dir: Path) -> str | None:
    if not pkg_dir.is_dir():
        return None
    py_files = sorted(p for p in pkg_dir.rglob('*.py') if p.is_file() and '__pycache__' not in p.parts)
    if not py_files:
        return None
    h = hashlib.sha256()
    for p in py_files:
        digest = _sha256_file(p)
        if digest is None:
            return None
        rel = p.relative_to(root_dir).as_posix()
        h.update(f'{rel}:{digest}\n'.encode('utf-8'))
    return h.hexdigest()


def code_fingerprint() -> dict:
    """被评测代码的指纹（便于比对两次运行之间代码是否变化，聚合现券拆包子模块哈希）。"""
    root_dir = _facade_attr('ROOT', ROOT)
    files = [
        'huaxia/spot_bond_context.py', 'huaxia/spot_bond_parser.py', 'huaxia/spot_bond_workflow.py',
        'dify/huaxia-spot-bond-context.yml',
    ]
    fp = {f: (_sha256_file(root_dir / f) or 'missing')[:16] for f in files}
    for pkg_rel in ('huaxia/spot_context', 'huaxia/spot_parser', 'huaxia/spot_workflow'):
        fp[f'{pkg_rel}/*.py'] = (_sha256_py_package(root_dir / pkg_rel, root_dir) or 'missing')[:16]
    return fp


def load_benchmark(path: Path | str | None = None) -> dict:
    default_bm = _facade_attr('BENCHMARK_PATH', BENCHMARK_PATH)
    p = Path(path) if path else default_bm
    data = json.loads(p.read_text(encoding='utf-8'))
    data['_path'] = str(p)
    data['_sha256'] = _sha256_file(p)
    return data


def split_segments(turns: list[dict]) -> list[list[dict]]:
    """按 Excel 行号断层切分会话段（01 号文档 §1.1：按空行/行号断层切分为独立会话段重放）。"""
    segs: list[list[dict]] = []
    prev_row = None
    for t in turns:
        row = int(t['excel_row'])
        if prev_row is None or row != prev_row + 1:
            segs.append([])
        segs[-1].append(t)
        prev_row = row
    return segs


def build_message(turn: dict, conversation_id: str, k: int) -> dict:
    direction = turn.get('direction') or ('sent' if turn.get('speaker') in ('our', '本方') else 'received')
    return {
        'message_id': str(turn['id']),
        'conversation_id': conversation_id,
        'source_account_id': 'huaxia-spot-badcase-eval',
        'sender_id': 'our-trader' if direction == 'sent' else 'counterparty',
        'message_direction': direction,
        'message_time': (BASE_TIME + timedelta(seconds=k)).isoformat(),
        'raw_text': str(turn.get('raw_text') or ''),
    }
