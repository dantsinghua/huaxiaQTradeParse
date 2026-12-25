"""资金跑批断点续跑索引校验与原子发布。"""
from __future__ import annotations

import contextlib
import json
import os
from pathlib import Path
import shutil

from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import bind_checkpoint_version, digest, iter_rows, read_row
from scripts.money_batch import _facade_attr

_MONEY_INDEX = 'runs.resume.jsonl'


class _MoneyTurns:
    """按输出顺序多次读取已落盘轮次，报表只需迭代和长度。"""

    def __init__(self, path: Path, offset: int, count: int):
        self.path, self.offset, self.count = path, offset, count

    def __len__(self):
        return self.count

    def __iter__(self):
        with self.path.open('rb') as fp:
            fp.seek(self.offset)
            for _ in range(self.count):
                yield json.loads(fp.readline())


def _money_checkpoint(row: dict, generation: str, case_index: int, case_digest: str) -> dict:
    return {
        'generation': generation,
        'case_index': case_index,
        'case_digest': case_digest,
        'record_digest': digest([generation, case_index, case_digest, row]),
    }


def _load_saved_money_turns(
    output_dir: Path, case_digests: dict, case_sizes: dict, input_digests: dict, mode: str, required_ids: tuple,
    *, provisional: bool = False,
) -> dict:
    """只信同代、逐行摘要一致且连续成功的完整用例。历史裸 runs 文件不能续跑。"""
    saved = {}
    index_path = output_dir / _MONEY_INDEX
    for partial, path in ((False, output_dir / 'runs.jsonl'), (True, output_dir / 'runs.partial.jsonl')):
        if not path.is_file() or (not partial and not index_path.is_file()):
            continue
        pending = {}
        with contextlib.ExitStack() as stack:
            fp = stack.enter_context(path.open('rb'))
            index = None if partial else iter_rows(stack.enter_context(index_path.open('rb')))
            for location, row in iter_rows(fp):
                meta = (row or {}).pop('_checkpoint', None) if partial else next(index, (None, None))[1]
                if not row or not isinstance(meta, dict) or not isinstance(row.get('suite'), str):
                    # 截断记录不能连接两段会话，已完整校验的其他会话仍可复用。
                    pending.clear()
                    continue
                idx = meta.get('case_index')
                if type(idx) is not int:
                    continue
                key = (row['suite'], idx)
                saved.pop(key, None)
                generation = meta.get('generation')
                if (key not in case_digests or not isinstance(generation, str) or not generation
                        or row.get('execution') != 'succeeded' or row.get('total_turns') != case_sizes[key]
                        or meta != _money_checkpoint(row, generation, idx, case_digests[key])):
                    pending.pop(key, None)
                    continue
                if row.get('turn_index') == 1:
                    pending[key] = dict(generation=generation, partial=partial, offsets=[])
                slot = pending.get(key)
                if (not slot or slot['generation'] != generation
                        or row.get('turn_index') != len(slot['offsets']) + 1):
                    pending.pop(key, None)
                    continue
                evidence = row.get('evidence') or {}
                message = row.get('message')
                result = row.get('result')
                if (not isinstance(evidence, dict) or not isinstance(message, dict) or not isinstance(result, dict)
                        or digest(message) != input_digests[key, row['turn_index']]
                        or not bind_checkpoint_version(slot, mode, evidence, evidence.get('parser_trace') or {},
                                                       required_ids, provisional=provisional)):
                    pending.pop(key)
                    continue
                try:
                    validate_workflow_identity(message, result, result.get('state') or {})
                    if 'state' in row:
                        validate_workflow_identity(message, result, row['state'])
                except ValueError:
                    pending.pop(key)
                    continue
                slot['offsets'].append((location, meta['record_digest']))
                if len(slot['offsets']) == case_sizes[key]:
                    saved[key] = pending.pop(key)
    return saved


def _publish_money_turns(output_dir: Path, slots: dict, case_digests: dict, case_sizes: dict) -> int:
    """重排时一次只读一轮，公开 runs.jsonl 不增加内部检查点字段。"""
    os_mod = _facade_attr('os', os)
    runs_path = output_dir / 'runs.jsonl'
    index_path = output_dir / _MONEY_INDEX
    partial = output_dir / 'runs.partial.jsonl'
    tmp = runs_path.with_suffix('.jsonl.tmp')
    index_tmp = index_path.with_suffix('.jsonl.tmp')
    with contextlib.ExitStack() as stack:
        readers = {True: stack.enter_context(partial.open('rb'))}
        if any(not slot['partial'] for slot in slots.values()):
            readers[False] = stack.enter_context(runs_path.open('rb'))
        runs = stack.enter_context(tmp.open('wb'))
        index = stack.enter_context(index_tmp.open('wb'))
        collateral_offset = 0
        for key, case_digest in case_digests.items():
            slot = slots[key]
            if len(slot['offsets']) != case_sizes[key]:
                raise ValueError('INCOMPLETE_MONEY_CHECKPOINT')
            for location, expected in slot['offsets']:
                row = read_row(readers[slot['partial']], location)
                row.pop('_checkpoint', None)
                meta = _money_checkpoint(row, slot['generation'], key[1], case_digest)
                if meta['record_digest'] != expected:
                    raise ValueError('INVALID_MONEY_CHECKPOINT')
                runs.write((json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8'))
                index.write((json.dumps(meta) + '\n').encode('utf-8'))
            if key[0] == 'repo_context':
                collateral_offset = runs.tell()
    # 先替换轻量索引。若结果文件被占用，恢复原索引并保留完整增量日志。
    backup = index_path.with_suffix('.jsonl.previous') if index_path.is_file() else None
    if backup is not None:
        shutil.copyfile(index_path, backup)
    try:
        os_mod.replace(index_tmp, index_path)
    except BaseException:
        if backup is not None:
            backup.unlink(missing_ok=True)
        raise
    try:
        os_mod.replace(tmp, runs_path)
    except BaseException:
        if backup is not None:
            os_mod.replace(backup, index_path)
        else:
            index_path.unlink(missing_ok=True)
        raise
    if backup is not None:
        backup.unlink(missing_ok=True)
    partial.unlink(missing_ok=True)
    return collateral_offset
