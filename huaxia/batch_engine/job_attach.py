"""BatchJob 快照存储、详情回读、导出快照与补标核对 Mixin。"""

from __future__ import annotations

import hashlib
import json
import time
import zlib
from bisect import bisect_left, insort
from collections import Counter
from copy import deepcopy
from types import SimpleNamespace

from huaxia.batch_engine._facade import facade_attr
from huaxia.batch_engine.errors import BatchError, fuzzy_hit_matches_gold
from huaxia.batch_engine.records import (
    _bank_label,
    _check_bank_links,
    _count_original,
    _mark,
    _plain,
    _review_spot,
    _row,
)
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.tester_batch_io import FUZZY_DOMAIN, associate, associate_fuzzy
from scripts.spot_eval.original import business_rows


class BatchJobAttachMixin:
    """为 BatchJob 提供导出快照、详情回读、受限内存快照落盘与后补标注核对能力。"""

    def export_snapshot(self):
        """在短临界区内构造不可变导出快照，使 XLSX 压缩完全无锁进行。"""
        time_mod = facade_attr('time', time)
        with self.lock:
            self.last_access = time_mod.monotonic()
            if self.phase != 'completed':
                raise BatchError(409, '本批尚未完成。')
            return SimpleNamespace(
                id=self.id,
                mode=self.mode,
                domain=self.domain,
                items=list(self.items),
                rows={k: dict(v) for k, v in self.rows.items()},
                details={k: list(v) for k, v in self.details.items()},
                version=self.version,
                workflow_id=self.workflow_id,
                run_ids=dict(self.run_ids),
                workflow_ids=dict(self.workflow_ids),
                deal_revisions=dict(self.deal_revisions),
                receipt_confirmations=dict(self.receipt_confirmations),
            )

    def detail(self, key):
        return self.detail_with_version(key)[0]

    def detail_with_version(self, key):
        time_mod = facade_attr('time', time)
        with self.lock:
            self.last_access = time_mod.monotonic()
            if key not in self.rows:
                raise BatchError(404, '找不到这条消息。')
            version = self.version
            data = self.turn_snapshots.get(key)
            evidence = dict(self.turn_evidence[key]) if key in self.turn_evidence else None
            result = {
                'row': dict(self.rows[key]),
                'details': self.details.get(key, []),
                'run_id': self.run_ids.get(key, ''),
                'used_llm': self.used_llm.get(key),
                'workflow_id': self.workflow_ids.get(
                    key, '' if self.receiver_replay or self.rows[key]['error'] else self.workflow_id,
                ),
                'error': self.rows[key]['error'],
            }
        if data:
            if self.domain == FUZZY_DOMAIN:
                result['es_result'] = json.loads(zlib.decompress(data))
            else:
                result['turn'] = json.loads(zlib.decompress(data))
                if self.domain == MONEY_DOMAIN:
                    result['inquiry_history'] = self._money_history(result['turn'])
        elif evidence is not None:
            result['turn_evicted'] = True
            result['turn_evidence'] = evidence
        return result, version

    def _store_fuzzy_snapshot(self, key, es_result, packed):
        self.turn_evidence[key] = {
            'domain': FUZZY_DOMAIN,
            'match_count': len(es_result.get('matches') or []),
            'top_k': self.fuzzy_top_k,
            'entity_types': list(self.fuzzy_entity_types),
        }
        old = self.turn_snapshots.pop(key, None)
        if old is not None:
            old_size = len(old) if isinstance(old, (bytes, bytearray, memoryview)) else len(str(old).encode('utf-8'))
            self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - old_size)
        size = len(packed) if isinstance(packed, (bytes, bytearray, memoryview)) else len(str(packed).encode('utf-8'))
        if size <= self._turn_snapshots_max_bytes:
            while self.turn_snapshots and self._turn_snapshots_bytes + size > self._turn_snapshots_max_bytes:
                _, evicted = self.turn_snapshots.popitem(last=False)
                ev_size = len(evicted) if isinstance(evicted, (bytes, bytearray, memoryview)) else len(str(evicted).encode('utf-8'))
                self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - ev_size)
            self.turn_snapshots[key] = packed
            self._turn_snapshots_bytes += size

    def _store_turn(self, key, turn, packed):
        """在提交这一轮的锁内登记明细引用，并按总字节预算淘汰最旧快照，防止超大跑批 OOM。"""
        msg_obj = turn.get('message') if isinstance(turn.get('message'), dict) else {}
        biz_rows = turn.get('business_rows')
        valid_biz_rows = isinstance(biz_rows, list) and all(isinstance(item, dict) for item in biz_rows)
        self.turn_evidence[key] = {
            'domain': turn.get('domain'),
            'session_id': turn.get('session_id'),
            'turn_no': turn.get('turn_no'),
            'workflow_id': turn.get('workflow_id'),
            'workflow_run_id': turn.get('workflow_run_id'),
            'execution_engine': turn.get('execution_engine'),
            'business_rows_valid': valid_biz_rows,
            'business_row_count': len(biz_rows) if valid_biz_rows else None,
            'message_id': msg_obj.get('message_id'),
            'conversation_id': msg_obj.get('conversation_id'),
            'source_sequence': msg_obj.get('source_sequence'),
            'message_direction': msg_obj.get('message_direction'),
            'our_trader_name': msg_obj.get('our_trader_name'),
            'counterparty_name': msg_obj.get('counterparty_name'),
            'message_time': msg_obj.get('message_time'),
            'raw_text_sha256': (
                hashlib.sha256(msg_obj['raw_text'].encode('utf-8')).hexdigest()
                if isinstance(msg_obj.get('raw_text'), str)
                else None
            ),
        }
        old = self.turn_snapshots.pop(key, None)
        if old is not None:
            old_size = len(old) if isinstance(old, (bytes, bytearray, memoryview)) else len(str(old).encode('utf-8'))
            self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - old_size)
        size = len(packed) if isinstance(packed, (bytes, bytearray, memoryview)) else len(str(packed).encode('utf-8'))
        if size <= self._turn_snapshots_max_bytes:
            while self.turn_snapshots and self._turn_snapshots_bytes + size > self._turn_snapshots_max_bytes:
                _, evicted = self.turn_snapshots.popitem(last=False)
                ev_size = len(evicted) if isinstance(evicted, (bytes, bytearray, memoryview)) else len(str(evicted).encode('utf-8'))
                self._turn_snapshots_bytes = max(0, self._turn_snapshots_bytes - ev_size)
            self.turn_snapshots[key] = packed
            self._turn_snapshots_bytes += size
        if self.domain == 'spot_bond':
            analysis = (turn.get('engine_result') or {}).get('message_analysis') or {}
            changes = [v for v in analysis.get('deal_revisions') or []
                       if isinstance(v, dict) and v.get('status') == 'modified']
            if changes:
                self.deal_revisions[key] = deepcopy(changes)
            # 回执仅供核对，独立存放当前轮证据。快照淘汰后也不回查可能已改户的会话末态。
            confirmations = [v for v in analysis.get('receipt_confirmations') or ()
                             if isinstance(v, dict) and v.get('status') == 'confirmed'
                             and v.get('counts_as_deal') is False and (v.get('original_deal_id') or v.get('deal_id'))]
            if confirmations:
                self.receipt_confirmations[key] = deepcopy(confirmations)
            else:
                self.receipt_confirmations.pop(key, None)
            return
        if self.domain != MONEY_DOMAIN or turn.get('domain') != MONEY_DOMAIN:
            return
        view = turn.get('ui_view') or {}
        links = view.get('money_row_links') or ()
        if not links or len(links) != len(view.get('money_rows') or ()) or type(turn.get('turn_no')) is not int:
            return
        scope = turn.get('session_id'), turn.get('session_epoch')
        refs = set()
        for link in links:
            if not isinstance(link, dict):
                continue
            kind = 'inquiry_id' if link.get('inquiry_id') else 'quote_id'
            if isinstance(link.get(kind), str) and link[kind]:
                refs.add((kind, link[kind]))
        for ref in refs:
            insort(self._money_detail_index.setdefault((scope, ref), []), (turn['turn_no'], key))

    def _money_history(self, turn):
        """只回读当前可见询价的来源快照。明细选择和版本校验仍复用模拟对话的控件。"""
        view = turn.get('ui_view') or {}
        sources, refs = set(), set()
        for inquiry in view.get('money_inquiries') or ():
            sources.update(inquiry.get('source_message_ids') or ())
            sources.update((inquiry.get('created_message_id'), inquiry.get('updated_message_id')))
            refs.add(('inquiry_id', inquiry.get('inquiry_id')))
            refs.update(('quote_id', ref) for ref in (
                inquiry.get('quote_id'), inquiry.get('business_quote_id'), *(inquiry.get('related_quote_ids') or ()),
            ) if ref)
        sources.discard(view.get('message_id'))
        scope = turn.get('session_id'), turn.get('session_epoch')
        keys = {mid.removeprefix(self.id + '-') for mid in sources if isinstance(mid, str) and mid}
        linked = set()
        with self.lock:
            for ref in refs:
                records = self._money_detail_index.get((scope, ref), ())
                pos = bisect_left(records, (turn.get('turn_no') or 0,))
                if pos:
                    linked.add(records[pos - 1][1])
            snapshots = {k: self.turn_snapshots.get(k) for k in keys | linked}
        history = []
        for key, data in snapshots.items():
            if not data:
                continue
            prior = json.loads(zlib.decompress(data))
            if (prior.get('domain') != MONEY_DOMAIN or prior.get('session_id') != turn.get('session_id')
                    or prior.get('session_epoch') != turn.get('session_epoch')
                    or (key not in linked and (prior.get('ui_view') or {}).get('message_id') not in sources)
                    or not 0 < (prior.get('turn_no') or 0) < (turn.get('turn_no') or 0)):
                continue
            history.append({k: prior[k] for k in (
                'domain', 'session_id', 'session_epoch', 'turn_no', 'ui_view', 'business_rows',
                'parser', 'risk_flags', 'review_flags',
            ) if k in prior})
        return sorted(history, key=lambda t: t['turn_no'])

    def attach(self, labels):
        time_mod = facade_attr('time', time)
        with self.lock:
            self.last_access = time_mod.monotonic()
            if self.phase != 'completed':
                raise BatchError(409, '请等待本批解析完成后再核对。')
            start_version = self.version
            items_snap = list(self.items)
            rows_snap = {k: dict(v) for k, v in self.rows.items()}
            results_snap = {k: self.results[k] for k in self.results}
            business_snap = {k: self.business[k] for k in self.business}
        # 关联与评分全部在锁外完成，避免大表补标阻塞状态轮询与其他请求
        if self.domain == FUZZY_DOMAIN:
            associate_fuzzy_fn = facade_attr('associate_fuzzy', associate_fuzzy)
            links, missing = associate_fuzzy_fn(items_snap, labels)
            rows, details = {}, {}
            totals = Counter(matched=len(links), unparsed=len(missing), unlabeled=len(items_snap) - len(links))
            for item in items_snap:
                key = item['mid']
                matches = results_snap.get(key, [])
                row = dict(rows_snap[key])
                if key in links:
                    label = links[key]
                    gold_text = str(label.get('gold_text') or '')
                    row['gold_text'] = gold_text
                    passed = (not row.get('error')) and fuzzy_hit_matches_gold(matches, gold_text)
                    row['verdict'] = 'pass' if passed else 'fail'
                    rows[key] = row
                    details[key] = [{
                        'status': 'passed' if passed else 'failed',
                        'gold_text': gold_text,
                        'matched_text': row.get('matched_text', ''),
                        'match_count': row.get('match_count', len(matches)),
                        'matches': matches,
                    }]
                    totals.update(
                        graded=1,
                        passed=int(passed),
                        failed_details=int(not passed),
                        graded_messages=1,
                        passed_messages=int(passed),
                    )
                else:
                    row['gold_text'] = ''
                    row['verdict'] = 'unlabeled'
                    rows[key] = row
                    details[key] = [{
                        'status': 'raw',
                        'gold_text': '',
                        'matched_text': row.get('matched_text', ''),
                        'match_count': row.get('match_count', len(matches)),
                        'matches': matches,
                    }]
            for i, label in enumerate(missing):
                key = f'u{i + 1}'
                row = _row(label, key, 'missing', domain=FUZZY_DOMAIN)
                gold_text = str(label.get('gold_text') or '')
                row['gold_text'] = gold_text
                rows[key] = row
                details[key] = [{
                    'status': 'unparsed',
                    'gold_text': gold_text,
                    'matched_text': '',
                    'match_count': 0,
                    'matches': [],
                }]
        else:
            bank = self.domain == 'spot_bond' and any(_bank_label(label) for label in labels)
            terminal = bool(items_snap and items_snap[0].get('terminal'))
            if any(bool(label.get('terminal')) != terminal for label in labels):
                raise BatchError(400, '原始消息和补充标注必须使用同一版本的输入列。')
            partial = set() if terminal or self.domain == MONEY_DOMAIN or bank else None
            associate_fn = facade_attr('associate', associate)
            links, missing = associate_fn(items_snap, labels, partial_repeats=partial)
            if bank:
                _check_bank_links(items_snap, links, partial)
            rows, details = {}, {}
            totals = Counter(matched=len(links), unparsed=len(missing), unlabeled=len(items_snap) - len(links))
            review_spot_fn = facade_attr('_review_spot', _review_spot)

            def clean_row(key):
                return {k: v for k, v in rows_snap[key].items() if k not in ('label_warning', 'bank_input', 'bank_review')}

            # P1-F5: 统一按 items_snap 原序重建 rows（不把未标注行甩到后半段打乱源序），仅未解析标注追加在末尾。
            for item in items_snap:
                key = item['mid']
                if key in links:
                    rows[key] = clean_row(key)
                    if partial and key in partial:
                        rows[key]['label_warning'] = '同文重复且仅部分标注，按出现顺序关联，请核对'
                    details[key] = self._grade(item, links[key]['gold'], results_snap[key])
                    _mark(rows[key], details[key], totals)
                    if self.domain == 'spot_bond':
                        actual = business_snap[key] if business_snap.get(key) is not None else business_rows({'records': results_snap[key]})
                        review_spot_fn(rows[key], item, links[key], actual, totals)
                else:
                    rows[key] = dict(clean_row(key), verdict='unlabeled')
                    details[key] = _plain(results_snap[key], fields=self.fields)
                    if self.domain == 'spot_bond':
                        _count_original(totals, [], results_snap[key], failed=bool(rows[key].get('error')))
            for i, item in enumerate(missing):
                key = f'u{i + 1}'
                rows[key] = _row(item, key, 'missing', domain=self.domain)
                details[key] = _plain(item['gold'], missing=True, fields=self.fields)
                if self.domain == 'spot_bond' and _bank_label(item):
                    totals['bank_unparsed'] += 1
                    rows[key]['bank_input'] = bool(item.get('bank_input'))
                    rows[key]['bank_review'] = {
                        'status': 'unparsed', 'category': '未关联', 'bad': [], 'recovered': False,
                        'observed_bad': [], 'replay': '未关联',
                        'basis': '没有找到对应的原始消息，单列为未解析，不计入行方分母',
                    }
        budget = self._row_budget
        if budget is not None:
            with budget.lock:
                with self.lock:
                    if not budget.contains_job_locked(self):
                        raise BatchError(404, '本批已失效，请重新上传。')
                    if self.phase != 'completed' or self.version != start_version:
                        raise BatchError(409, '批次状态在核对期间发生变化，请重试。')
                    new_count = len(rows)
                    if new_count > budget.max_total_rows:
                        raise BatchError(
                            400,
                            f'核对后总行数（{new_count}）超过系统允许的总行数上限（{budget.max_total_rows}），请拆分标注文件后再核对。',
                        )
                    delta = new_count - len(self.rows)
                    if delta > 0:
                        budget.ensure_capacity_locked(delta, exclude_job=self)
                    self.rows, self.details, self.totals = rows, details, totals
                    self.mode = 'gold'
                    self.version += 1
                    self.reset_version = self.version
                    self.log.clear()
                    self.last_access = time_mod.monotonic()
                    return self.snapshot()
        with self.lock:
            if self.phase != 'completed' or self.version != start_version:
                raise BatchError(409, '批次状态在核对期间发生变化，请重试。')
            self.rows, self.details, self.totals = rows, details, totals
            self.mode = 'gold'
            self.version += 1
            self.reset_version = self.version
            self.log.clear()
            self.last_access = time_mod.monotonic()
            return self.snapshot()
