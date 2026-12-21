"""只传递测试主数据服务的客观候选。应用字段、买卖方向和目标选择由工作流决定。"""
from __future__ import annotations

import re

from huaxia.prompt_injection import scan_prompt_input

_CONTROL_CHAR_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]')
_MAX_SINGLE_QUERY_LEN = 4000
_CHUNK_MAX_LEN = 3800
_CHUNK_OVERLAP = 120

_PUNCT_STRIP = ' \t\r\n,，。！!？?~～、；;·.…👍👌🙏🤝'
_PURE_ACK_SINGLE = frozenset({
    '好', '好的', '好滴', '好嘞', '好哒', '好呀', '好吧', '好啊', '好呢', '好的好的',
    '可以', '可以的', '没问题', '没毛病', '收到', '已收', '已收到',
    '嗯', '嗯嗯', '嗯嗯嗯', '行', '行吧', '行的', '欧克', '是', '是的', '对', '对的',
    '谢谢', '多谢', '感谢', '辛苦', '辛苦了', '麻烦了',
    '稍等', '等下', '等一下', '明白', '明白了', '知道了', '了解',
    'ok', 'okk', 'okkk', 'okay', 'yes', 'no', 'thx', 'thanks', 'done', 'tkn', 'gvn',
    '1',
})
_PURE_ACK_SPLIT_RE = re.compile(r'[\s,，。！!？?~～、；;·.…👍👌🙏🤝]+')


def _is_pure_ack_or_chitchat(text: str) -> bool:
    """保守识别纯应答/寒暄短句，避免触发无意义的同步 ES 查询；任何可能含券/机构/产品的文本一律放行。"""
    s = text.strip(_PUNCT_STRIP)
    if not s or len(s) > 24:
        return False
    low = s.casefold()
    if low in _PURE_ACK_SINGLE:
        return True
    parts = [p for p in _PURE_ACK_SPLIT_RE.split(low) if p]
    if not parts or len(parts) > 4:
        return False
    if any(p == '1' for p in parts):
        return False
    return all(p in _PURE_ACK_SINGLE for p in parts)


def _sanitize_query_text(raw: str) -> str:
    return _CONTROL_CHAR_RE.sub('', raw).strip()


def _split_query_chunks(text: str, *, max_len: int = _CHUNK_MAX_LEN, overlap: int = _CHUNK_OVERLAP) -> list[tuple[int, str]]:
    if len(text) <= _MAX_SINGLE_QUERY_LEN:
        return [(0, text)]
    chunks: list[tuple[int, str]] = []
    n = len(text)
    pos = 0
    while pos < n:
        limit = min(n, pos + max_len)
        end = limit
        aligned_nl = False
        if limit < n:
            nl = text.rfind('\n', pos + max_len // 2, limit)
            if nl >= pos:
                end = nl + 1
                aligned_nl = True
            else:
                sep = max(
                    (text.rfind(ch, pos + (max_len * 3) // 4, limit) for ch in (' ', '\t', '，', ',', '；', ';')),
                    default=-1,
                )
                if sep >= pos:
                    end = sep + 1
        chunk = text[pos:end]
        if chunk.strip():
            chunks.append((pos, chunk))
        if end >= n:
            break
        pos = end if aligned_nl else max(pos + 1, end - min(overlap, max_len // 4))
    return chunks


def _merge_chunk_matches(chunk_results: list[tuple[int, list]]) -> list[dict]:
    merged: dict[tuple, dict] = {}
    order: list[tuple] = []
    for offset, hits in chunk_results:
        for hit in hits:
            if not isinstance(hit, dict):
                continue
            item = dict(hit)
            start = item.get('start')
            end = item.get('end')
            has_span = type(start) is int and type(end) is int
            if has_span and offset:
                item['start'] = start + offset
                item['end'] = end + offset
            ident = item.get('entity_id') or item.get('code') or item.get('entity_code') or item.get('bond_code') or item.get('name')
            key = (
                item.get('entity_type'),
                ident,
                item.get('start') if has_span else None,
                item.get('end') if has_span else None,
                None if has_span else item.get('text'),
            )
            prev = merged.get(key)
            if prev is None:
                merged[key] = item
                order.append(key)
            else:
                try:
                    if float(item.get('score') or 0.0) > float(prev.get('score') or 0.0):
                        merged[key] = item
                except (TypeError, ValueError):
                    pass
    return [merged[k] for k in order]


def workflow_candidates(service, domain, message, history):
    raw = _sanitize_query_text(message.get('raw_text') or '')
    if (not raw or service is None or not callable(getattr(service, 'fuzzy_match_cached', None))
            or _is_pure_ack_or_chitchat(raw)
            or scan_prompt_input({'message': message, 'history': history})['verdict'] == 'block'):
        return None
    spot = domain == 'spot_bond'
    entity_types = ['bond'] if spot else ['institution', 'bond', 'plan', 'product']
    chunks = _split_query_chunks(raw)
    try:
        if len(chunks) == 1:
            query = {'text': chunks[0][1], 'entity_types': entity_types, 'size': 40}
            matches = service.fuzzy_match_cached(query, respect_circuit_breaker=True).get('matches') or []
        else:
            chunk_results = []
            for offset, chunk_text in chunks:
                query = {'text': chunk_text, 'entity_types': entity_types, 'size': 40}
                chunk_hits = service.fuzzy_match_cached(query, respect_circuit_breaker=True).get('matches') or []
                chunk_results.append((offset, chunk_hits))
            matches = _merge_chunk_matches(chunk_results)
    except (OSError, ValueError, TypeError, AttributeError, RuntimeError):
        return {'records': [], 'fuzzy_matches': [], 'es_warnings': [{'code': 'MASTER_LOOKUP_UNAVAILABLE'}]}
    if not spot:
        return {'records': [], 'fuzzy_matches': matches}
    if not matches:
        return None
    records = [
        {**hit, 'bond_code': hit.get('bond_code') or hit.get('code') or hit.get('entity_code'),
         'bond_name': hit.get('bond_name') or hit.get('short_name') or hit.get('name')}
        for hit in matches if isinstance(hit, dict) and hit.get('entity_type') == 'bond'
    ]
    return {'records': records}
