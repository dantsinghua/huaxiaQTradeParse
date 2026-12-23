"""把模拟页的只读轮次视图嵌入跑批页，保留两页独立的启动和会话管理。"""
from __future__ import annotations


def _fragment(source: bytes, start: bytes, end: bytes) -> bytes:
    if source.count(start) != 1 or source.count(end) != 1:
        raise ValueError('测试台共享视图标记缺失或重复')
    body, found, _ = source.partition(start)[2].partition(end)
    if not found or not body.strip():
        raise ValueError('测试台共享视图标记次序有误')
    return body


def render_batch_page(batch_html: bytes, tester_html: bytes) -> bytes:
    """只拼接受控静态资源，不拼入本地预设、请求参数或批次数据。"""
    template = b'<!-- batch-inspector-template -->'
    functions = b'/* batch-inspector-functions */'
    if batch_html.count(template) != 1 or batch_html.count(functions) != 1:
        raise ValueError('跑批页缺少共享视图插槽')
    styles = _fragment(tester_html, b'<style>', b'</style>').replace(b':root {', b':host {', 1)
    cards = _fragment(tester_html, b'<!-- turn-cards:start -->', b'<!-- turn-cards:end -->')
    es_cards = (
        b'<div id="es-inspector-group" class="domain-inspector-group" style="display:none;flex-direction:column;gap:14px;">'
        + _fragment(tester_html, b'<!-- es-cards:start -->', b'<!-- es-cards:end -->')
        + b'</div>'
    )
    code = b'\n'.join(
        _fragment(tester_html, b'/* turn-view:' + name + b':start */', b'/* turn-view:' + name + b':end */')
        for name in (b'format', b'business', b'turn', b'inquiry', b'entities', b'fuzzy')
    )
    return batch_html.replace(template, b'<style>' + styles + b'</style>' + cards + es_cards).replace(functions, code)
