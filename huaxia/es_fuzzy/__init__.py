"""ES 四类主数据同步与自动分词模糊匹配子包。"""
from __future__ import annotations

# 确保无论先导入门面还是直接导入子模块，门面顶层定义与 monkeypatch 同步器均已完成初始化。
import huaxia.es_sync_fuzzy as _facade  # noqa: F401
