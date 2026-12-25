"""统一关系型数据库持久化子包（SQLite WAL + MySQL 8 InnoDB）。"""
from __future__ import annotations

# 确保无论先导入门面还是直接导入子模块，门面顶层定义与 monkeypatch 同步器均已完成初始化。
import huaxia.persistence as _facade  # noqa: F401
