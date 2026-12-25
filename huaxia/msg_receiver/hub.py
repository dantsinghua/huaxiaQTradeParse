"""SessionEngineHub 组合类：汇总核心会话管理、运维配置、工作流驱动、单轮解析与多渠道接入。"""

from __future__ import annotations

from huaxia.msg_receiver.hub_admin import SessionHubAdminMixin
from huaxia.msg_receiver.hub_core import SessionHubCoreMixin
from huaxia.msg_receiver.hub_dify import SessionHubDifyMixin
from huaxia.msg_receiver.hub_ingest import SessionHubIngestMixin
from huaxia.msg_receiver.hub_turn import SessionHubTurnMixin


class SessionEngineHub(
    SessionHubCoreMixin,
    SessionHubAdminMixin,
    SessionHubDifyMixin,
    SessionHubTurnMixin,
    SessionHubIngestMixin,
):
    """会话级现券 + 资金多引擎调度中心（跨会话并行、单会话严格串行）。"""
