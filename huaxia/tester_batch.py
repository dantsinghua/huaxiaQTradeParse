"""现券、资金各自持有独立批次。只运行解析和只读匹配，不接入交易投递或实时会话。

核心实现已拆分为子包 `huaxia.batch_engine`（`errors` / `records` / `parsers` / `job` / `job_attach` / `service`）；
本文件作为 100% 向后兼容薄门面保留全部原有公开与私有符号，供生产入口与回归测试导入和打桩。
"""

from __future__ import annotations

import hashlib  # noqa: F401
import http.client  # noqa: F401
import inspect  # noqa: F401
import itertools  # noqa: F401
import json  # noqa: F401
import logging  # noqa: F401
import os  # noqa: F401
import re  # noqa: F401
import secrets  # noqa: F401
import threading  # noqa: F401
import time  # noqa: F401
import unicodedata  # noqa: F401
import urllib.error  # noqa: F401
import zlib  # noqa: F401
from bisect import bisect_left, insort  # noqa: F401
from collections import Counter, OrderedDict, deque  # noqa: F401
from concurrent.futures import ThreadPoolExecutor  # noqa: F401
from contextlib import nullcontext  # noqa: F401
from copy import deepcopy  # noqa: F401
from datetime import datetime, timedelta, timezone  # noqa: F401
from pathlib import Path  # noqa: F401

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder  # noqa: F401
from huaxia.context_client import (  # noqa: F401
    DIFY_QUOTA_EXHAUSTED,
    DifyContextClient,
    DifyRunError,
    is_dify_quota_exhausted,
    workflow_used_model,
)
from huaxia.context_engine import validate_deal_condition_rule  # noqa: F401
from huaxia.conversation_storage import money_turn_input, money_write_day, rejected_reference  # noqa: F401
from huaxia.es_sync_fuzzy import (  # noqa: F401
    ENABLED_ENTITY_TYPES,
    ENTITY_TYPE_LABELS,
    EsFuzzyService,
    business_es_override,
    discover_sync_txt_files,
    normalize_requested_types,
    validate_es_sync_dir,
)
from huaxia.fuzzy_errors import MatchInputError, fuzzy_error_response  # noqa: F401
from huaxia.identity import build_identity_profile_from_env  # noqa: F401
from huaxia.money_fields import MONEY_DOMAIN, MONEY_LABELS, money_detail  # noqa: F401
from huaxia.money_scoring import money_compare  # noqa: F401
from huaxia.persistence import MessageIdConflictError, compute_immutable_message_sha256  # noqa: F401
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities  # noqa: F401
from huaxia.repo_parser.money_rows import project_money_rows, validate_money_workflow_rows  # noqa: F401
from huaxia.repo_parser.rules import sync_repo_deals  # noqa: F401
from huaxia.repo_parser.targets import reconcile_money_target  # noqa: F401
from huaxia.spot_reference import add_reference_risk, prepare_reference  # noqa: F401
from huaxia.terminal_messages import SPOT_DEAL_FIELDS, legacy_playback_message, playback_message  # noqa: F401
from huaxia.tester_batch_io import (  # noqa: F401
    FUZZY_DOMAIN,
    HEADERS,
    KEYS,
    associate,
    associate_fuzzy,
    import_fuzzy_workbook,
    import_workbook,
)
from huaxia.tester_replay import WORKFLOW_RESULT_ERRORS, workflow_error_id  # noqa: F401
from huaxia.workflow_candidates import workflow_candidates  # noqa: F401
from scripts.spot_eval.bank_review import adjudicate, is_bank_feedback  # noqa: F401
from scripts.spot_eval.fields import filled, message, quote_parts  # noqa: F401
from scripts.spot_eval.original import business_rows, pair_details, projection_context  # noqa: F401
from scripts.spot_eval.project import (  # noqa: F401
    bond_info_records,
    bond_match,
    convert,
    inquiry_ids,
    local_fuzzy_service,
)
from scripts.spot_eval.scoring import score_message  # noqa: F401

from huaxia.batch_engine._facade import register_facade_originals
from huaxia.batch_engine.errors import (  # noqa: F401
    BatchError,
    BatchProgramError,
    TASK_TYPE_LABELS,
    _ACTIVE_PHASES,
    _BATCH_ROW_FILTERS,
    _BATCH_VALUE_CODES,
    _DEFAULT_TURN_SNAPSHOTS_MAX_BYTES,
    _FIELDS,
    _FUZZY_EMPTY_GOLD,
    _FUZZY_GATEWAY_ERROR_REASONS,
    _JOB_SEQ,
    _LABELS,
    _MONEY_RESULT_REASONS,
    _QUOTA_NOTICE,
    _SAFE_DIFY_CODES,
    _SECRET_RE,
    _TERMINAL_PHASES,
    _classify_batch_exception,
    _now_beijing_str,
    _redact_secrets,
    _safe_fuzzy_error_message,
    format_fuzzy_matches,
    fuzzy_hit_matches_gold,
    validate_fuzzy_options,
)
from huaxia.batch_engine.job import BatchJob  # noqa: F401
from huaxia.batch_engine.parsers import (  # noqa: F401
    GatewayFuzzyBatchParser,
    LocalFuzzyBatchParser,
    LocalPureRuleBatchParser,
    MoneyWorkflowParser,
    ReceiverReplayParser,
    WorkflowParser,
    _FallbackEsFuzzyService,
    _LocalDslClient,
    _MONEY_LOCAL_CACHE,
    _MONEY_LOCAL_KINDS,
    _MONEY_LOCAL_LOCK,
    _MoneyLookup,
    _TesterBondLookup,
    _batch_mode,
    _configured_standalone_fuzzy_service,
    _gateway_match,
    _load_money_local_service,
    _probe_gateway_replay,
    _standalone_timeout,
    configured_fuzzy_parser,
    configured_parser,
    money_local_fuzzy_service,
)
from huaxia.batch_engine.records import (  # noqa: F401
    _bank_label,
    _check_bank_links,
    _compare,
    _count_original,
    _fields,
    _mark,
    _plain,
    _project,
    _review_spot,
    _row,
    _workflow_records,
    local_parts,
)
from huaxia.batch_engine.service import BatchRowBudget, BatchService  # noqa: F401

register_facade_originals(globals())
