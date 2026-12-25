#!/usr/bin/env python3
"""华夏理财（现券 + 资金）独立纯后端消息接收、会话级实时 Dify/DSL 解析与现券三路下游推送服务 (msg_receiver)。

核心实现已按职责拆分为子包 `huaxia.msg_receiver`（`common` / `dsl_runtime` / `ui_views` /
`downstream` / `hub_core` / `hub_admin` / `hub_dify` / `hub_turn` / `hub_ingest` / `hub` /
`http_server` / `http_routes` / `http_post_routes` / `runtime`）。
本文件作为 100% 向后兼容薄门面与 CLI 入口，保留全部公开/私有符号重导出及直接依赖声明。
"""
from __future__ import annotations

import argparse  # noqa: F401
import base64  # noqa: F401
from collections import Counter, OrderedDict, deque  # noqa: F401
from concurrent.futures import ThreadPoolExecutor  # noqa: F401
import copy  # noqa: F401
from contextlib import ExitStack, contextmanager, nullcontext  # noqa: F401
from datetime import datetime, timedelta, timezone  # noqa: F401
import hashlib  # noqa: F401
import hmac  # noqa: F401
import http.client  # noqa: F401
import http.server  # noqa: F401
import inspect  # noqa: F401
import json  # noqa: F401
import logging  # noqa: F401
from logging.handlers import RotatingFileHandler  # noqa: F401
import os  # noqa: F401
from pathlib import Path
import re  # noqa: F401
import signal  # noqa: F401
import socketserver  # noqa: F401
import ssl  # noqa: F401
import stat  # noqa: F401
import sys
import tempfile  # noqa: F401
import threading  # noqa: F401
import time  # noqa: F401
import urllib.error  # noqa: F401
import urllib.parse  # noqa: F401
import urllib.request  # noqa: F401
import uuid  # noqa: F401
import weakref  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
_VENDOR_DIR = ROOT / 'vendor'
if _VENDOR_DIR.is_dir() and str(_VENDOR_DIR) not in sys.path:
    sys.path.insert(0, str(_VENDOR_DIR))

# 显式保留 es_sync_fuzzy 直接导入，确保离线预检 `_trace_huaxia_imports` 静态追踪可达。
from huaxia.es_sync_fuzzy import (  # noqa: E402, F401
    EsFuzzyService,
    NoRedirectHandler,
    _url_origin_tuple,
    business_es_override,
    validate_es_sync_dir,
    validate_outbound_http_url,
)
from huaxia.bond_identity import bond_code_parts, bond_risk_text, bound_bond_entity  # noqa: E402, F401
from huaxia.bond_parser import BondPipeline, format_epoch_ms  # noqa: E402, F401
from huaxia.bond_parser.business_view import build_bond_business_rows  # noqa: E402, F401
from huaxia.bond_parser.extractors import parse_message_datetime  # noqa: E402, F401
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields  # noqa: E402, F401
from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyContextClient, is_dify_quota_exhausted, workflow_used_model  # noqa: E402, F401
from huaxia.context_engine import _instant, _scope_date, validate_deal_condition_rule  # noqa: E402, F401
from huaxia.conversation_storage import (  # noqa: E402, F401
    clean_money_state,
    money_turn_input,
    money_write_day,
    rejected_reference,
    repo_parser_state,
)
from huaxia.corpus_io import (  # noqa: E402, F401
    build_preset_catalog,
    build_presets,
    build_template_csv_bytes,
    build_template_xlsx_bytes,
    decode_uploaded_messages,
    parse_four_column_text,
    read_es_sample_bytes,
)
from huaxia.fuzzy_errors import log_fuzzy_error, match_error_response  # noqa: E402, F401
from huaxia.identity import (  # noqa: E402, F401
    DEFAULT_OWN_IDENTITY_PROFILE,
    build_identity_profile_from_env,
    extract_identity_profile,
    has_explicit_own_institution_evidence,
    message_counterparty_org,
    normalize_identity_profile,
    resolve_sender_party,
    slot_entity_matches,
)
from huaxia.im_protocol import (  # noqa: E402, F401
    ImEventError,
    build_dispatch_payload,
    build_repo_raw_event,
    event_digest,
    legacy_event,
    legacy_scope,
    normalize_event,
    parse_time_ms,
    repair_digest,
)
from huaxia.integrations import (  # noqa: E402, F401
    PARSE_LEASE_SECONDS,
    BackgroundIntegrationCoordinator,
    SourceAuthRegistry,
    maintain_parse_lease,
    sign_webhook_payload,
    verify_webhook_signature,
)
from huaxia.master_db_source import MasterDataDbSource  # noqa: E402, F401
from huaxia.media_store import FileUploadError, MediaStore, parse_upload  # noqa: E402, F401
from huaxia.money_brokers import broker_label_id, broker_name  # noqa: E402, F401
from huaxia.money_fields import money_view_rows  # noqa: E402, F401
from huaxia.mq_publisher import MqQueuePublisher  # noqa: E402, F401
from huaxia.parser_images import available_images  # noqa: E402, F401
from huaxia.parser_router import (  # noqa: E402, F401
    DOMAIN_TO_PARSER,
    PARSER_TO_DOMAIN,
    ParserMasterRouter,
    RouteDecision,
    normalize_parser_target,
)
from huaxia.persistence import (  # noqa: E402, F401
    BatchIdConflictError,
    MessageIdConflictError,
    StorageConflictError,
    UnifiedRelationalStore,
    build_relational_store_from_env,
    compute_immutable_message_sha256,
    epoch_ms_now,
    image_meta_from_payload,
    inquiry_turn_status,
    legacy_message_digests,
    merge_inquiry_results,
)
from huaxia.repo_parser import RepoPipeline  # noqa: E402, F401
from huaxia.repo_parser.business_view import build_repo_business_rows  # noqa: E402, F401
from huaxia.repo_parser.collateral_binding import collateral_inquiry_id, collateral_warnings  # noqa: E402, F401
from huaxia.repo_parser.fuzzy_enrichment import (  # noqa: E402, F401
    account_binding,
    enrich_authoritative_ocr_result,
    enrich_repo_result_with_fuzzy_entities,
    reconcile_ocr_review_flags,
)
from huaxia.repo_parser.money_rows import collateral_turn_records, displayed_bond, project_money_rows  # noqa: E402, F401
from huaxia.repo_parser.mq_format import build_repo_mq_messages, build_repo_raw_message_mq_item  # noqa: E402, F401
from huaxia.repo_parser.ocr_projection import complete_ocr_rows  # noqa: E402, F401
from huaxia.repo_parser.targets import inquiry_targets, money_effect_blocked, reconcile_money_target  # noqa: E402, F401
from huaxia.session_dispatcher import SessionParallelDispatcher, build_session_pair_id  # noqa: E402, F401
from huaxia.spot_bond_context import SPOT_INTENT_LABELS_CN, is_market_quote_intent  # noqa: E402, F401
from huaxia.spot_reference import add_reference_risk, prepare_reference  # noqa: E402, F401
from huaxia.terminal_messages import history_message, private_context_rows, terminal_session_id, terminal_timestamp  # noqa: E402, F401
from huaxia.tester_jobs import ParseStoreUnavailable, SessionBusy, TesterJobs  # noqa: E402, F401
from huaxia.tester_live_runtime import LiveChannel, check_scope, exclusive_directory, make_channel, tester_paths, tester_settings  # noqa: E402, F401
from huaxia.tester_replay import ReplayRegistry, validate_tester_result  # noqa: E402, F401
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates  # noqa: E402, F401
from huaxia.workflow_wire import (  # noqa: E402, F401
    load_workflow_side_output,
    loads_workflow_field,
    loads_workflow_object,
    restore_message_analysis_side,
    restore_workflow_object,
    restore_workflow_side_outputs,
    workflow_state_input,
)
from huaxia.ws_hub import MqWebSocketStreamHub  # noqa: E402, F401

from huaxia.msg_receiver._facade import register_facade_originals  # noqa: E402
from huaxia.msg_receiver.common import (  # noqa: E402, F401
    CST_TZ,
    DEAL_STAGE_LABELS_CN,
    MONEY_FIELD_LABELS_CN,
    MONEY_INTENT_LABELS_CN,
    MONEY_STATUS_LABELS_CN,
    ImAttachmentRollbackError,
    _PUBLIC_PATHS,
    _REQUEST_ID_RE,
    _env_int,
    _format_env_value,
    _normalize_mode,
    _parse_bool_flag,
    _parse_env_value,
    _replace_env_file,
    _resolve_entity_index_schema_path,
    _unparsed_message_result,
    apply_turn_review,
    cst_now_iso,
    load_env_file,
    mask_api_key,
    persist_env_updates,
    public_routes_only,
    setup_receiver_logger,
    spot_vision_setting,
    utc_now_iso,
)
from huaxia.msg_receiver.downstream import ThreeRouteDownstreamPusher  # noqa: E402, F401
from huaxia.msg_receiver.dsl_runtime import (  # noqa: E402, F401
    DifyDslNodeExecutor,
    LiveDify118Client,
    _DSL_CACHE_LOCK,
    _DSL_EXECUTOR_CACHE,
    _DSL_STAT_CACHE,
    _FORBIDDEN_DSL_PREFIXES,
    _INITIAL_ENV_DSL_DIRS,
    _allowed_dsl_root_dirs,
    _build_grounded_money_dsl_events,
    _decode_yaml_double_quoted,
    _decode_yaml_single_quoted,
    _fold_yaml_block_lines,
    _is_forbidden_sensitive_path,
    get_or_compile_dsl_executor,
    parse_dify_dsl_code_nodes_stdlib,
    validate_dsl_path,
)
from huaxia.msg_receiver.http_routes import make_receiver_handler  # noqa: E402, F401
from huaxia.msg_receiver.http_server import MsgReceiverHTTPServer, _resolve_allowed_cors_origin  # noqa: E402, F401
from huaxia.msg_receiver.hub import SessionEngineHub  # noqa: E402, F401
from huaxia.msg_receiver.runtime import (  # noqa: E402, F401
    _build_test_engine,
    _serve,
    _tester_config,
    build_hub_from_env,
    main,
    tester_runtime,
)
from huaxia.msg_receiver.ui_views import (  # noqa: E402, F401
    _format_spot_deal_info,
    _format_spot_inquiry_summary,
    _inquiry_market_view,
    _inquiry_source_view,
    _inquiry_view_fields,
    _money_direction,
    _money_party_entities,
    _restore_money_prices,
    _ui_entity_summary,
    build_money_ui_view,
    build_spot_ui_view,
)

register_facade_originals(globals())

if __name__ == '__main__':
    raise SystemExit(main())
