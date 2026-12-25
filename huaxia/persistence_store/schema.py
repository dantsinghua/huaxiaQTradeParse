"""统一关系型数据库 DDL、列迁移、索引迁移与表结构元数据。"""
from __future__ import annotations

SQLITE_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS hx_sessions (
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    scope_key TEXT NOT NULL UNIQUE,
    our_party TEXT NOT NULL,
    counterparty TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 0,
    total_turns INTEGER NOT NULL DEFAULT 0,
    state_json TEXT NULL,
    history_json TEXT NOT NULL,
    states_by_date_json TEXT NOT NULL,
    histories_by_date_json TEXT NOT NULL,
    lease_id TEXT NULL,
    lease_until_ms INTEGER NOT NULL DEFAULT 0,
    im_last_order_json TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (domain, session_id)
);
CREATE INDEX IF NOT EXISTS ix_hx_sessions_updated ON hx_sessions(updated_at);

CREATE TABLE IF NOT EXISTS hx_messages (
    message_key TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    turn_no INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    conversation_type TEXT NOT NULL DEFAULT 'single',
    source_account_id TEXT NOT NULL,
    sender_id TEXT NOT NULL,
    message_direction TEXT NOT NULL,
    message_time TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL DEFAULT 0,
    source_sequence INTEGER NOT NULL DEFAULT 0,
    content_type TEXT NOT NULL DEFAULT 'text',
    raw_text TEXT NOT NULL,
    immutable_sha256 TEXT NOT NULL,
    source_text_complete INTEGER NOT NULL DEFAULT 1,
    processing_status TEXT NOT NULL DEFAULT 'ok',
    execution_engine TEXT NOT NULL DEFAULT '',
    elapsed_ms REAL NOT NULL DEFAULT 0,
    message_json TEXT NOT NULL,
    ui_view_json TEXT NOT NULL,
    engine_result_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    reply_to_message_id TEXT NOT NULL DEFAULT '',
    reply_snapshot_json TEXT NULL,
    parser_trace_json TEXT NULL,
    review_flags_json TEXT NULL,
    review_status TEXT NOT NULL DEFAULT 'none'
);
CREATE INDEX IF NOT EXISTS ix_hx_messages_session_turn ON hx_messages(domain, session_id, session_epoch, turn_no);
CREATE INDEX IF NOT EXISTS ix_hx_messages_status_time ON hx_messages(domain, processing_status, created_at);
CREATE INDEX IF NOT EXISTS ix_hx_messages_msgid ON hx_messages(message_id);
CREATE INDEX IF NOT EXISTS ix_hx_messages_review ON hx_messages(domain, review_status, created_at);

CREATE TABLE IF NOT EXISTS hx_inquiries (
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    inquiry_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    inquiry_status TEXT NOT NULL DEFAULT '',
    direction TEXT NOT NULL DEFAULT '',
    bond_code TEXT NOT NULL DEFAULT '',
    market TEXT NOT NULL DEFAULT '',
    bond_name TEXT NOT NULL DEFAULT '',
    tenor TEXT NOT NULL DEFAULT '',
    rate_or_yield REAL NULL,
    volume_or_amount_wan REAL NULL,
    our_account TEXT NOT NULL DEFAULT '',
    counterparty_account TEXT NOT NULL DEFAULT '',
    counterparty_institution TEXT NOT NULL DEFAULT '',
    is_deal INTEGER NOT NULL DEFAULT 0,
    version INTEGER NOT NULL DEFAULT 1,
    last_message_id TEXT NOT NULL DEFAULT '',
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (domain, session_id, inquiry_id, session_epoch)
);
CREATE INDEX IF NOT EXISTS ix_hx_inquiries_filter ON hx_inquiries(domain, inquiry_status, is_deal, updated_at);
CREATE INDEX IF NOT EXISTS ix_hx_inquiries_bond ON hx_inquiries(bond_code, updated_at);

CREATE TABLE IF NOT EXISTS hx_inquiry_revisions (
    revision_key TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    inquiry_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 1,
    turn_no INTEGER NOT NULL DEFAULT 1,
    message_id TEXT NOT NULL,
    summary TEXT NOT NULL,
    operations_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_revisions_lookup ON hx_inquiry_revisions(domain, session_id, inquiry_id, turn_no);

CREATE TABLE IF NOT EXISTS hx_qidian_batches (
    source_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    ingest_mode TEXT NOT NULL DEFAULT 'sync',
    message_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'processed',
    last_error TEXT NULL,
    received_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_id, batch_id)
);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_batches_status ON hx_qidian_batches(status, received_at);

CREATE TABLE IF NOT EXISTS hx_qidian_messages (
    message_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    immutable_sha256 TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL DEFAULT 0,
    source_sequence INTEGER NOT NULL DEFAULT 0,
    dispatch_json TEXT NULL,
    status TEXT NOT NULL DEFAULT 'processed',
    attempts INTEGER NOT NULL DEFAULT 0,
    quota_attempts INTEGER NOT NULL DEFAULT 0,
    available_at_ms INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT NULL,
    last_error TEXT NULL,
    required_files_json TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_queue ON hx_qidian_messages(status, available_at_ms, occurred_at_ms, source_sequence);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_session ON hx_qidian_messages(domain, session_id, status, occurred_at_ms, source_sequence);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_batch ON hx_qidian_messages (source_id, batch_id, status);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_sid ON hx_qidian_messages (session_id, status, occurred_at_ms);

CREATE TABLE IF NOT EXISTS hx_collector_sources (
    source_id TEXT PRIMARY KEY,
    default_domain TEXT NULL,
    account_id TEXT NULL,
    client_running INTEGER NULL,
    logged_in INTEGER NULL,
    online INTEGER NULL,
    capture_status TEXT NULL,
    observed_at TEXT NULL,
    status_json TEXT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hx_downstream_outbox (
    delivery_id TEXT PRIMARY KEY,
    route TEXT NOT NULL,
    route_cn TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    turn_no INTEGER NOT NULL DEFAULT 0,
    message_id TEXT NOT NULL,
    target_url TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    http_status INTEGER NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    next_retry_at_ms INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT NULL,
    last_error TEXT NULL,
    ack_json TEXT NULL,
    elapsed_ms REAL NOT NULL DEFAULT 0,
    pushed_at TEXT NOT NULL,
    delivered_at TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_outbox_due ON hx_downstream_outbox(status, next_retry_at_ms, turn_no);
CREATE INDEX IF NOT EXISTS ix_hx_outbox_session ON hx_downstream_outbox(domain, session_id, status, turn_no);
CREATE INDEX IF NOT EXISTS ix_hx_outbox_msg ON hx_downstream_outbox(domain, session_id, session_epoch, message_id);

CREATE TABLE IF NOT EXISTS hx_runtime_configs (
    config_key TEXT PRIMARY KEY,
    config_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hx_message_images (
    image_key TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'body',
    image_index INTEGER NOT NULL DEFAULT 0,
    source_message_id TEXT NOT NULL DEFAULT '',
    sha256 TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    media_type TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT '',
    storage TEXT NOT NULL DEFAULT 'none',
    image_bytes BLOB NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_message_images_msg ON hx_message_images(domain, session_id, message_id);
CREATE INDEX IF NOT EXISTS ix_hx_message_images_sha ON hx_message_images(sha256);

CREATE TABLE IF NOT EXISTS hx_files (
    file_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    mime TEXT NOT NULL DEFAULT '',
    file_type TEXT NOT NULL DEFAULT 'file',
    file_name TEXT NOT NULL DEFAULT '',
    storage_path TEXT NOT NULL DEFAULT '',
    self_id TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hx_review_flags (
    flag_key TEXT PRIMARY KEY,
    message_key TEXT NOT NULL,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL,
    source TEXT NOT NULL,
    code TEXT NOT NULL,
    field TEXT NOT NULL DEFAULT '',
    target_ref TEXT NOT NULL DEFAULT '',
    rule_value_json TEXT NULL,
    suspected_value_json TEXT NULL,
    reason TEXT NOT NULL DEFAULT '',
    review_run_id TEXT NOT NULL DEFAULT '',
    rule_version TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open',
    handled_by TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_review_flags_status ON hx_review_flags(domain, status, created_at);
CREATE INDEX IF NOT EXISTS ix_hx_review_flags_msg ON hx_review_flags(message_key);
CREATE INDEX IF NOT EXISTS ix_hx_review_flags_code ON hx_review_flags(code, created_at);

CREATE TABLE IF NOT EXISTS hx_mq_outbox (
    mq_message_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL DEFAULT '',
    topic TEXT NOT NULL,
    route TEXT NOT NULL DEFAULT '',
    parser_service TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    turn_no INTEGER NOT NULL DEFAULT 0,
    message_id TEXT NOT NULL,
    partition_key TEXT NOT NULL DEFAULT '',
    send_time_ms INTEGER NOT NULL DEFAULT 0,
    kafka_partition INTEGER NULL,
    kafka_offset INTEGER NULL,
    fast_path INTEGER NOT NULL DEFAULT 1,
    has_deal INTEGER NOT NULL DEFAULT 0,
    has_risk_conflict INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'staged',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    next_retry_at_ms INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    created_at TEXT NOT NULL,
    published_at TEXT NULL,
    updated_at TEXT NOT NULL,
    lease_until_ms INTEGER NOT NULL DEFAULT 0,
    claim_token TEXT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_due ON hx_mq_outbox(status, next_retry_at_ms, send_time_ms);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_topic ON hx_mq_outbox(topic, status, send_time_ms);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_session ON hx_mq_outbox(domain, session_id, send_time_ms);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_sendtime ON hx_mq_outbox(send_time_ms, turn_no);
"""

# 存量库自动补列（CREATE TABLE IF NOT EXISTS 不会给已有表加列）。两种方言语法兼容的最小 DDL。
SCHEMA_COLUMN_MIGRATIONS: tuple[tuple[str, str, str, str], ...] = (
    # (table, column, sqlite_ddl, mysql_ddl)
    (
        'hx_messages',
        'reply_to_message_id',
        "ALTER TABLE hx_messages ADD COLUMN reply_to_message_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_messages ADD COLUMN reply_to_message_id VARCHAR(191) NOT NULL DEFAULT ''",
    ),
    (
        'hx_messages',
        'reply_snapshot_json',
        'ALTER TABLE hx_messages ADD COLUMN reply_snapshot_json TEXT NULL',
        'ALTER TABLE hx_messages ADD COLUMN reply_snapshot_json LONGTEXT NULL',
    ),
    (
        'hx_messages',
        'parser_trace_json',
        'ALTER TABLE hx_messages ADD COLUMN parser_trace_json TEXT NULL',
        'ALTER TABLE hx_messages ADD COLUMN parser_trace_json LONGTEXT NULL',
    ),
    (
        'hx_messages',
        'review_flags_json',
        'ALTER TABLE hx_messages ADD COLUMN review_flags_json TEXT NULL',
        'ALTER TABLE hx_messages ADD COLUMN review_flags_json LONGTEXT NULL',
    ),
    (
        'hx_messages',
        'review_status',
        "ALTER TABLE hx_messages ADD COLUMN review_status TEXT NOT NULL DEFAULT 'none'",
        "ALTER TABLE hx_messages ADD COLUMN review_status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'none'",
    ),
    (
        'hx_qidian_messages',
        'required_files_json',
        'ALTER TABLE hx_qidian_messages ADD COLUMN required_files_json TEXT NULL',
        'ALTER TABLE hx_qidian_messages ADD COLUMN required_files_json TEXT NULL',
    ),
    (
        'hx_qidian_messages',
        'quota_attempts',
        'ALTER TABLE hx_qidian_messages ADD COLUMN quota_attempts INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_qidian_messages ADD COLUMN quota_attempts INT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'mq_message_id',
        "ALTER TABLE hx_mq_outbox ADD COLUMN mq_message_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN mq_message_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'event_id',
        "ALTER TABLE hx_mq_outbox ADD COLUMN event_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN event_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'route',
        "ALTER TABLE hx_mq_outbox ADD COLUMN route TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN route VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'parser_service',
        "ALTER TABLE hx_mq_outbox ADD COLUMN parser_service TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN parser_service VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'send_time_ms',
        'ALTER TABLE hx_mq_outbox ADD COLUMN send_time_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN send_time_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'kafka_partition',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_partition INTEGER NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_partition INT NULL',
    ),
    (
        'hx_mq_outbox',
        'kafka_offset',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_offset INTEGER NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_offset BIGINT NULL',
    ),
    (
        'hx_mq_outbox',
        'fast_path',
        'ALTER TABLE hx_mq_outbox ADD COLUMN fast_path INTEGER NOT NULL DEFAULT 1',
        'ALTER TABLE hx_mq_outbox ADD COLUMN fast_path TINYINT UNSIGNED NOT NULL DEFAULT 1',
    ),
    (
        'hx_mq_outbox',
        'has_deal',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_deal INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_deal TINYINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'has_risk_conflict',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_risk_conflict INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_risk_conflict TINYINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'payload_sha256',
        "ALTER TABLE hx_mq_outbox ADD COLUMN payload_sha256 TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'max_attempts',
        'ALTER TABLE hx_mq_outbox ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 8',
        'ALTER TABLE hx_mq_outbox ADD COLUMN max_attempts INT UNSIGNED NOT NULL DEFAULT 8',
    ),
    (
        'hx_mq_outbox',
        'next_retry_at_ms',
        'ALTER TABLE hx_mq_outbox ADD COLUMN next_retry_at_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN next_retry_at_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'published_at',
        'ALTER TABLE hx_mq_outbox ADD COLUMN published_at TEXT NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN published_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL',
    ),
    # MQ outbox 原子领取（CAS + 租约）：status='sending'/'pending' 行在 lease_until_ms 之前只归 claim_token 持有者发送
    (
        'hx_mq_outbox',
        'lease_until_ms',
        'ALTER TABLE hx_mq_outbox ADD COLUMN lease_until_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN lease_until_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'claim_token',
        'ALTER TABLE hx_mq_outbox ADD COLUMN claim_token TEXT NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN claim_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL',
    ),
    (
        'hx_sessions',
        'scope_key',
        "ALTER TABLE hx_sessions ADD COLUMN scope_key TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN scope_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'our_party',
        "ALTER TABLE hx_sessions ADD COLUMN our_party TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN our_party VARCHAR(255) NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'counterparty',
        "ALTER TABLE hx_sessions ADD COLUMN counterparty TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN counterparty VARCHAR(255) NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'session_epoch',
        "ALTER TABLE hx_sessions ADD COLUMN session_epoch TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'version',
        'ALTER TABLE hx_sessions ADD COLUMN version INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_sessions ADD COLUMN version BIGINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_sessions',
        'total_turns',
        'ALTER TABLE hx_sessions ADD COLUMN total_turns INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_sessions ADD COLUMN total_turns BIGINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_sessions',
        'state_json',
        'ALTER TABLE hx_sessions ADD COLUMN state_json TEXT NULL',
        'ALTER TABLE hx_sessions ADD COLUMN state_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'history_json',
        "ALTER TABLE hx_sessions ADD COLUMN history_json TEXT NOT NULL DEFAULT '[]'",
        'ALTER TABLE hx_sessions ADD COLUMN history_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'states_by_date_json',
        "ALTER TABLE hx_sessions ADD COLUMN states_by_date_json TEXT NOT NULL DEFAULT '{}'",
        'ALTER TABLE hx_sessions ADD COLUMN states_by_date_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'histories_by_date_json',
        "ALTER TABLE hx_sessions ADD COLUMN histories_by_date_json TEXT NOT NULL DEFAULT '{}'",
        'ALTER TABLE hx_sessions ADD COLUMN histories_by_date_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'lease_id',
        'ALTER TABLE hx_sessions ADD COLUMN lease_id TEXT NULL',
        'ALTER TABLE hx_sessions ADD COLUMN lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL',
    ),
    (
        'hx_sessions',
        'lease_until_ms',
        'ALTER TABLE hx_sessions ADD COLUMN lease_until_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_sessions ADD COLUMN lease_until_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_sessions',
        'im_last_order_json',
        'ALTER TABLE hx_sessions ADD COLUMN im_last_order_json TEXT NULL',
        'ALTER TABLE hx_sessions ADD COLUMN im_last_order_json TEXT NULL',
    ),
)

# 增量迁移和只读预检共用有序列清单。MySQL 5.6/5.7 不支持 CREATE INDEX IF NOT EXISTS。
REQUIRED_QUEUE_INDEXES = {
    'ix_hx_qidian_msg_batch': ('source_id', 'batch_id', 'status'),
    'ix_hx_qidian_msg_sid': ('session_id', 'status', 'occurred_at_ms'),
}
LEGACY_SCOPE_COLUMN_DDL = 'ALTER TABLE hx_sessions ADD COLUMN legacy_scope_key TEXT NULL'
UNIQUE_SCOPE_INDEX_DDL = 'CREATE UNIQUE INDEX uk_hx_sessions_scope ON hx_sessions (scope_key)'
LEGACY_QUOTA_MARKER = 'migration.qidian_quota_attempts.v1'
LEGACY_QUOTA_PENDING = (
    "status='queued' AND lease_id IS NULL AND attempts>0 "
    "AND INSTR(last_error, 'DIFY_QUOTA_EXHAUSTED:')=1"
)
SCHEMA_INDEX_MIGRATIONS: tuple[tuple[str, str, str, str], ...] = tuple(
    (
        'hx_qidian_messages', name,
        f"CREATE INDEX IF NOT EXISTS {name} ON hx_qidian_messages ({', '.join(columns)})",
        f"CREATE INDEX {name} ON hx_qidian_messages ({', '.join(columns)})",
    )
    for name, columns in REQUIRED_QUEUE_INDEXES.items()
) + (
    (
        'hx_messages', 'ix_hx_messages_msgid',
        'CREATE INDEX IF NOT EXISTS ix_hx_messages_msgid ON hx_messages(message_id)',
        'CREATE INDEX ix_hx_messages_msgid ON hx_messages (message_id)',
    ),
    (
        'hx_messages', 'ix_hx_messages_review',
        'CREATE INDEX IF NOT EXISTS ix_hx_messages_review ON hx_messages(domain, review_status, created_at)',
        'CREATE INDEX ix_hx_messages_review ON hx_messages (domain, review_status, created_at)',
    ),
    (
        'hx_inquiries', 'ix_hx_inquiries_bond',
        'CREATE INDEX IF NOT EXISTS ix_hx_inquiries_bond ON hx_inquiries(bond_code, updated_at)',
        'CREATE INDEX ix_hx_inquiries_bond ON hx_inquiries (bond_code, updated_at)',
    ),
    (
        'hx_downstream_outbox', 'ix_hx_outbox_msg',
        'CREATE INDEX IF NOT EXISTS ix_hx_outbox_msg ON hx_downstream_outbox(domain, session_id, session_epoch, message_id)',
        'CREATE INDEX ix_hx_outbox_msg ON hx_downstream_outbox (domain, session_id, session_epoch, message_id)',
    ),
    (
        'hx_message_images', 'ix_hx_message_images_msg',
        'CREATE INDEX IF NOT EXISTS ix_hx_message_images_msg ON hx_message_images(domain, session_id, message_id)',
        'CREATE INDEX ix_hx_message_images_msg ON hx_message_images (domain, session_id, message_id)',
    ),
    (
        'hx_mq_outbox', 'ix_hx_mq_outbox_due',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_due ON hx_mq_outbox(status, next_retry_at_ms, send_time_ms)',
        'CREATE INDEX ix_hx_mq_outbox_due ON hx_mq_outbox (status, next_retry_at_ms, send_time_ms)',
    ),
    (
        'hx_mq_outbox', 'ix_hx_mq_outbox_topic',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_topic ON hx_mq_outbox(topic, status, send_time_ms)',
        'CREATE INDEX ix_hx_mq_outbox_topic ON hx_mq_outbox (topic, status, send_time_ms)',
    ),
    (
        'hx_mq_outbox', 'ix_hx_mq_outbox_sendtime',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_sendtime ON hx_mq_outbox(send_time_ms, turn_no)',
        'CREATE INDEX ix_hx_mq_outbox_sendtime ON hx_mq_outbox (send_time_ms, turn_no)',
    ),
)



ALL_UNIFIED_TABLES: tuple[str, ...] = (
    'hx_sessions',
    'hx_messages',
    'hx_inquiries',
    'hx_inquiry_revisions',
    'hx_qidian_batches',
    'hx_qidian_messages',
    'hx_collector_sources',
    'hx_downstream_outbox',
    'hx_runtime_configs',
    'hx_message_images',
    'hx_files',
    'hx_review_flags',
    'hx_mq_outbox',
)

# 统一库各表必选列清单（含全部 SCHEMA_COLUMN_MIGRATIONS 迁移列），供 check_schema() 在 SQLite/MySQL 上零权限依赖校验。
REQUIRED_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    'hx_sessions': (
        'domain', 'session_id', 'scope_key', 'our_party', 'counterparty',
        'session_epoch', 'version', 'total_turns', 'state_json', 'history_json',
        'states_by_date_json', 'histories_by_date_json', 'lease_id',
        'lease_until_ms', 'im_last_order_json', 'created_at', 'updated_at',
    ),
    'hx_messages': (
        'message_key', 'domain', 'session_id', 'session_epoch', 'turn_no',
        'message_id', 'conversation_id', 'conversation_type', 'source_account_id',
        'sender_id', 'message_direction', 'message_time', 'occurred_at_ms',
        'source_sequence', 'content_type', 'raw_text', 'immutable_sha256',
        'source_text_complete', 'processing_status', 'execution_engine',
        'elapsed_ms', 'message_json', 'ui_view_json', 'engine_result_json',
        'created_at', 'reply_to_message_id', 'reply_snapshot_json',
        'parser_trace_json', 'review_flags_json', 'review_status',
    ),
    'hx_inquiries': (
        'domain', 'session_id', 'inquiry_id', 'session_epoch', 'inquiry_status',
        'direction', 'bond_code', 'market', 'bond_name', 'tenor',
        'rate_or_yield', 'volume_or_amount_wan', 'our_account',
        'counterparty_account', 'counterparty_institution', 'is_deal',
        'version', 'last_message_id', 'payload_json', 'created_at', 'updated_at',
    ),
    'hx_inquiry_revisions': (
        'revision_key', 'domain', 'session_id', 'inquiry_id', 'session_epoch',
        'version', 'turn_no', 'message_id', 'summary', 'operations_json',
        'created_at',
    ),
    'hx_qidian_batches': (
        'source_id', 'batch_id', 'payload_sha256', 'ingest_mode',
        'message_count', 'status', 'last_error', 'received_at', 'updated_at',
    ),
    'hx_qidian_messages': (
        'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
        'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
        'status', 'attempts', 'quota_attempts', 'available_at_ms', 'lease_id', 'last_error',
        'required_files_json', 'created_at', 'updated_at',
    ),
    'hx_collector_sources': (
        'source_id', 'default_domain', 'account_id', 'client_running',
        'logged_in', 'online', 'capture_status', 'observed_at', 'status_json',
        'updated_at',
    ),
    'hx_downstream_outbox': (
        'delivery_id', 'route', 'route_cn', 'domain', 'session_id',
        'session_epoch', 'turn_no', 'message_id', 'target_url', 'payload_json',
        'status', 'http_status', 'attempts', 'max_attempts', 'next_retry_at_ms',
        'lease_id', 'last_error', 'ack_json', 'elapsed_ms', 'pushed_at',
        'delivered_at', 'created_at', 'updated_at',
    ),
    'hx_runtime_configs': ('config_key', 'config_json', 'updated_at'),
    'hx_message_images': (
        'image_key', 'domain', 'session_id', 'session_epoch', 'message_id',
        'role', 'image_index', 'source_message_id', 'sha256', 'size_bytes',
        'media_type', 'status', 'storage', 'image_bytes', 'created_at',
        'updated_at',
    ),
    'hx_files': (
        'file_id', 'sha256', 'size_bytes', 'mime', 'file_type', 'file_name',
        'storage_path', 'self_id', 'message_id', 'created_at', 'updated_at',
    ),
    'hx_review_flags': (
        'flag_key', 'message_key', 'domain', 'session_id', 'session_epoch',
        'message_id', 'source', 'code', 'field', 'target_ref', 'rule_value_json',
        'suspected_value_json', 'reason', 'review_run_id', 'rule_version',
        'status', 'handled_by', 'created_at', 'updated_at',
    ),
    'hx_mq_outbox': (
        'mq_message_id', 'event_id', 'topic', 'route', 'parser_service',
        'domain', 'session_id', 'session_epoch', 'turn_no', 'message_id',
        'partition_key', 'send_time_ms', 'kafka_partition', 'kafka_offset',
        'fast_path', 'has_deal', 'has_risk_conflict', 'payload_json',
        'payload_sha256', 'status', 'attempts', 'max_attempts',
        'next_retry_at_ms', 'last_error', 'created_at', 'published_at',
        'updated_at', 'lease_until_ms', 'claim_token',
    ),
}

