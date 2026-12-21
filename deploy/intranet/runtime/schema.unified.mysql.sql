-- =============================================================================
-- 华夏理财交易语料解析系统：统一双业务域（现券 spot_bond + 资金 money_market）全版本兼容 MySQL InnoDB 建表脚本
-- 兼容范围：保守兼容银行存量低版本 MySQL 5.6 / 5.7、MariaDB 10.x、OceanBase MySQL 3.x/4.x、TiDB，同时零告警兼容新版 MySQL 8.0 / 8.4+
-- 兼容约束：
--   1. 全部 13 张业务表的所有单列及联合主键/索引字节总长严格 <= 767 Bytes（utf8mb4 按 4B/字符、ascii 按 1B/字符精算），
--      即使低版本 MySQL 5.6 / 5.7 关闭 innodb_large_prefix 或使用 Antelope/COMPACT 格式亦可零报错建表；
--   2. 统一采用 MySQL 5.5~8.4 全版本通用的 utf8mb4 / utf8mb4_bin 字符集与校对规则（严禁使用 8.0 专属 utf8mb4_0900_*）；
--   3. 禁用整数显示宽度（避免 MySQL 8.0.17+ 1681 废弃告警）及原生文档列/表达式默认值（避免 MySQL 5.6/5.7 语法报错）。
-- =============================================================================

CREATE TABLE IF NOT EXISTS hx_sessions (
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    scope_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    our_party VARCHAR(255) NOT NULL,
    counterparty VARCHAR(255) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    version BIGINT UNSIGNED NOT NULL DEFAULT 0,
    total_turns BIGINT UNSIGNED NOT NULL DEFAULT 0,
    state_json LONGTEXT NULL,
    history_json LONGTEXT NOT NULL,
    states_by_date_json LONGTEXT NOT NULL,
    histories_by_date_json LONGTEXT NOT NULL,
    lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    im_last_order_json TEXT NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (domain, session_id),
    UNIQUE KEY uk_hx_sessions_scope (scope_key),
    KEY ix_hx_sessions_updated (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_messages (
    message_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    turn_no BIGINT UNSIGNED NOT NULL,
    message_id VARCHAR(191) NOT NULL,
    conversation_id VARCHAR(255) NOT NULL,
    conversation_type VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'single',
    source_account_id VARCHAR(255) NOT NULL,
    sender_id VARCHAR(255) NOT NULL,
    message_direction VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    message_time VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    occurred_at_ms BIGINT NOT NULL DEFAULT 0,
    source_sequence BIGINT NOT NULL DEFAULT 0,
    content_type VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'text',
    raw_text LONGTEXT NOT NULL,
    immutable_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    source_text_complete TINYINT UNSIGNED NOT NULL DEFAULT 1,
    processing_status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'ok',
    execution_engine VARCHAR(255) NOT NULL DEFAULT '',
    elapsed_ms DOUBLE NOT NULL DEFAULT 0,
    message_json LONGTEXT NOT NULL,
    ui_view_json LONGTEXT NOT NULL,
    engine_result_json LONGTEXT NOT NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    reply_to_message_id VARCHAR(191) NOT NULL DEFAULT '',
    reply_snapshot_json LONGTEXT NULL,
    parser_trace_json LONGTEXT NULL,
    review_flags_json LONGTEXT NULL,
    review_status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'none',
    PRIMARY KEY (message_key),
    KEY ix_hx_messages_session_turn (domain, session_id(120), session_epoch, turn_no),
    KEY ix_hx_messages_status_time (domain, processing_status, created_at),
    KEY ix_hx_messages_msgid (message_id(180)),
    KEY ix_hx_messages_review (domain, review_status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_inquiries (
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(110) NOT NULL,
    inquiry_id VARCHAR(64) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    inquiry_status VARCHAR(64) NOT NULL DEFAULT '',
    direction VARCHAR(64) NOT NULL DEFAULT '',
    bond_code VARCHAR(64) NOT NULL DEFAULT '',
    market VARCHAR(32) NOT NULL DEFAULT '',
    bond_name VARCHAR(255) NOT NULL DEFAULT '',
    tenor VARCHAR(64) NOT NULL DEFAULT '',
    rate_or_yield DOUBLE NULL,
    volume_or_amount_wan DOUBLE NULL,
    our_account VARCHAR(255) NOT NULL DEFAULT '',
    counterparty_account VARCHAR(255) NOT NULL DEFAULT '',
    counterparty_institution VARCHAR(255) NOT NULL DEFAULT '',
    is_deal TINYINT UNSIGNED NOT NULL DEFAULT 0,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    last_message_id VARCHAR(191) NOT NULL DEFAULT '',
    payload_json LONGTEXT NOT NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (domain, session_id, inquiry_id, session_epoch),
    KEY ix_hx_inquiries_filter (domain, inquiry_status, is_deal, updated_at),
    KEY ix_hx_inquiries_bond (bond_code, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_inquiry_revisions (
    revision_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    inquiry_id VARCHAR(128) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    turn_no BIGINT UNSIGNED NOT NULL DEFAULT 1,
    message_id VARCHAR(191) NOT NULL,
    summary TEXT NOT NULL,
    operations_json LONGTEXT NOT NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (revision_key),
    KEY ix_hx_revisions_lookup (domain, session_id(110), inquiry_id(64), turn_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_qidian_batches (
    source_id VARCHAR(150) NOT NULL,
    batch_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    ingest_mode VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'sync',
    message_count INT UNSIGNED NOT NULL DEFAULT 0,
    status VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'processed',
    last_error VARCHAR(255) NULL,
    received_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (source_id, batch_id),
    KEY ix_hx_qidian_batches_status (status, received_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_qidian_messages (
    message_id VARCHAR(191) NOT NULL,
    source_id VARCHAR(150) NOT NULL,
    batch_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    immutable_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    occurred_at_ms BIGINT NOT NULL DEFAULT 0,
    source_sequence BIGINT NOT NULL DEFAULT 0,
    dispatch_json LONGTEXT NULL,
    status VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'processed',
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    quota_attempts INT UNSIGNED NOT NULL DEFAULT 0,
    available_at_ms BIGINT NOT NULL DEFAULT 0,
    lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    last_error VARCHAR(255) NULL,
    required_files_json TEXT NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (message_id),
    KEY ix_hx_qidian_msg_queue (status, available_at_ms, occurred_at_ms, source_sequence),
    KEY ix_hx_qidian_msg_session (domain, session_id(120), status, occurred_at_ms, source_sequence),
    KEY ix_hx_qidian_msg_batch (source_id, batch_id, status),
    KEY ix_hx_qidian_msg_sid (session_id, status, occurred_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_collector_sources (
    source_id VARCHAR(191) NOT NULL,
    default_domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    account_id VARCHAR(255) NULL,
    client_running TINYINT NULL,
    logged_in TINYINT NULL,
    online TINYINT NULL,
    capture_status VARCHAR(64) NULL,
    observed_at VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    status_json LONGTEXT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (source_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_downstream_outbox (
    delivery_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    route VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    route_cn VARCHAR(64) NOT NULL DEFAULT '',
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    turn_no BIGINT UNSIGNED NOT NULL DEFAULT 0,
    message_id VARCHAR(191) NOT NULL,
    target_url TEXT NOT NULL,
    payload_json LONGTEXT NOT NULL,
    status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'pending',
    http_status INT NULL,
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    max_attempts INT UNSIGNED NOT NULL DEFAULT 8,
    next_retry_at_ms BIGINT NOT NULL DEFAULT 0,
    lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    last_error VARCHAR(255) NULL,
    ack_json LONGTEXT NULL,
    elapsed_ms DOUBLE NOT NULL DEFAULT 0,
    pushed_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    delivered_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (delivery_id),
    KEY ix_hx_outbox_due (status, next_retry_at_ms, turn_no),
    KEY ix_hx_outbox_session (domain, session_id(120), status, turn_no),
    KEY ix_hx_outbox_msg (domain, session_id(80), session_epoch, message_id(80))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS hx_runtime_configs (
    config_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    config_json LONGTEXT NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (config_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- 消息图片元数据：role=body 为本条消息原图，role=reply 为被引消息原图指针（source_message_id）。
-- image_bytes 只在异步排队期间暂存原图字节，解析成功即清空；同步路径不落字节。
CREATE TABLE IF NOT EXISTS hx_message_images (
    image_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    message_id VARCHAR(191) NOT NULL,
    role VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'body',
    image_index INT UNSIGNED NOT NULL DEFAULT 0,
    source_message_id VARCHAR(191) NOT NULL DEFAULT '',
    sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    size_bytes BIGINT NOT NULL DEFAULT 0,
    media_type VARCHAR(64) NOT NULL DEFAULT '',
    status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    storage VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'none',
    image_bytes LONGBLOB NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (image_key),
    KEY ix_hx_message_images_msg (domain, session_id(80), message_id(80)),
    KEY ix_hx_message_images_sha (sha256)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- 外部 IM 采集端经 POST /v1/files 转存的图片/语音/视频/文件元数据；字节按 sha256 内容寻址存放在 <数据目录>/media 下。
CREATE TABLE IF NOT EXISTS hx_files (
    file_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    size_bytes BIGINT NOT NULL DEFAULT 0,
    mime VARCHAR(128) NOT NULL DEFAULT '',
    file_type VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'file',
    file_name VARCHAR(255) NOT NULL DEFAULT '',
    storage_path VARCHAR(512) NOT NULL DEFAULT '',
    self_id VARCHAR(128) NOT NULL DEFAULT '',
    message_id VARCHAR(191) NOT NULL DEFAULT '',
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (file_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- 规则与异步大模型复核差异标记表（按 flag_key 幂等更新，供人工复核台筛查）。
CREATE TABLE IF NOT EXISTS hx_review_flags (
    flag_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    message_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    message_id VARCHAR(191) NOT NULL,
    source VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    code VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    field VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    target_ref VARCHAR(128) NOT NULL DEFAULT '',
    rule_value_json TEXT NULL,
    suspected_value_json TEXT NULL,
    reason VARCHAR(1024) NOT NULL DEFAULT '',
    review_run_id VARCHAR(128) NOT NULL DEFAULT '',
    rule_version VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'open',
    handled_by VARCHAR(128) NOT NULL DEFAULT '',
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (flag_key),
    KEY ix_hx_review_flags_status (domain, status, created_at),
    KEY ix_hx_review_flags_msg (message_key),
    KEY ix_hx_review_flags_code (code, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- 零篡改 MQ 消息队列与暂存 Outbox 表（同时承载森浦 Quebee 三路、资金五路 Kafka Topic 与 mq-staging-1.0 暂存记录）。
CREATE TABLE IF NOT EXISTS hx_mq_outbox (
    mq_message_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    event_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    topic VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    route VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    parser_service VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    domain VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    session_id VARCHAR(180) NOT NULL,
    session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    turn_no BIGINT UNSIGNED NOT NULL DEFAULT 0,
    message_id VARCHAR(191) NOT NULL,
    partition_key VARCHAR(191) NOT NULL DEFAULT '',
    send_time_ms BIGINT NOT NULL DEFAULT 0,
    kafka_partition INT NULL,
    kafka_offset BIGINT NULL,
    fast_path TINYINT UNSIGNED NOT NULL DEFAULT 1,
    has_deal TINYINT UNSIGNED NOT NULL DEFAULT 0,
    has_risk_conflict TINYINT UNSIGNED NOT NULL DEFAULT 0,
    payload_json LONGTEXT NOT NULL,
    payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'staged',
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    max_attempts INT UNSIGNED NOT NULL DEFAULT 8,
    next_retry_at_ms BIGINT NOT NULL DEFAULT 0,
    last_error VARCHAR(255) NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    published_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    claim_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    PRIMARY KEY (mq_message_id),
    KEY ix_hx_mq_outbox_due (status, next_retry_at_ms, send_time_ms),
    KEY ix_hx_mq_outbox_topic (topic, status, send_time_ms),
    KEY ix_hx_mq_outbox_session (domain, session_id(120), send_time_ms),
    KEY ix_hx_mq_outbox_sendtime (send_time_ms, turn_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
