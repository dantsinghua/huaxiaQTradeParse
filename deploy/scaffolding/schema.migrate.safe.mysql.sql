-- =============================================================================
-- 华夏理财语料解析系统：MySQL 5.6 / 5.7 / 8.0 / OceanBase MySQL 无损幂等建表与存量表平滑升级脚本
-- 安全红线承诺：
--   1. 全脚本【零 DROP TABLE、零 TRUNCATE、零 DELETE】，100% 保留线上已有全部历史业务数据；
--   2. 新环境首次部署：通过 CREATE TABLE IF NOT EXISTS 一次性创建全部 13 张核心业务表（所有索引 <= 767 Bytes，禁用整数显示宽度与 8.0 专属校对规则）；
--   3. 存量库升级时增补缺列和索引，回填缺失会话键，非标准旧键先保留，冲突时拒绝更新。
--   4. DBA 在停写窗口执行。除建表、改表和读写权限外，还需要创建、执行和清理临时存储过程的权限。
-- =============================================================================

-- 第一部分：核心 13 张业务表幂等初始化（若表已存在则原样跳过，绝不覆盖已有数据）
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

-- 第二部分：存量已有表增量补列与补索引（兼容 MySQL 5.6 / 5.7 / 8.0 / OceanBase MySQL，零数据清理，索引 <= 767 Bytes）
DROP PROCEDURE IF EXISTS hx_safe_add_column;
DROP PROCEDURE IF EXISTS hx_safe_add_index;
DROP PROCEDURE IF EXISTS hx_safe_session_scopes;
DELIMITER $$

CREATE PROCEDURE hx_safe_add_column(
    IN p_table VARCHAR(64),
    IN p_column VARCHAR(64),
    IN p_alter_sql TEXT
)
BEGIN
    DECLARE v_exists INT DEFAULT 0;
    SELECT COUNT(*) INTO v_exists
      FROM INFORMATION_SCHEMA.COLUMNS
     WHERE TABLE_SCHEMA = DATABASE()
       AND TABLE_NAME = p_table
       AND COLUMN_NAME = p_column;
    IF v_exists = 0 THEN
        SET @hx_ddl = p_alter_sql;
        PREPARE hx_stmt FROM @hx_ddl;
        EXECUTE hx_stmt;
        DEALLOCATE PREPARE hx_stmt;
    END IF;
END$$

CREATE PROCEDURE hx_safe_add_index(
    IN p_table VARCHAR(64),
    IN p_index VARCHAR(64),
    IN p_alter_sql TEXT
)
BEGIN
    DECLARE v_exists INT DEFAULT 0;
    SELECT COUNT(*) INTO v_exists
      FROM INFORMATION_SCHEMA.STATISTICS
     WHERE TABLE_SCHEMA = DATABASE()
       AND TABLE_NAME = p_table
       AND INDEX_NAME = p_index;
    IF v_exists = 0 THEN
        SET @hx_idx_ddl = p_alter_sql;
        PREPARE hx_idx_stmt FROM @hx_idx_ddl;
        EXECUTE hx_idx_stmt;
        DEALLOCATE PREPARE hx_idx_stmt;
    END IF;
END$$

DELIMITER ;

CALL hx_safe_add_column('hx_sessions', 'scope_key',
    'ALTER TABLE hx_sessions ADD COLUMN scope_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_sessions', 'our_party',
    'ALTER TABLE hx_sessions ADD COLUMN our_party VARCHAR(255) NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_sessions', 'counterparty',
    'ALTER TABLE hx_sessions ADD COLUMN counterparty VARCHAR(255) NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_sessions', 'session_epoch',
    'ALTER TABLE hx_sessions ADD COLUMN session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_sessions', 'version',
    'ALTER TABLE hx_sessions ADD COLUMN version BIGINT UNSIGNED NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_sessions', 'total_turns',
    'ALTER TABLE hx_sessions ADD COLUMN total_turns BIGINT UNSIGNED NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_sessions', 'state_json',
    'ALTER TABLE hx_sessions ADD COLUMN state_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_sessions', 'history_json',
    'ALTER TABLE hx_sessions ADD COLUMN history_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_sessions', 'states_by_date_json',
    'ALTER TABLE hx_sessions ADD COLUMN states_by_date_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_sessions', 'histories_by_date_json',
    'ALTER TABLE hx_sessions ADD COLUMN histories_by_date_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_sessions', 'lease_id',
    'ALTER TABLE hx_sessions ADD COLUMN lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL');
CALL hx_safe_add_column('hx_sessions', 'lease_until_ms',
    'ALTER TABLE hx_sessions ADD COLUMN lease_until_ms BIGINT NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_sessions', 'im_last_order_json',
    'ALTER TABLE hx_sessions ADD COLUMN im_last_order_json TEXT NULL');

CALL hx_safe_add_column('hx_messages', 'reply_to_message_id',
    'ALTER TABLE hx_messages ADD COLUMN reply_to_message_id VARCHAR(191) NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_messages', 'reply_snapshot_json',
    'ALTER TABLE hx_messages ADD COLUMN reply_snapshot_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_messages', 'parser_trace_json',
    'ALTER TABLE hx_messages ADD COLUMN parser_trace_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_messages', 'review_flags_json',
    'ALTER TABLE hx_messages ADD COLUMN review_flags_json LONGTEXT NULL');
CALL hx_safe_add_column('hx_messages', 'review_status',
    'ALTER TABLE hx_messages ADD COLUMN review_status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''none''');
CALL hx_safe_add_column('hx_qidian_messages', 'required_files_json',
    'ALTER TABLE hx_qidian_messages ADD COLUMN required_files_json TEXT NULL');
CALL hx_safe_add_column('hx_qidian_messages', 'quota_attempts',
    'ALTER TABLE hx_qidian_messages ADD COLUMN quota_attempts INT UNSIGNED NOT NULL DEFAULT 0');

CALL hx_safe_add_column('hx_mq_outbox', 'mq_message_id',
    'ALTER TABLE hx_mq_outbox ADD COLUMN mq_message_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_mq_outbox', 'event_id',
    'ALTER TABLE hx_mq_outbox ADD COLUMN event_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_mq_outbox', 'route',
    'ALTER TABLE hx_mq_outbox ADD COLUMN route VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_mq_outbox', 'parser_service',
    'ALTER TABLE hx_mq_outbox ADD COLUMN parser_service VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_mq_outbox', 'send_time_ms',
    'ALTER TABLE hx_mq_outbox ADD COLUMN send_time_ms BIGINT NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_mq_outbox', 'kafka_partition',
    'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_partition INT NULL');
CALL hx_safe_add_column('hx_mq_outbox', 'kafka_offset',
    'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_offset BIGINT NULL');
CALL hx_safe_add_column('hx_mq_outbox', 'fast_path',
    'ALTER TABLE hx_mq_outbox ADD COLUMN fast_path TINYINT UNSIGNED NOT NULL DEFAULT 1');
CALL hx_safe_add_column('hx_mq_outbox', 'has_deal',
    'ALTER TABLE hx_mq_outbox ADD COLUMN has_deal TINYINT UNSIGNED NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_mq_outbox', 'has_risk_conflict',
    'ALTER TABLE hx_mq_outbox ADD COLUMN has_risk_conflict TINYINT UNSIGNED NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_mq_outbox', 'payload_sha256',
    'ALTER TABLE hx_mq_outbox ADD COLUMN payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''''');
CALL hx_safe_add_column('hx_mq_outbox', 'max_attempts',
    'ALTER TABLE hx_mq_outbox ADD COLUMN max_attempts INT UNSIGNED NOT NULL DEFAULT 8');
CALL hx_safe_add_column('hx_mq_outbox', 'next_retry_at_ms',
    'ALTER TABLE hx_mq_outbox ADD COLUMN next_retry_at_ms BIGINT NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_mq_outbox', 'published_at',
    'ALTER TABLE hx_mq_outbox ADD COLUMN published_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL');
-- MQ outbox 原子领取（CAS + 租约，防止并发 drain 重复投递）
CALL hx_safe_add_column('hx_mq_outbox', 'lease_until_ms',
    'ALTER TABLE hx_mq_outbox ADD COLUMN lease_until_ms BIGINT NOT NULL DEFAULT 0');
CALL hx_safe_add_column('hx_mq_outbox', 'claim_token',
    'ALTER TABLE hx_mq_outbox ADD COLUMN claim_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL');

CALL hx_safe_add_index('hx_messages', 'ix_hx_messages_msgid',
    'ALTER TABLE hx_messages ADD KEY ix_hx_messages_msgid (message_id(180))');
CALL hx_safe_add_index('hx_messages', 'ix_hx_messages_review',
    'ALTER TABLE hx_messages ADD KEY ix_hx_messages_review (domain, review_status, created_at)');
CALL hx_safe_add_index('hx_qidian_messages', 'ix_hx_qidian_msg_batch',
    'ALTER TABLE hx_qidian_messages ADD KEY ix_hx_qidian_msg_batch (source_id, batch_id, status)');
CALL hx_safe_add_index('hx_qidian_messages', 'ix_hx_qidian_msg_sid',
    'ALTER TABLE hx_qidian_messages ADD KEY ix_hx_qidian_msg_sid (session_id, status, occurred_at_ms)');
CALL hx_safe_add_index('hx_inquiries', 'ix_hx_inquiries_bond',
    'ALTER TABLE hx_inquiries ADD KEY ix_hx_inquiries_bond (bond_code, updated_at)');
CALL hx_safe_add_index('hx_downstream_outbox', 'ix_hx_outbox_msg',
    'ALTER TABLE hx_downstream_outbox ADD KEY ix_hx_outbox_msg (domain, session_id(80), session_epoch, message_id(80))');
CALL hx_safe_add_index('hx_message_images', 'ix_hx_message_images_msg',
    'ALTER TABLE hx_message_images ADD KEY ix_hx_message_images_msg (domain, session_id(80), message_id(80))');
CALL hx_safe_add_index('hx_mq_outbox', 'ix_hx_mq_outbox_due',
    'ALTER TABLE hx_mq_outbox ADD KEY ix_hx_mq_outbox_due (status, next_retry_at_ms, send_time_ms)');
CALL hx_safe_add_index('hx_mq_outbox', 'ix_hx_mq_outbox_topic',
    'ALTER TABLE hx_mq_outbox ADD KEY ix_hx_mq_outbox_topic (topic, status, send_time_ms)');
CALL hx_safe_add_index('hx_mq_outbox', 'ix_hx_mq_outbox_sendtime',
    'ALTER TABLE hx_mq_outbox ADD KEY ix_hx_mq_outbox_sendtime (send_time_ms, turn_no)');

-- 与 make_scope_key 一致，按 UTF-8 的 domain::session_id 计算。预检通过后才写业务行。
DELIMITER $$
CREATE PROCEDURE hx_safe_session_scopes()
BEGIN
    DECLARE v_unique INT DEFAULT 0;
    DECLARE v_legacy INT DEFAULT 0;
    DECLARE v_empty INT DEFAULT 0;
    DECLARE v_quota_restored BIGINT DEFAULT 0;
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;

    -- 老版没有 IS_VISIBLE，分开编译条件语句，避免在旧版本解析不存在的字段。
    IF EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
               WHERE TABLE_SCHEMA='information_schema' AND TABLE_NAME='STATISTICS' AND COLUMN_NAME='IS_VISIBLE') THEN
        SET @hx_invisible = 0;
        SET @hx_index_check = CONCAT(
            'SELECT COUNT(*) INTO @hx_invisible FROM INFORMATION_SCHEMA.STATISTICS ',
            'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=''hx_qidian_messages'' ',
            'AND INDEX_NAME IN (''ix_hx_qidian_msg_batch'',''ix_hx_qidian_msg_sid'') AND IS_VISIBLE=''NO''');
        PREPARE hx_visible_stmt FROM @hx_index_check;
        EXECUTE hx_visible_stmt;
        DEALLOCATE PREPARE hx_visible_stmt;
        IF @hx_invisible > 0 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_qidian_messages:INDEX_COLUMNS';
        END IF;
    END IF;
    IF (SELECT COUNT(DISTINCT INDEX_NAME) FROM INFORMATION_SCHEMA.STATISTICS
         WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='hx_qidian_messages'
           AND INDEX_NAME IN ('ix_hx_qidian_msg_batch','ix_hx_qidian_msg_sid'))<>2 OR EXISTS (
        SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS
         WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='hx_qidian_messages'
           AND INDEX_NAME IN ('ix_hx_qidian_msg_batch','ix_hx_qidian_msg_sid')
         GROUP BY INDEX_NAME
        HAVING COUNT(*)<>3 OR COUNT(SUB_PART)>0 OR MIN(NON_UNIQUE)<>1 OR
               MIN(INDEX_TYPE)<>'BTREE' OR MAX(COLLATION)='D' OR
               GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) <>
               CASE INDEX_NAME WHEN 'ix_hx_qidian_msg_batch' THEN 'source_id,batch_id,status'
                               ELSE 'session_id,status,occurred_at_ms' END
    ) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_qidian_messages:INDEX_COLUMNS';
    END IF;
    SELECT COUNT(*) INTO v_unique FROM (
        SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS
         WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='hx_sessions' AND NON_UNIQUE=0
         GROUP BY INDEX_NAME
        HAVING COUNT(*)=1 AND MAX(COLUMN_NAME)='scope_key' AND COUNT(SUB_PART)=0
    ) AS full_scope_indexes;
    IF v_unique=0 AND EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=DATABASE()
         AND TABLE_NAME='hx_sessions' AND INDEX_NAME='uk_hx_sessions_scope'
    ) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_sessions.scope_key:INDEX_COLUMNS';
    END IF;
    IF SHA2('test',256) IS NULL OR EXISTS (
        SELECT 1 FROM hx_sessions
         WHERE domain IS NULL OR session_id IS NULL OR TRIM(domain)='' OR TRIM(session_id)=''
            OR (scope_key REGEXP '^[0-9A-Fa-f]{64}$' AND BINARY scope_key <>
                BINARY SHA2(CONCAT(CONVERT(domain USING utf8mb4),'::',CONVERT(session_id USING utf8mb4)),256))
    ) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_sessions.scope_key:WRONG_OWNER';
    END IF;
    SELECT COUNT(*) INTO v_empty FROM hx_sessions WHERE scope_key IS NULL OR OCTET_LENGTH(scope_key)=0;
    SELECT COUNT(*) INTO v_legacy FROM hx_sessions
     WHERE OCTET_LENGTH(scope_key)>0 AND scope_key NOT REGEXP '^[0-9A-Fa-f]{64}$';
    IF v_empty+v_legacy>0 AND EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=DATABASE()
           AND REFERENCED_TABLE_NAME='hx_sessions' AND REFERENCED_COLUMN_NAME='scope_key'
    ) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_sessions.scope_key:FOREIGN_KEY';
    END IF;
    IF v_legacy>0 THEN
        IF EXISTS (SELECT 1 FROM hx_sessions WHERE OCTET_LENGTH(scope_key)>0 GROUP BY scope_key HAVING COUNT(*)>1) THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_sessions.scope_key:DUPLICATE_LEGACY';
        END IF;
        CALL hx_safe_add_column('hx_sessions','legacy_scope_key','ALTER TABLE hx_sessions ADD COLUMN legacy_scope_key TEXT NULL');
    END IF;

    START TRANSACTION;
    IF v_legacy>0 THEN
        UPDATE hx_sessions SET legacy_scope_key=scope_key,
               scope_key=SHA2(CONCAT(CONVERT(domain USING utf8mb4),'::',CONVERT(session_id USING utf8mb4)),256)
         WHERE OCTET_LENGTH(scope_key)>0 AND scope_key NOT REGEXP '^[0-9A-Fa-f]{64}$'
           AND (legacy_scope_key IS NULL OR BINARY legacy_scope_key=BINARY scope_key);
    END IF;
    IF v_empty>0 THEN
        UPDATE hx_sessions SET scope_key=SHA2(CONCAT(CONVERT(domain USING utf8mb4),'::',CONVERT(session_id USING utf8mb4)),256)
         WHERE scope_key IS NULL OR OCTET_LENGTH(scope_key)=0;
    END IF;
    IF EXISTS (SELECT 1 FROM hx_sessions WHERE scope_key IS NULL OR BINARY scope_key <>
               BINARY SHA2(CONCAT(CONVERT(domain USING utf8mb4),'::',CONVERT(session_id USING utf8mb4)),256))
       OR EXISTS (SELECT 1 FROM hx_sessions GROUP BY scope_key HAVING COUNT(*)>1) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DB_MIGRATION_CONFLICT:hx_sessions.scope_key:VERIFY';
    END IF;
    -- 旧账本只有最后一次错误。仅给仍在待处理且未被领取的旧额度记录一次新预算。
    -- 不修改累计领取数、原始错误或可领取时间。已有新计数的混合历史不重算。
    IF NOT EXISTS (SELECT 1 FROM hx_runtime_configs WHERE config_key='migration.qidian_quota_attempts.v1') THEN
        UPDATE hx_qidian_messages SET quota_attempts=attempts
         WHERE status='queued' AND lease_id IS NULL AND attempts>0 AND quota_attempts=0
           AND INSTR(last_error,'DIFY_QUOTA_EXHAUSTED:')=1;
        SET v_quota_restored=ROW_COUNT();
        IF v_quota_restored>0 THEN
            INSERT INTO hx_runtime_configs (config_key,config_json,updated_at)
            VALUES ('migration.qidian_quota_attempts.v1',CONCAT('{"restored":',v_quota_restored,'}'),
                    DATE_FORMAT(UTC_TIMESTAMP(6),'%Y-%m-%dT%H:%i:%s.%fZ'));
        END IF;
    END IF;
    COMMIT;
    IF v_unique=0 THEN
        CREATE UNIQUE INDEX uk_hx_sessions_scope ON hx_sessions (scope_key);
    END IF;
END$$
DELIMITER ;
CALL hx_safe_session_scopes();
DROP PROCEDURE IF EXISTS hx_safe_session_scopes;
DROP PROCEDURE IF EXISTS hx_safe_add_column;
DROP PROCEDURE IF EXISTS hx_safe_add_index;
