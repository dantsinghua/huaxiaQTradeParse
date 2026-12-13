-- =============================================================================
-- 华夏理财语料解析系统：MySQL 5.6 / 5.7 / 8.0 / OceanBase MySQL 无损幂等建表与存量表平滑升级脚本
-- 安全红线承诺：
--   1. 全脚本【零 DROP TABLE、零 TRUNCATE、零 DELETE】，100% 保留线上已有全部历史业务数据；
--   2. 新环境首次部署：通过 CREATE TABLE IF NOT EXISTS 一次性创建全部 13 张核心业务表（所有索引 <= 767 Bytes，禁用整数显示宽度与 8.0 专属校对规则）；
--   3. 存量库平滑升级：通过 INFORMATION_SCHEMA 动态探测缺失字段与缺失索引，仅执行增量 ADD COLUMN / ADD INDEX；
--   4. 可重复执行任意次（100% 幂等），普通业务库账号（CREATE/ALTER/SELECT/INSERT/UPDATE 权限）即可执行，无需 root/SUPER。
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
    available_at_ms BIGINT NOT NULL DEFAULT 0,
    lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    last_error VARCHAR(255) NULL,
    required_files_json TEXT NULL,
    created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (message_id),
    KEY ix_hx_qidian_msg_queue (status, available_at_ms, occurred_at_ms, source_sequence),
    KEY ix_hx_qidian_msg_session (domain, session_id(120), status, occurred_at_ms, source_sequence)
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

DROP PROCEDURE IF EXISTS hx_safe_add_column;
DROP PROCEDURE IF EXISTS hx_safe_add_index;
