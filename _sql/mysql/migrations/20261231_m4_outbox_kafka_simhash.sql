-- =========================================================================
-- DocVault Milestone M4 Migration:
--   1. file_info parse_status / parse_error / parsed_at
--   2. file_document_meta cataloging & SimHash 4x16bit band columns
--   3. sys_outbox_event (Transactional Outbox)
--   4. sys_event_consume_log (Kafka Consumer Idempotency)
--   5. file_collection_similarity_report (Two-Tier Collection Dedup Report)
-- =========================================================================

-- 1. file_info 幂等扩展解析状态机字段
SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_info' AND column_name = 'parse_status'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_info` ADD COLUMN `parse_status` VARCHAR(16) NOT NULL DEFAULT ''NONE'' COMMENT ''文档异步解析状态：NONE/UPLOADED/PARSING/INDEXED/FAILED/SKIPPED'' AFTER `tree_path`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_info' AND column_name = 'parse_error'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_info` ADD COLUMN `parse_error` VARCHAR(512) DEFAULT NULL COMMENT ''解析失败原因摘要'' AFTER `parse_status`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_info' AND column_name = 'parsed_at'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_info` ADD COLUMN `parsed_at` DATETIME DEFAULT NULL COMMENT ''最近一次解析索引完成时间'' AFTER `parse_error`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @idx_exists = (
    SELECT COUNT(1) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'file_info' AND index_name = 'idx_workspace_parse_status'
);
SET @sql_stmt = IF(
    @idx_exists = 0,
    'ALTER TABLE `file_info` ADD INDEX `idx_workspace_parse_status` (`workspace_id`, `parse_status`)',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- 2. file_document_meta 幂等扩展编目与 SimHash 4x16bit 分段桶字段
SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'doc_type'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `doc_type` VARCHAR(32) DEFAULT NULL COMMENT ''文档类型：REPORT/CONTRACT/RESUME/CODE/SPREADSHEET/NOTE/OTHER'' AFTER `ai_tags`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'suggested_name'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `suggested_name` VARCHAR(255) DEFAULT NULL COMMENT ''收集箱静默AI编目建议规范文件名'' AFTER `doc_type`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'page_count'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `page_count` INT DEFAULT NULL COMMENT ''PDF页数或章节/Sheet数'' AFTER `suggested_name`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'parent_chunk_count'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `parent_chunk_count` INT DEFAULT NULL COMMENT ''父块数量'' AFTER `page_count`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'child_chunk_count'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `child_chunk_count` INT DEFAULT NULL COMMENT ''子块数量'' AFTER `parent_chunk_count`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'simhash_band0'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `simhash_band0` INT UNSIGNED DEFAULT NULL COMMENT ''SimHash高16位分段桶[48..63]'' AFTER `simhash`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'simhash_band1'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `simhash_band1` INT UNSIGNED DEFAULT NULL COMMENT ''SimHash次高16位分段桶[32..47]'' AFTER `simhash_band0`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'simhash_band2'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `simhash_band2` INT UNSIGNED DEFAULT NULL COMMENT ''SimHash次低16位分段桶[16..31]'' AFTER `simhash_band1`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @col_exists = (
    SELECT COUNT(1) FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND column_name = 'simhash_band3'
);
SET @sql_stmt = IF(
    @col_exists = 0,
    'ALTER TABLE `file_document_meta` ADD COLUMN `simhash_band3` INT UNSIGNED DEFAULT NULL COMMENT ''SimHash低16位分段桶[0..15]'' AFTER `simhash_band2`',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @idx_exists = (
    SELECT COUNT(1) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND index_name = 'idx_ws_simhash_b0'
);
SET @sql_stmt = IF(@idx_exists = 0, 'ALTER TABLE `file_document_meta` ADD INDEX `idx_ws_simhash_b0` (`workspace_id`, `simhash_band0`)', 'SELECT 1');
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @idx_exists = (
    SELECT COUNT(1) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND index_name = 'idx_ws_simhash_b1'
);
SET @sql_stmt = IF(@idx_exists = 0, 'ALTER TABLE `file_document_meta` ADD INDEX `idx_ws_simhash_b1` (`workspace_id`, `simhash_band1`)', 'SELECT 1');
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @idx_exists = (
    SELECT COUNT(1) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND index_name = 'idx_ws_simhash_b2'
);
SET @sql_stmt = IF(@idx_exists = 0, 'ALTER TABLE `file_document_meta` ADD INDEX `idx_ws_simhash_b2` (`workspace_id`, `simhash_band2`)', 'SELECT 1');
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @idx_exists = (
    SELECT COUNT(1) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'file_document_meta' AND index_name = 'idx_ws_simhash_b3'
);
SET @sql_stmt = IF(@idx_exists = 0, 'ALTER TABLE `file_document_meta` ADD INDEX `idx_ws_simhash_b3` (`workspace_id`, `simhash_band3`)', 'SELECT 1');
PREPARE stmt FROM @sql_stmt; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- 3. 本地事务发件箱表（Transactional Outbox）
CREATE TABLE IF NOT EXISTS `sys_outbox_event` (
  `id`              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '自增主键',
  `event_id`        VARCHAR(64)  NOT NULL COMMENT '全局唯一事件ID（消费端幂等键）',
  `aggregate_type`  VARCHAR(32)  NOT NULL COMMENT '聚合根类型：FILE / COLLECTION',
  `aggregate_id`    VARCHAR(128) NOT NULL COMMENT '聚合根ID（作为Kafka Partition Key保障同文档事件严格保序）',
  `event_type`      VARCHAR(64)  NOT NULL COMMENT '事件类型',
  `topic`           VARCHAR(128) NOT NULL COMMENT '目标Kafka Topic',
  `payload`         MEDIUMTEXT   NOT NULL COMMENT '事件载荷JSON',
  `status`          VARCHAR(16)  NOT NULL DEFAULT 'PENDING' COMMENT '投递状态：PENDING / SENT / DEAD',
  `retry_count`     INT          NOT NULL DEFAULT 0 COMMENT '已重试次数',
  `max_retries`     INT          NOT NULL DEFAULT 5 COMMENT '最大重试次数',
  `next_retry_time` DATETIME     NOT NULL COMMENT '下次可拉取重试时间（指数退避）',
  `last_error`      VARCHAR(512) DEFAULT NULL COMMENT '最近一次投递失败原因',
  `created_at`      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at`      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_outbox_event_id` (`event_id`) USING BTREE,
  KEY `idx_outbox_poll` (`status`, `next_retry_time`, `id`) USING BTREE,
  KEY `idx_outbox_aggregate` (`aggregate_type`, `aggregate_id`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='本地事务发件箱表';

-- 4. Kafka 消费端幂等去重表
CREATE TABLE IF NOT EXISTS `sys_event_consume_log` (
  `event_id`       VARCHAR(64)  NOT NULL COMMENT '事件ID',
  `consumer_group` VARCHAR(64)  NOT NULL COMMENT '消费组名称',
  `status`         VARCHAR(16)  NOT NULL DEFAULT 'PROCESSING' COMMENT 'PROCESSING / SUCCEEDED / DEAD',
  `retry_count`    INT          NOT NULL DEFAULT 0 COMMENT '消费失败重试次数',
  `last_error`     VARCHAR(512) DEFAULT NULL COMMENT '最近一次消费错误',
  `consumed_at`    DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at`     DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`event_id`, `consumer_group`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='Kafka事件消费幂等记录表';

-- 5. 文件收集箱双层查重报告表
CREATE TABLE IF NOT EXISTS `file_collection_similarity_report` (
  `id`                        VARCHAR(64)   NOT NULL COMMENT '报告主键',
  `collection_id`             VARCHAR(128)  NOT NULL COMMENT '收集箱ID',
  `workspace_id`              VARCHAR(128)  NOT NULL COMMENT '工作空间ID',
  `file_a_id`                 VARCHAR(128)  NOT NULL COMMENT '文档A ID（规范化强制 file_a_id < file_b_id）',
  `file_b_id`                 VARCHAR(128)  NOT NULL COMMENT '文档B ID',
  `submission_a_id`           VARCHAR(128)  DEFAULT NULL COMMENT '提交记录A ID',
  `submission_b_id`           VARCHAR(128)  DEFAULT NULL COMMENT '提交记录B ID',
  `submitter_a`               VARCHAR(64)   DEFAULT NULL COMMENT '提交人A姓名',
  `submitter_b`               VARCHAR(64)   DEFAULT NULL COMMENT '提交人B姓名',
  `file_a_name`               VARCHAR(255)  DEFAULT NULL COMMENT '文档A文件名',
  `file_b_name`               VARCHAR(255)  DEFAULT NULL COMMENT '文档B文件名',
  `hamming_distance`          INT           NOT NULL COMMENT '64位SimHash海明距离',
  `max_cosine_similarity`     DECIMAL(6,4)  NOT NULL COMMENT '最高雷同段落向量余弦相似度',
  `avg_top_cosine_similarity` DECIMAL(6,4)  NOT NULL COMMENT 'Top-3雷同段落平均余弦相似度',
  `risk_level`                VARCHAR(16)   NOT NULL COMMENT '雷同风险等级：HIGH / MEDIUM / LOW',
  `matched_segments_json`     MEDIUMTEXT    DEFAULT NULL COMMENT 'Top相似段落定位明细JSON（含页码/标题/片段/余弦值）',
  `created_at`                DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at`                DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_collection_file_pair` (`collection_id`, `file_a_id`, `file_b_id`) USING BTREE,
  KEY `idx_collection_risk` (`collection_id`, `risk_level`, `max_cosine_similarity` DESC) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='文件收集箱疑似雷同文档对与段落定位报告表';
