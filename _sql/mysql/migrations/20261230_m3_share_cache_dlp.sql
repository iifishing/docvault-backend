-- =========================================================================
-- DocVault Milestone M3 Migration: Document Meta (DLP + Preview Cache) & Share Access Index
-- =========================================================================

CREATE TABLE IF NOT EXISTS `file_document_meta` (
  `file_id`             VARCHAR(128) NOT NULL COMMENT '文件ID（关联 file_info.id）',
  `workspace_id`        VARCHAR(128) NOT NULL COMMENT '所属工作空间ID',
  `content_md5`         VARCHAR(64)  DEFAULT NULL COMMENT '扫描/转码时的文件内容指纹',
  `preview_cache_key`   VARCHAR(255) DEFAULT NULL COMMENT 'MinIO docvault-preview 桶中的转码PDF对象键',
  `dlp_risk_level`      VARCHAR(16)  NOT NULL DEFAULT 'NONE' COMMENT 'DLP风险等级：NONE / LOW / MEDIUM / HIGH / BLOCKED',
  `dlp_findings_json`   TEXT         DEFAULT NULL COMMENT '脱敏后的敏感命中明细JSON（严禁存储明文密钥）',
  `dlp_scanned_at`      DATETIME     DEFAULT NULL COMMENT '最近一次DLP扫描时间',
  `summary`             TEXT         DEFAULT NULL COMMENT '【M4预留】AI文档导读摘要',
  `ai_tags`             VARCHAR(512) DEFAULT NULL COMMENT '【M4预留】AI自动编目标签JSON',
  `simhash`             BIGINT       DEFAULT NULL COMMENT '【M4预留】64位SimHash文档指纹',
  `create_time`         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time`         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`file_id`) USING BTREE,
  KEY `idx_workspace_dlp` (`workspace_id`, `dlp_risk_level`) USING BTREE,
  KEY `idx_workspace_simhash` (`workspace_id`, `simhash`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='文档安全扫描、预览缓存与AI元数据表';

-- 幂等补充 file_share_access_record 复合索引
SET @idx_exists = (
    SELECT COUNT(1)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'file_share_access_record'
      AND index_name = 'idx_share_access_time'
);
SET @sql_stmt = IF(
    @idx_exists = 0,
    'ALTER TABLE `file_share_access_record` ADD INDEX `idx_share_access_time` (`share_id`, `access_time` DESC)',
    'SELECT 1'
);
PREPARE stmt FROM @sql_stmt;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
