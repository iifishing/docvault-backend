-- Milestone M2: Storage Capacity & Streaming AI Token Dual-Quota TCC Accounting Center

CREATE TABLE IF NOT EXISTS `workspace_quota_account` (
  `workspace_id`      VARCHAR(128) NOT NULL COMMENT '工作空间ID（主键）',
  `storage_quota`     BIGINT       NOT NULL DEFAULT 10737418240 COMMENT '存储容量上限（字节，默认10GB）',
  `storage_used`      BIGINT       NOT NULL DEFAULT 0 COMMENT '已实扣存储容量（字节，含回收站未彻底删除文件）',
  `storage_reserved`  BIGINT       NOT NULL DEFAULT 0 COMMENT '上传中预占冻结容量（字节）',
  `token_quota`       BIGINT       NOT NULL DEFAULT 500000 COMMENT '周期 AI Token 上限',
  `token_used`        BIGINT       NOT NULL DEFAULT 0 COMMENT '已实扣 AI Token',
  `token_reserved`    BIGINT       NOT NULL DEFAULT 0 COMMENT '流式推理中预占冻结 AI Token',
  `version`           BIGINT       NOT NULL DEFAULT 0 COMMENT '账务变更版本号',
  `create_time`       DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time`       DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`workspace_id`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='工作空间存储与AI Token双配额账户表';

CREATE TABLE IF NOT EXISTS `workspace_quota_ledger` (
  `id`                BIGINT       NOT NULL AUTO_INCREMENT COMMENT '流水主键',
  `workspace_id`      VARCHAR(128) NOT NULL COMMENT '所属工作空间ID',
  `biz_id`            VARCHAR(128) NOT NULL COMMENT '业务单号（taskId / copyBatchId / deleteBatchId / aiRequestId）',
  `quota_type`        VARCHAR(16)  NOT NULL COMMENT '配额类型：STORAGE / TOKEN',
  `stage`             VARCHAR(16)  NOT NULL COMMENT '账务阶段：TRY / CONFIRM / CANCEL / REFUND / RECONCILE',
  `status`            VARCHAR(16)  NOT NULL COMMENT '状态：FROZEN / CONFIRMED / CANCELED / COMPLETED',
  `reserved_amount`   BIGINT       NOT NULL DEFAULT 0 COMMENT '本次预占/释放的冻结额度',
  `actual_amount`     BIGINT       NOT NULL DEFAULT 0 COMMENT '本次实际扣减/退还额度',
  `expire_time`       DATETIME     DEFAULT NULL COMMENT 'TRY 冻结单超时截止时间（供定时补偿扫描）',
  `remark`            VARCHAR(255) DEFAULT NULL COMMENT '业务说明（文件名/模型名/对账原因等）',
  `create_time`       DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time`       DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_biz_quota_stage` (`biz_id`, `quota_type`, `stage`) USING BTREE,
  KEY `idx_workspace_time` (`workspace_id`, `create_time` DESC) USING BTREE,
  KEY `idx_frozen_expire` (`stage`, `status`, `expire_time`) USING BTREE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='工作空间双配额TCC幂等流水表';
