package com.xddcodec.fs.system.quota.domain;

import com.mybatisflex.annotation.Id;
import com.mybatisflex.annotation.KeyType;
import com.mybatisflex.annotation.Table;
import lombok.Data;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 双配额 TCC 幂等流水实体
 */
@Data
@Table("workspace_quota_ledger")
public class WorkspaceQuotaLedger implements Serializable {

    @Id(keyType = KeyType.Auto)
    private Long id;

    private String workspaceId;

    private String bizId;

    private String quotaType;

    private String stage;

    private String status;

    private Long reservedAmount;

    private Long actualAmount;

    private LocalDateTime expireTime;

    private String remark;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}
