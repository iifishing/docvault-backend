package com.xddcodec.fs.system.quota.domain;

import com.mybatisflex.annotation.Id;
import com.mybatisflex.annotation.Table;
import lombok.Data;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 工作空间存储容量与 AI Token 双配额账户实体
 */
@Data
@Table("workspace_quota_account")
public class WorkspaceQuotaAccount implements Serializable {

    @Id
    private String workspaceId;

    private Long storageQuota;

    private Long storageUsed;

    private Long storageReserved;

    private Long tokenQuota;

    private Long tokenUsed;

    private Long tokenReserved;

    private Long version;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}
