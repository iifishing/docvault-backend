package com.xddcodec.fs.system.quota.vo;

import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@Builder
public class WorkspaceQuotaVO {

    private String workspaceId;

    private Long storageQuota;
    private Long storageUsed;
    private Long storageReserved;
    private Long storageAvailable;
    private Double storageUsagePct;

    private Long tokenQuota;
    private Long tokenUsed;
    private Long tokenReserved;
    private Long tokenAvailable;
    private Double tokenUsagePct;

    private Long version;
    private LocalDateTime updateTime;
}
