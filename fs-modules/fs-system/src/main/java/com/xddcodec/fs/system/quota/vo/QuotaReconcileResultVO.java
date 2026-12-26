package com.xddcodec.fs.system.quota.vo;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class QuotaReconcileResultVO {

    private int expiredFreezesCanceled;
    private int accountsAudited;
    private int accountsCorrected;
    private long totalStorageDriftBytes;
}
