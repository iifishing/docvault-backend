package com.xddcodec.fs.system.quota.dto;

import jakarta.validation.constraints.Min;
import lombok.Data;

@Data
public class UpdateQuotaLimitsCmd {

    @Min(value = 0, message = "存储配额上限不能为负数")
    private Long storageQuota;

    @Min(value = 0, message = "AI Token 配额上限不能为负数")
    private Long tokenQuota;
}
