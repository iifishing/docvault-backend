package com.xddcodec.fs.system.quota.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;

@Data
public class TokenQuotaCmd {

    @NotBlank(message = "业务单号 bizId 不能为空")
    private String bizId;

    @Min(value = 0, message = "额度数量不能为负数")
    private Long amount;

    private String remark;
}
