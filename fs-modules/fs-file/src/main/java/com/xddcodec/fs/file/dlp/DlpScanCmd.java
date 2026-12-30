package com.xddcodec.fs.file.dlp;

import lombok.Data;

import java.util.List;

/**
 * 外链前置 DLP 敏感扫描预检请求 DTO（支持按 fileIds 扫描真实文件，或传入 sampleText 进行规则/误报演练）
 */
@Data
public class DlpScanCmd {

    /**
     * 待扫描文件/文件夹 ID 列表
     */
    private List<String> fileIds;

    /**
     * 可选：直接传入文本样本进行预检与规则热更新验证
     */
    private String sampleText;

    /**
     * 可选：样本文件名（用于上下文消歧语境识别，如 .env.example / prod-config.yml）
     */
    private String fileName;

    /**
     * 可选：是否跳过二层消歧（仅用于基准对比 Layer-1 粗扫 vs Layer-1+2 联合消歧）
     */
    private Boolean bypassDisambiguation;
}
