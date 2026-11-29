package com.xddcodec.fs.system.controller;

import cn.dev33.satoken.annotation.SaCheckRole;
import com.xddcodec.fs.framework.common.domain.Result;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultNacosProperties;
import com.xddcodec.fs.system.domain.vo.GovernanceConfigSnapshotVO;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read-only admin diagnostic endpoint for inspecting live Nacos dynamic governance configuration.
 */
@RestController
@RequestMapping("/apis/system")
@RequiredArgsConstructor
@Tag(name = "动态治理配置诊断")
public class GovernanceConfigController {

    private final DocVaultDynamicConfigManager configManager;

    @Operation(summary = "获取当前动态治理配置快照与热刷新统计（仅工作空间管理员）")
    @GetMapping("/governance-config")
    @SaCheckRole("admin")
    public Result<GovernanceConfigSnapshotVO> getGovernanceConfig() {
        DocVaultNacosProperties props = configManager.getNacosProperties();
        GovernanceConfigSnapshotVO vo = new GovernanceConfigSnapshotVO(
                configManager.isNacosConnected(),
                props.getServerAddr(),
                props.getDataId(),
                props.getGroup(),
                configManager.getConfigSource(),
                configManager.getReloadCount(),
                configManager.getLastUpdatedAt(),
                configManager.getSnapshot()
        );
        return Result.ok(vo);
    }
}
