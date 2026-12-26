package com.xddcodec.fs.system.quota.config;

import com.xddcodec.fs.system.quota.mapper.WorkspaceQuotaAccountMapper;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;

import java.util.List;

/**
 * 启动期幂等为存量工作空间补建双配额账户并同步真实存储用量，同时显式注册配额子包 Mapper 扫描
 */
@Slf4j
@Configuration
@MapperScan("com.xddcodec.fs.system.quota.mapper")
@RequiredArgsConstructor
public class WorkspaceQuotaBootstrapRunner {

    private final WorkspaceQuotaAccountMapper accountMapper;
    private final WorkspaceQuotaService workspaceQuotaService;

    @EventListener(ApplicationReadyEvent.class)
    public void bootstrapExistingWorkspaces() {
        try {
            List<String> workspaceIds = accountMapper.listAllWorkspaceIds();
            for (String wsId : workspaceIds) {
                workspaceQuotaService.initAccountIfAbsent(wsId);
            }
            log.info("[QuotaBootstrap] Verified/initialized dual-quota accounts for {} workspaces.", workspaceIds.size());
        } catch (Exception ex) {
            log.warn("[QuotaBootstrap] Skipped or failed quota bootstrap: {}", ex.getMessage());
        }
    }
}
