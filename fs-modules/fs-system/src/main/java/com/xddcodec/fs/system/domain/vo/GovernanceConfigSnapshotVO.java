package com.xddcodec.fs.system.domain.vo;

import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;

import java.time.Instant;

/**
 * Diagnostic response payload exposing the active Nacos governance snapshot and hot-reload telemetry.
 */
public record GovernanceConfigSnapshotVO(
        boolean nacosConnected,
        String serverAddr,
        String dataId,
        String group,
        String configSource,
        long reloadCount,
        Instant lastUpdatedAt,
        DocVaultGovernanceProperties governance
) {
}
