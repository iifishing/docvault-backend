package com.xddcodec.fs.framework.nacos;

import lombok.Getter;
import org.springframework.context.ApplicationEvent;

import java.time.Instant;

/**
 * Spring domain event published whenever {@link DocVaultDynamicConfigManager}
 * hot-reloads a changed governance snapshot from Nacos.
 */
@Getter
public class GovernanceConfigChangedEvent extends ApplicationEvent {

    private final DocVaultGovernanceProperties previous;
    private final DocVaultGovernanceProperties current;
    private final Instant changedAt;
    private final long reloadCount;
    private final String dataId;
    private final String group;

    public GovernanceConfigChangedEvent(
            Object source,
            DocVaultGovernanceProperties previous,
            DocVaultGovernanceProperties current,
            Instant changedAt,
            long reloadCount,
            String dataId,
            String group
    ) {
        super(source);
        this.previous = previous;
        this.current = current;
        this.changedAt = changedAt;
        this.reloadCount = reloadCount;
        this.dataId = dataId;
        this.group = group;
    }
}
