package com.xddcodec.fs.framework.nacos;

import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.ConfigType;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class DocVaultDynamicConfigManagerTest {

    @Test
    @DisplayName("Should seed default YAML when Nacos is empty and hot-reload AtomicReference + emit event on update")
    void shouldSeedAndHotReloadSnapshotWithDomainEvent() throws Exception {
        ConfigService mockConfigService = mock(ConfigService.class);
        when(mockConfigService.getConfig(eq("docvault-governance.yaml"), eq("DOCVAULT_GROUP"), anyLong()))
                .thenReturn(null);
        when(mockConfigService.publishConfig(
                eq("docvault-governance.yaml"),
                eq("DOCVAULT_GROUP"),
                eq(DocVaultGovernanceProperties.defaultYaml()),
                eq(ConfigType.YAML.getType())
        )).thenReturn(true);

        List<GovernanceConfigChangedEvent> capturedEvents = new ArrayList<>();
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof GovernanceConfigChangedEvent changedEvent) {
                capturedEvents.add(changedEvent);
            }
        };

        DocVaultNacosProperties props = new DocVaultNacosProperties();
        DocVaultDynamicConfigManager manager = new DocVaultDynamicConfigManager(
                props,
                publisher,
                clientProps -> mockConfigService
        );

        manager.initialize();

        assertThat(manager.isNacosConnected()).isTrue();
        assertThat(manager.getConfigSource()).isEqualTo("NACOS_INITIAL");
        assertThat(manager.getReloadCount()).isZero();
        assertThat(manager.getSnapshot().transfer().chunkSizeMb()).isEqualTo(5);
        assertThat(manager.getSnapshot().share().dlpEntropyThreshold()).isEqualTo(4.2d);
        assertThat(manager.getSnapshot().rag().vectorWeight()).isEqualTo(0.6d);

        ArgumentCaptor<Listener> listenerCaptor = ArgumentCaptor.forClass(Listener.class);
        verify(mockConfigService).addListener(eq("docvault-governance.yaml"), eq("DOCVAULT_GROUP"), listenerCaptor.capture());

        // Trigger live hot-reload via Nacos listener with partial YAML override
        String updatedYaml = """
                transfer:
                  chunkSizeMb: 10
                  bloomFilterEnabled: true
                share:
                  dlpEntropyThreshold: 3.85
                  dlpBlockedPrefixes:
                    - "AKIA"
                    - "LTAI"
                    - "sk-"
                    - "ghp_"
                rag:
                  bm25Weight: 0.35
                  vectorWeight: 0.65
                """;
        listenerCaptor.getValue().receiveConfigInfo(updatedYaml);

        assertThat(manager.getConfigSource()).isEqualTo("NACOS_HOT_RELOAD");
        assertThat(manager.getReloadCount()).isEqualTo(1L);
        assertThat(manager.getSnapshot().transfer().chunkSizeMb()).isEqualTo(10);
        // Unspecified fields retain defaults safely
        assertThat(manager.getSnapshot().transfer().orphanExpireHours()).isEqualTo(24);
        assertThat(manager.getSnapshot().quota().defaultStorageBytes()).isEqualTo(10_737_418_240L);
        assertThat(manager.getSnapshot().share().dlpEntropyThreshold()).isEqualTo(3.85d);
        assertThat(manager.getSnapshot().share().dlpBlockedPrefixes()).containsExactly("AKIA", "LTAI", "sk-", "ghp_");
        assertThat(manager.getSnapshot().rag().vectorWeight()).isEqualTo(0.65d);

        assertThat(capturedEvents).hasSize(1);
        GovernanceConfigChangedEvent emitted = capturedEvents.getFirst();
        assertThat(emitted.getPrevious().transfer().chunkSizeMb()).isEqualTo(5);
        assertThat(emitted.getCurrent().transfer().chunkSizeMb()).isEqualTo(10);
        assertThat(emitted.getReloadCount()).isEqualTo(1L);

        manager.destroy();
    }

    @Test
    @DisplayName("Should retain last known-good snapshot and emit no event when incoming YAML is malformed")
    void shouldRetainPreviousSnapshotOnMalformedYaml() {
        List<GovernanceConfigChangedEvent> capturedEvents = new ArrayList<>();
        DocVaultNacosProperties props = new DocVaultNacosProperties();
        props.setEnabled(false);

        DocVaultDynamicConfigManager manager = new DocVaultDynamicConfigManager(
                props,
                event -> {
                    if (event instanceof GovernanceConfigChangedEvent changedEvent) {
                        capturedEvents.add(changedEvent);
                    }
                }
        );
        manager.initialize();

        boolean firstReload = manager.applyHotReload("""
                quota:
                  defaultMonthlyTokens: 800000
                """);
        assertThat(firstReload).isTrue();
        assertThat(manager.getSnapshot().quota().defaultMonthlyTokens()).isEqualTo(800_000L);
        assertThat(capturedEvents).hasSize(1);

        // Push invalid YAML syntax -> must be rejected without mutating snapshot
        boolean badReload = manager.applyHotReload("quota: [unclosed_yaml: ::::");
        assertThat(badReload).isFalse();
        assertThat(manager.getSnapshot().quota().defaultMonthlyTokens()).isEqualTo(800_000L);
        assertThat(manager.getReloadCount()).isEqualTo(1L);
        assertThat(capturedEvents).hasSize(1);

        manager.destroy();
    }

    @Test
    @DisplayName("Should degrade gracefully to LOCAL_FALLBACK defaults when Nacos is unreachable on boot")
    void shouldFallbackGracefullyWhenNacosUnreachable() {
        DocVaultNacosProperties props = new DocVaultNacosProperties();
        DocVaultDynamicConfigManager manager = new DocVaultDynamicConfigManager(
                props,
                event -> { },
                clientProps -> {
                    throw new NacosException(NacosException.SERVER_ERROR, "Connection refused");
                }
        );

        manager.initialize();

        assertThat(manager.isNacosConnected()).isFalse();
        assertThat(manager.getConfigSource()).isEqualTo("LOCAL_FALLBACK");
        assertThat(manager.getSnapshot()).isEqualTo(DocVaultGovernanceProperties.defaults());
        manager.destroy();
    }
}
