package com.xddcodec.fs.framework.nacos;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.ConfigType;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Instant;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe dynamic configuration manager backed by Nacos ConfigService.
 * <p>
 * Holds an immutable {@link DocVaultGovernanceProperties} snapshot in an {@link AtomicReference}
 * for lock-free O(1) reads on request paths, while registering a virtual-thread Nacos listener
 * that atomically swaps snapshots and broadcasts {@link GovernanceConfigChangedEvent} on updates.
 */
@Slf4j
public class DocVaultDynamicConfigManager {

    @FunctionalInterface
    public interface ConfigServiceFactory {
        ConfigService create(Properties properties) throws NacosException;
    }

    private final DocVaultNacosProperties nacosProperties;
    private final ApplicationEventPublisher eventPublisher;
    private final ConfigServiceFactory configServiceFactory;

    private final AtomicReference<DocVaultGovernanceProperties> snapshotRef =
            new AtomicReference<>(DocVaultGovernanceProperties.defaults());
    private final AtomicReference<String> configSourceRef =
            new AtomicReference<>("LOCAL_FALLBACK");
    private final AtomicReference<Instant> lastUpdatedAtRef =
            new AtomicReference<>(Instant.now());
    private final AtomicLong reloadCount = new AtomicLong(0L);
    private final AtomicBoolean nacosConnected = new AtomicBoolean(false);

    private final ExecutorService listenerExecutor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("nacos-governance-", 0).factory()
    );

    private volatile ConfigService configService;
    private volatile Listener configListener;

    public DocVaultDynamicConfigManager(
            DocVaultNacosProperties nacosProperties,
            ApplicationEventPublisher eventPublisher
    ) {
        this(nacosProperties, eventPublisher, NacosFactory::createConfigService);
    }

    public DocVaultDynamicConfigManager(
            DocVaultNacosProperties nacosProperties,
            ApplicationEventPublisher eventPublisher,
            ConfigServiceFactory configServiceFactory
    ) {
        this.nacosProperties = Objects.requireNonNull(nacosProperties, "nacosProperties must not be null");
        this.eventPublisher = Objects.requireNonNull(eventPublisher, "eventPublisher must not be null");
        this.configServiceFactory = Objects.requireNonNull(configServiceFactory, "configServiceFactory must not be null");
    }

    @PostConstruct
    public void initialize() {
        if (!nacosProperties.isEnabled()) {
            log.info("[NacosGovernance] Remote Nacos disabled (docvault.nacos.enabled=false); using LOCAL_FALLBACK defaults.");
            return;
        }

        String dataId = nacosProperties.getDataId();
        String group = nacosProperties.getGroup();

        try {
            Properties clientProps = buildClientProperties();
            this.configService = configServiceFactory.create(clientProps);

            String remoteContent = configService.getConfig(dataId, group, nacosProperties.getTimeoutMs());
            if ((remoteContent == null || remoteContent.isBlank()) && nacosProperties.isSeedDefaultIfAbsent()) {
                String seedYaml = DocVaultGovernanceProperties.defaultYaml();
                boolean seeded = configService.publishConfig(dataId, group, seedYaml, ConfigType.YAML.getType());
                if (seeded) {
                    remoteContent = seedYaml;
                    log.info("[NacosGovernance] Seeded initial governance YAML to Nacos (dataId={}, group={})", dataId, group);
                }
            }

            if (remoteContent != null && !remoteContent.isBlank()) {
                DocVaultGovernanceProperties parsed = DocVaultGovernanceYamlParser.parse(remoteContent);
                snapshotRef.set(parsed);
                configSourceRef.set("NACOS_INITIAL");
                lastUpdatedAtRef.set(Instant.now());
                log.info("[NacosGovernance] Loaded initial governance config from Nacos (serverAddr={}, dataId={}, group={})",
                        nacosProperties.getServerAddr(), dataId, group);
            } else {
                log.warn("[NacosGovernance] Remote Nacos config empty (dataId={}, group={}); retaining LOCAL_FALLBACK defaults.",
                        dataId, group);
            }

            this.configListener = new Listener() {
                @Override
                public Executor getExecutor() {
                    return listenerExecutor;
                }

                @Override
                public void receiveConfigInfo(String configInfo) {
                    applyHotReload(configInfo);
                }
            };
            configService.addListener(dataId, group, configListener);
            nacosConnected.set(true);
        } catch (Exception ex) {
            nacosConnected.set(false);
            configSourceRef.set("LOCAL_FALLBACK");
            log.warn("[NacosGovernance] Nacos unreachable or init failed (serverAddr={}, dataId={}, group={}): {}. Graceful fallback to local defaults.",
                    nacosProperties.getServerAddr(), dataId, group, ex.getMessage());
        }
    }

    /**
     * Atomically parses and applies a hot-reloaded YAML payload, retaining the previous known-good
     * snapshot if the incoming payload is malformed.
     */
    public boolean applyHotReload(String yamlContent) {
        String dataId = nacosProperties.getDataId();
        String group = nacosProperties.getGroup();
        if (yamlContent == null || yamlContent.isBlank()) {
            log.warn("[NacosGovernance] Ignored blank hot-reload payload for dataId={}, group={}; retaining previous snapshot.",
                    dataId, group);
            return false;
        }

        final DocVaultGovernanceProperties updated;
        try {
            updated = DocVaultGovernanceYamlParser.parse(yamlContent);
        } catch (Exception ex) {
            log.error("[NacosGovernance] Rejected malformed YAML during hot-reload (dataId={}, group={}); retaining previous snapshot. Cause: {}",
                    dataId, group, ex.getMessage());
            return false;
        }

        DocVaultGovernanceProperties previous = snapshotRef.getAndSet(updated);
        Instant now = Instant.now();
        lastUpdatedAtRef.set(now);
        configSourceRef.set("NACOS_HOT_RELOAD");
        nacosConnected.set(true);

        if (Objects.equals(previous, updated)) {
            log.debug("[NacosGovernance] Received identical governance config for dataId={}, group={}; no event emitted.",
                    dataId, group);
            return false;
        }

        long count = reloadCount.incrementAndGet();
        GovernanceConfigChangedEvent event = new GovernanceConfigChangedEvent(
                this, previous, updated, now, count, dataId, group
        );
        log.info("[NacosGovernance] GovernanceConfigChangedEvent emitted (reloadCount={}, dataId={}, group={}, snapshot={})",
                count, dataId, group, updated);
        eventPublisher.publishEvent(event);
        return true;
    }

    public DocVaultGovernanceProperties getSnapshot() {
        return snapshotRef.get();
    }

    public boolean isNacosConnected() {
        return nacosConnected.get();
    }

    public String getConfigSource() {
        return configSourceRef.get();
    }

    public long getReloadCount() {
        return reloadCount.get();
    }

    public Instant getLastUpdatedAt() {
        return lastUpdatedAtRef.get();
    }

    public DocVaultNacosProperties getNacosProperties() {
        return nacosProperties;
    }

    private Properties buildClientProperties() {
        Properties props = new Properties();
        props.put(PropertyKeyConst.SERVER_ADDR, nacosProperties.getServerAddr());
        if (nacosProperties.getNamespace() != null && !nacosProperties.getNamespace().isBlank()) {
            props.put(PropertyKeyConst.NAMESPACE, nacosProperties.getNamespace().trim());
        }
        if (nacosProperties.getUsername() != null && !nacosProperties.getUsername().isBlank()) {
            props.put(PropertyKeyConst.USERNAME, nacosProperties.getUsername().trim());
        }
        if (nacosProperties.getPassword() != null && !nacosProperties.getPassword().isBlank()) {
            props.put(PropertyKeyConst.PASSWORD, nacosProperties.getPassword());
        }
        return props;
    }

    @PreDestroy
    public void destroy() {
        try {
            if (configService != null && configListener != null) {
                configService.removeListener(nacosProperties.getDataId(), nacosProperties.getGroup(), configListener);
            }
            if (configService != null) {
                configService.shutDown();
            }
        } catch (Exception ex) {
            log.debug("[NacosGovernance] Error while shutting down Nacos ConfigService: {}", ex.getMessage());
        } finally {
            listenerExecutor.shutdownNow();
        }
    }
}
