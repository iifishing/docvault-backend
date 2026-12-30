package com.xddcodec.fs.file.dlp;

import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import com.xddcodec.fs.framework.nacos.GovernanceConfigChangedEvent;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Lock-free DLP rule engine lifecycle manager backed by {@link AtomicReference}.
 * <p>
 * Subscribes to {@link GovernanceConfigChangedEvent} from Nacos: when {@code share.*} changes,
 * builds a brand-new immutable {@link CompiledDlpRuleSet} (including Aho-Corasick Trie & failure links)
 * offline and atomically swaps the pointer with zero reader contention or downtime.
 */
@Slf4j
@Component
public class DlpRuleManager {

    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final AtomicLong versionSeq = new AtomicLong(1L);
    private final AtomicReference<CompiledDlpRuleSet> activeRuleSetRef = new AtomicReference<>(
            CompiledDlpRuleSet.compile(1L, DocVaultGovernanceProperties.ShareGovernance.defaults())
    );

    public DlpRuleManager(ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider) {
        this.dynamicConfigManagerProvider = dynamicConfigManagerProvider;
    }

    @PostConstruct
    public void initializeFromCurrentGovernance() {
        DocVaultDynamicConfigManager manager = dynamicConfigManagerProvider.getIfAvailable();
        if (manager != null) {
            DocVaultGovernanceProperties.ShareGovernance share = manager.getSnapshot().share();
            CompiledDlpRuleSet initial = CompiledDlpRuleSet.compile(versionSeq.get(), share);
            activeRuleSetRef.set(initial);
            log.info("[DlpRuleManager] Initialized AC-automaton ruleSet v{} (enabled={}, entropyThreshold={}, prefixes={}, keywords={})",
                    initial.ruleVersion(), initial.enabled(), initial.entropyThreshold(),
                    initial.blockedPrefixes(), initial.sensitiveKeywords());
        }
    }

    @EventListener
    public void onGovernanceConfigChanged(GovernanceConfigChangedEvent event) {
        if (event == null || event.getCurrent() == null) {
            return;
        }
        DocVaultGovernanceProperties.ShareGovernance prev = event.getPrevious() != null
                ? event.getPrevious().share()
                : null;
        DocVaultGovernanceProperties.ShareGovernance curr = event.getCurrent().share();
        if (Objects.equals(prev, curr)) {
            return;
        }
        reload(curr);
    }

    /**
     * Rebuilds the Aho-Corasick Trie offline and atomically swaps the active snapshot.
     */
    public CompiledDlpRuleSet reload(DocVaultGovernanceProperties.ShareGovernance shareGovernance) {
        long startNs = System.nanoTime();
        long nextVer = versionSeq.incrementAndGet();
        CompiledDlpRuleSet compiled = CompiledDlpRuleSet.compile(nextVer, shareGovernance);
        activeRuleSetRef.set(compiled);
        long costUs = (System.nanoTime() - startNs) / 1_000L;
        log.info("[DlpRuleManager] Hot-reloaded DLP ruleSet v{} in {} us (enabled={}, entropyThreshold={}, prefixes={}, keywords={})",
                compiled.ruleVersion(), costUs, compiled.enabled(), compiled.entropyThreshold(),
                compiled.blockedPrefixes(), compiled.sensitiveKeywords());
        return compiled;
    }

    public CompiledDlpRuleSet getActiveRuleSet() {
        return activeRuleSetRef.get();
    }
}
