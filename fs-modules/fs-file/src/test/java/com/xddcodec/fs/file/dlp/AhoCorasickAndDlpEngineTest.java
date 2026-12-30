package com.xddcodec.fs.file.dlp;

import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import com.xddcodec.fs.framework.nacos.GovernanceConfigChangedEvent;
import com.xddcodec.fs.storage.facade.StorageServiceFacade;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class AhoCorasickAndDlpEngineTest {

    @Test
    @DisplayName("Aho-Corasick automaton finds overlapping patterns in single O(N+Z) pass")
    void shouldMatchMultipleAndOverlappingPatterns() {
        AhoCorasickAutomaton automaton = AhoCorasickAutomaton.build(
                List.of("AKIA", "LTAI", "sk-", "sk-proj-", "ghp_"),
                false
        );

        String payload = "aws=AKIA9X7K2M4P8Q1R5T3V openai=sk-proj-9kLmN2pQrStUvWxYz0123456789";
        List<AhoCorasickAutomaton.Match> matches = automaton.search(payload);

        assertThat(matches).extracting(AhoCorasickAutomaton.Match::pattern)
                .containsExactly("AKIA", "sk-", "sk-proj-");
    }

    @Test
    @DisplayName("Shannon entropy and GB 11643-1999 Chinese ID card checksum filter noise accurately")
    void shouldCalculateEntropyAndValidateIdCardChecksum() {
        double lowEntropy = ShannonEntropyCalculator.calculate("aaaaaaaaaaaaaaaaaaaa");
        double highEntropy = ShannonEntropyCalculator.calculate("9xK2#mP7vQ4!zR8wN1sT5bL6cF0yH3jD");

        assertThat(lowEntropy).isZero();
        assertThat(highEntropy).isGreaterThan(4.5d);

        // Valid GB 11643-1999 test ID card checksum (11010519491231002X) vs invalid 18-digit order number
        assertThat(ShareDlpScannerService.isValidChineseIdCard("11010519491231002X")).isTrue();
        assertThat(ShareDlpScannerService.isValidChineseIdCard("110105194912310021")).isFalse();
    }

    @Test
    @DisplayName("Two-layer DLP blocks genuine production credentials while filtering README/example placeholders")
    void shouldBlockRealSecretsAndAllowDocExamples() {
        ShareDlpScannerService scanner = buildStandaloneScanner();

        // 1. Genuine production AWS + OpenAI + JSON quoted secret -> MUST BLOCK
        String prodEnv = "AWS_ACCESS_KEY_ID=AKIA9X7K2M4P8Q1R5T3V\nOPENAI_API_KEY=sk-9kLmN2pQrStUvWxYz8A7bC6dE5fG4hJ3k\n{\"access_secret\": \"H7jK9mN2pQ4rS6tU8vW0xY2zA4bC6dE8\"}";
        DlpScanResultVO prodRes = scanner.scanSampleText("prod.env", prodEnv, false);
        assertThat(prodRes.blocked()).isTrue();
        assertThat(prodRes.riskLevel()).isEqualTo("BLOCKED");
        assertThat(prodRes.confirmedFindingCount()).isGreaterThanOrEqualTo(3);
        // Raw secrets must never leak into findings
        assertThat(prodRes.findings()).allSatisfy(f -> assertThat(f.maskedSnippet()).contains("****"));

        // 2. Documentation examples -> Layer 1 catches candidates, Layer 2 filters them as false positives!
        String readmeExample = """
                # Quickstart 示例文档
                AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE
                OPENAI_API_KEY=sk-your_openai_api_key_placeholder_123456
                DATABASE_URL=jdbc:mysql://localhost:3306/demo?user=root:root@localhost
                """;
        DlpScanResultVO layer1Only = scanner.scanSampleText("README.md", readmeExample, true);
        DlpScanResultVO layer1And2 = scanner.scanSampleText("README.md", readmeExample, false);

        assertThat(layer1Only.blocked()).isTrue();
        assertThat(layer1Only.confirmedFindingCount()).isGreaterThanOrEqualTo(2);
        assertThat(layer1And2.blocked()).isFalse();
        assertThat(layer1And2.confirmedFindingCount()).isZero();
        assertThat(layer1And2.filteredFalsePositiveCount()).isGreaterThanOrEqualTo(2);
    }

    @Test
    @DisplayName("Nacos GovernanceConfigChangedEvent hot-reloads AC Trie lock-free without disrupting concurrent scanners")
    void shouldHotReloadRuleSetLockFreeUnderConcurrency() throws Exception {
        @SuppressWarnings("unchecked")
        ObjectProvider<com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager> cfgProvider = mock(ObjectProvider.class);
        DlpRuleManager ruleManager = new DlpRuleManager(cfgProvider);
        ShareDlpScannerService scanner = buildStandaloneScanner(ruleManager);

        String customSecret = "INTERNAL_KEY=DOCVAULT_SEC_9xK2mP7vQ4zR8wN1sT5bL6";
        // Before reload: prefix DOCVAULT_SEC_ is not in default prefixes, and if threshold is high, not blocked
        DocVaultGovernanceProperties.ShareGovernance initial = new DocVaultGovernanceProperties.ShareGovernance(
                5, true, 5.5d, List.of("AKIA", "LTAI", "sk-")
        );
        ruleManager.reload(initial);
        assertThat(scanner.scanSampleText("notes.txt", customSecret, false).blocked()).isFalse();

        // Concurrently scan while firing Nacos hot-reload adding DOCVAULT_SEC_
        AtomicBoolean failed = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var readerTask = executor.submit(() -> {
                started.countDown();
                for (int i = 0; i < 200; i++) {
                    try {
                        scanner.scanSampleText("notes.txt", customSecret, false);
                    } catch (Throwable ex) {
                        failed.set(true);
                    }
                }
            });
            started.await();

            DocVaultGovernanceProperties prevProps = new DocVaultGovernanceProperties(null, null, initial, null);
            DocVaultGovernanceProperties.ShareGovernance updatedShare = new DocVaultGovernanceProperties.ShareGovernance(
                    5, true, 5.5d, List.of("AKIA", "LTAI", "sk-", "DOCVAULT_SEC_")
            );
            DocVaultGovernanceProperties nextProps = new DocVaultGovernanceProperties(null, null, updatedShare, null);

            ruleManager.onGovernanceConfigChanged(new GovernanceConfigChangedEvent(
                    this, prevProps, nextProps, Instant.now(), 2L, "docvault-governance.yaml", "DOCVAULT_GROUP"
            ));
            readerTask.get();
        }

        assertThat(failed.get()).isFalse();
        DlpScanResultVO afterReload = scanner.scanSampleText("notes.txt", customSecret, false);
        assertThat(afterReload.blocked()).isTrue();
        assertThat(afterReload.findings()).anyMatch(f -> f.ruleName().contains("DOCVAULT_SEC_"));
    }

    private ShareDlpScannerService buildStandaloneScanner() {
        @SuppressWarnings("unchecked")
        ObjectProvider<com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager> cfgProvider = mock(ObjectProvider.class);
        return buildStandaloneScanner(new DlpRuleManager(cfgProvider));
    }

    private ShareDlpScannerService buildStandaloneScanner(DlpRuleManager ruleManager) {
        @SuppressWarnings("unchecked")
        ObjectProvider<FileDocumentMetaMapper> metaProvider = mock(ObjectProvider.class);
        @SuppressWarnings("unchecked")
        ObjectProvider<org.springframework.transaction.PlatformTransactionManager> txProvider = mock(ObjectProvider.class);
        return new ShareDlpScannerService(
                ruleManager,
                new HeuristicDlpDisambiguator(),
                mock(FileInfoService.class),
                mock(StorageServiceFacade.class),
                metaProvider,
                txProvider,
                new ObjectMapper()
        );
    }
}
