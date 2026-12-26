package com.xddcodec.fs.file.cache;

import com.xddcodec.fs.file.mapper.FileInfoMapper;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

class DedupBloomFilterServiceTest {

    @SuppressWarnings("unchecked")
    private static <T> ObjectProvider<T> providerOf(T instance) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(instance);
        return provider;
    }

    @SuppressWarnings("unchecked")
    @Test
    void mightContainShouldFastRejectNewFileAndAcceptExistingFile() {
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<String> bloom = mock(RBloomFilter.class);
        FileInfoMapper mapper = mock(FileInfoMapper.class);
        DocVaultDynamicConfigManager configManager = mock(DocVaultDynamicConfigManager.class);

        when(redisson.<String>getBloomFilter(DedupBloomFilterService.BLOOM_FILTER_KEY)).thenReturn(bloom);
        when(bloom.tryInit(anyLong(), anyDouble())).thenReturn(true);
        when(mapper.selectListByQuery(any())).thenReturn(Collections.emptyList());
        when(configManager.getSnapshot()).thenReturn(DocVaultGovernanceProperties.defaults());

        String existingFp = DedupBloomFilterService.buildFingerprint("minio-1", "ABCDEF123456", 4096L);
        String missingFp = DedupBloomFilterService.buildFingerprint("minio-1", "999999999999", 8192L);
        when(bloom.contains(existingFp)).thenReturn(true);
        when(bloom.contains(missingFp)).thenReturn(false);

        DedupBloomFilterService service = new DedupBloomFilterService(
                providerOf(redisson),
                mapper,
                providerOf(configManager)
        );
        service.warmUpOnStartup();

        assertTrue(service.isInitialized());
        assertFalse(service.mightContain("minio-1", "999999999999", 8192L));
        assertTrue(service.mightContain("minio-1", "abcdef123456", 4096L));

        service.put("minio-1", "999999999999", 8192L);
        verify(bloom).add(missingFp);
    }

    @SuppressWarnings("unchecked")
    @Test
    void mightContainShouldBypassWhenDisabledByNacos() {
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<String> bloom = mock(RBloomFilter.class);
        FileInfoMapper mapper = mock(FileInfoMapper.class);
        DocVaultDynamicConfigManager configManager = mock(DocVaultDynamicConfigManager.class);

        when(redisson.<String>getBloomFilter(DedupBloomFilterService.BLOOM_FILTER_KEY)).thenReturn(bloom);
        when(mapper.selectListByQuery(any())).thenReturn(Collections.emptyList());
        DocVaultGovernanceProperties disabledSnapshot = new DocVaultGovernanceProperties(
                new DocVaultGovernanceProperties.TransferGovernance(5, 24, false),
                DocVaultGovernanceProperties.QuotaGovernance.defaults(),
                DocVaultGovernanceProperties.ShareGovernance.defaults(),
                DocVaultGovernanceProperties.RagGovernance.defaults()
        );
        when(configManager.getSnapshot()).thenReturn(disabledSnapshot);

        DedupBloomFilterService service = new DedupBloomFilterService(
                providerOf(redisson),
                mapper,
                providerOf(configManager)
        );
        service.warmUpOnStartup();

        assertTrue(service.mightContain("minio-1", "brand-new-md5", 1024L));
        verify(bloom, never()).contains(Mockito.anyString());
    }

    @SuppressWarnings("unchecked")
    @Test
    void mightContainShouldGracefullyFallbackToTrueOnRedisError() {
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<String> bloom = mock(RBloomFilter.class);
        FileInfoMapper mapper = mock(FileInfoMapper.class);
        DocVaultDynamicConfigManager configManager = mock(DocVaultDynamicConfigManager.class);

        when(redisson.<String>getBloomFilter(DedupBloomFilterService.BLOOM_FILTER_KEY)).thenReturn(bloom);
        when(mapper.selectListByQuery(any())).thenReturn(Collections.emptyList());
        when(configManager.getSnapshot()).thenReturn(DocVaultGovernanceProperties.defaults());
        when(bloom.contains(Mockito.anyString())).thenThrow(new RuntimeException("Simulated Redis timeout"));

        DedupBloomFilterService service = new DedupBloomFilterService(
                providerOf(redisson),
                mapper,
                providerOf(configManager)
        );
        service.warmUpOnStartup();

        assertTrue(service.mightContain("minio-1", "deadbeef", 2048L));
    }
}
