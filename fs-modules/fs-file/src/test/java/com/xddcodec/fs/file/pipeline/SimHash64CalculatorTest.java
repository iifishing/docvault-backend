package com.xddcodec.fs.file.pipeline;

import com.xddcodec.fs.file.pipeline.dedup.CollectionSimilarityService;
import com.xddcodec.fs.file.pipeline.dedup.SimHash64Calculator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SimHash64CalculatorTest {

    @Test
    void nearDuplicateDocumentsHaveSmallHammingDistanceWhileUnrelatedDocumentsDiverge() {
        String docOriginal = """
                分布式文件存储系统架构设计与高并发优化实验报告。
                在本次实验中，我们基于 Java 21 虚拟线程与 Spring Boot 4 实现了大文件分片断点续传引擎。
                通过引入 Redisson 布隆过滤器拦截无效秒传查库，并结合 Redis Bitmap 与 Lua 脚本在单次网络往返内完成分片状态登记与字节幂等累加。
                实验结果表明，10000 个分片元数据内存占用从 1.2MB 降至 4.2KB，同时在并发重传场景下字节膨胀率严格为 0。
                """;
        String docMinorEdit = """
                分布式文件存储系统架构设计与高并发优化实验报告（修改版）。
                在本次实验中，我们基于 Java 21 虚拟线程与 Spring Boot 4 实现了大文件分片断点续传引擎。
                通过引入 Redisson 布隆过滤器拦截无效秒传查库，并结合 Redis Bitmap 与 Lua 脚本在单次网络往返内完成分片状态登记与字节幂等累加。
                实验结果表明，10000 个分片元数据内存占用大幅降低，同时在并发重传场景下字节膨胀率严格为 0。
                """;
        String docUnrelated = """
                2026年春季华东地区茶叶种植与土壤氮磷钾微量元素施肥方案调研汇总。
                针对杭州西湖龙井核心产区丘陵地貌，建议在清明前后控制茶树修剪高度，配合有机堆肥提升茶叶氨基酸含量与鲜爽口感。
                同时需密切关注梅雨季节排水沟渠疏通，防范茶小绿叶蝉与炭疽病爆发。
                """;

        long h1 = SimHash64Calculator.compute(docOriginal);
        long h2 = SimHash64Calculator.compute(docMinorEdit);
        long h3 = SimHash64Calculator.compute(docUnrelated);

        int distNear = SimHash64Calculator.hammingDistance(h1, h2);
        int distUnrelated = SimHash64Calculator.hammingDistance(h1, h3);

        assertTrue(distNear <= 8, "Near-duplicate documents should have Hamming distance <= 8, got " + distNear);
        assertTrue(distUnrelated >= 15, "Unrelated documents should diverge significantly, got " + distUnrelated);
    }

    @Test
    void pigeonholeFourBandIndexRecallsOneHundredPercentOfPairsWithinDistanceThree() {
        long base = 0x123456789ABCDEF0L;
        long d1 = base ^ (1L << 5);
        long d2 = base ^ (1L << 10) ^ (1L << 27);
        long d3 = base ^ (1L << 2) ^ (1L << 19) ^ (1L << 55);
        long far = base ^ 0xFFFF0000FFFF0000L;

        List<CollectionSimilarityService.CollectionDocSnapshot> docs = new ArrayList<>();
        docs.add(new CollectionSimilarityService.CollectionDocSnapshot("f0", "base.md", "s0", "张三", base));
        docs.add(new CollectionSimilarityService.CollectionDocSnapshot("f1", "d1.md", "s1", "李四", d1));
        docs.add(new CollectionSimilarityService.CollectionDocSnapshot("f2", "d2.md", "s2", "王五", d2));
        docs.add(new CollectionSimilarityService.CollectionDocSnapshot("f3", "d3.md", "s3", "赵六", d3));
        docs.add(new CollectionSimilarityService.CollectionDocSnapshot("f4", "far.md", "s4", "孙七", far));

        List<CollectionSimilarityService.CandidatePair> bucketRecalled =
                CollectionSimilarityService.screenCandidatesBySimHash(docs, 3);
        List<CollectionSimilarityService.CandidatePair> bruteForce =
                CollectionSimilarityService.screenCandidatesBySimHash(docs, 4).stream()
                        .filter(p -> p.hammingDistance() <= 3)
                        .toList();

        assertEquals(bruteForce.size(), bucketRecalled.size());
        assertTrue(bucketRecalled.stream().noneMatch(p -> p.docA().fileId().equals("f4") || p.docB().fileId().equals("f4")));
    }
}
