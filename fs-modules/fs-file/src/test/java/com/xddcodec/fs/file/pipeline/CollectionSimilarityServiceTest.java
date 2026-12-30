package com.xddcodec.fs.file.pipeline;

import com.xddcodec.fs.file.pipeline.ai.DualModeTextEmbeddingService;
import com.xddcodec.fs.file.pipeline.dedup.CollectionSimilarityService;
import com.xddcodec.fs.file.pipeline.dedup.SimHash64Calculator;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CollectionSimilarityServiceTest {

    @Test
    void twoTierSimHashAndParagraphVectorFunnelFiltersOver95PercentAndPinpointsPlagiarism() {
        List<CollectionSimilarityService.CollectionDocSnapshot> docs = new ArrayList<>();
        Map<String, List<CollectionSimilarityService.ParagraphVector>> vectorStore = new HashMap<>();

        // 5 组真实雷同对（共 10 份文档，每对为原文 vs 轻微改写）
        String[] sharedTopics = {
                "分布式一致性协议与基于本地事务发件箱的异步事件可靠投递机制设计，采用行锁跳过扫描避免多实例重复投递并实现指数退避死信隔离。",
                "高并发大文件分片断点续传引擎基于布隆过滤器前置拦截无效秒传请求，使用位图和原子脚本在单次往返内实现分片去重与唯一合并触发。",
                "多租户工作空间存储容量与流式大模型令牌双配额账务中心采用预占冻结实扣退差三阶段状态机，彻底消除高并发争抢导致的超额扣费漏洞。",
                "热点外链分享二级缓存架构融合本地缓存与集中式缓存，借助单飞请求合并与版本号校验防旧数据回填，并通过消息广播实现多节点秒级失效。",
                "企业级敏感信息防泄漏护栏通过自动机前缀匹配与香农信息熵粗筛疑似生产密钥，再结合上下文消歧模型精准区分真实凭据与文档示例占位符。"
        };
        for (int g = 0; g < 5; g++) {
            String baseP1 = "实验报告第一部分概述：" + sharedTopics[g] + " 系统吞吐提升显著且满足高并发 SLA 稳定性要求，同时完成了全链路监控与压测归档。";
            String baseP2 = "实验压测结果分析章节：在百并发持续压力测试下端到端延迟大幅降低，全链路零死锁、零数据丢失、零超扣，充分验证了第" + (g + 1) + "组核心技术架构方案的可行性。";
            String baseP3 = "容错边界与运维治理总结：针对网络瞬时抖动、节点重启及下游服务不可达等故障模式，设计了幂等状态表、指数退避重试与死信隔离通道，支持一键安全重放。";
            String textA = baseP1 + "\n\n" + baseP2 + "\n\n" + baseP3;
            String textB = baseP1.replace("实验报告第一部分概述", "课程设计摘要说明") + "\n\n" + baseP2 + "\n\n" + baseP3;

            String idA = "plag-" + g + "-a";
            String idB = "plag-" + g + "-b";
            docs.add(new CollectionSimilarityService.CollectionDocSnapshot(
                    idA, "作业" + g + "-甲.pdf", "sub-" + g + "a", "学生甲" + g, SimHash64Calculator.compute(textA)));
            docs.add(new CollectionSimilarityService.CollectionDocSnapshot(
                    idB, "作业" + g + "-乙.pdf", "sub-" + g + "b", "学生乙" + g, SimHash64Calculator.compute(textB)));

            vectorStore.put(idA, List.of(
                    new CollectionSimilarityService.ParagraphVector(idA + "_c0", "一、架构设计", 1, baseP1, DualModeTextEmbeddingService.embedLocally(baseP1, 256)),
                    new CollectionSimilarityService.ParagraphVector(idA + "_c1", "二、压测分析", 2, baseP2, DualModeTextEmbeddingService.embedLocally(baseP2, 256)),
                    new CollectionSimilarityService.ParagraphVector(idA + "_c2", "三、容错治理", 3, baseP3, DualModeTextEmbeddingService.embedLocally(baseP3, 256))
            ));
            vectorStore.put(idB, List.of(
                    new CollectionSimilarityService.ParagraphVector(idB + "_c0", "摘要", 1, baseP1.replace("实验报告第一部分概述", "课程设计摘要说明"), DualModeTextEmbeddingService.embedLocally(baseP1.replace("实验报告第一部分概述", "课程设计摘要说明"), 256)),
                    new CollectionSimilarityService.ParagraphVector(idB + "_c1", "结论", 2, baseP2, DualModeTextEmbeddingService.embedLocally(baseP2, 256)),
                    new CollectionSimilarityService.ParagraphVector(idB + "_c2", "治理", 3, baseP3, DualModeTextEmbeddingService.embedLocally(baseP3, 256))
            ));
        }

        // 90 份各自独立主题与语境的报告（总计 100 份文档 = 4950 文档对）
        String[] topics = {
                "海洋浮标气象温盐深剖面观测与潮汐谐波预报", "城市地铁全自动运行联锁信号与防撞安全制动",
                "固态锂金属电池枝晶抑制与隔膜界面离子导通", "东北黑土区大豆长势多光谱无人机遥感反演",
                "大飞机碳纤维复合材料机翼疲劳裂纹声发射检测", "三甲医院肺结节三维CT影像分割辅助筛查",
                "生鲜冷链跨省干线蓄冷相变材料保温箱调度", "商周青铜礼器氯离子有害锈电化学脱盐保护",
                "深水自动化码头双小车岸桥与无人集卡协同", "漂浮式海上风电机组超长叶片气动弹性颤振",
                "青藏高原多年冻土路基热棒降温与沉降监测", "半导体极紫外光刻胶显影轮廓纳米级缺陷检测",
                "特高压直流输电换流阀晶闸管散热水冷运维", "低轨宽带卫星星座星间激光链路动态路由",
                "工业机器人六维力传感器标定与柔顺装配控制"
        };
        String[] angles = {
                "采用有限元瞬态热力耦合仿真验证结构裕度与边界载荷", "引入扩展卡尔曼滤波融合多源惯导数据抑制随机漂移",
                "基于遗传模拟退火混合启发式求解大规模组合排班约束", "借助拉曼荧光光谱定量表征微观晶格应力分布规律",
                "设计拟蒙特卡洛重要抽样加速极端小概率风险评估收敛", "利用动态贝叶斯因果图剖析多变量耦合故障传播路径"
        };
        for (int i = 0; i < 90; i++) {
            String t = topics[i % topics.length];
            String a = angles[(i / topics.length) % angles.length];
            String uniqueText = t + "。具体实施路线方面，" + a + "。附注样本特征标识码"
                    + Integer.toString(100000 + i * 7919, 36) + "与校验批次"
                    + Integer.toString(500000 + i * 104729, 36) + "，记录独立工况参数" + (i * 31 + 7) + "项。";
            String fid = "uniq-" + i;
            docs.add(new CollectionSimilarityService.CollectionDocSnapshot(
                    fid, "独立报告-" + i + ".pdf", "sub-u" + i, "独立作者" + i, SimHash64Calculator.compute(uniqueText)));
            vectorStore.put(fid, List.of(
                    new CollectionSimilarityService.ParagraphVector(fid + "_c0", "正文", 1, uniqueText, DualModeTextEmbeddingService.embedLocally(uniqueText, 256))
            ));
        }

        long totalPairs = (100L * 99L) / 2L;
        List<CollectionSimilarityService.CandidatePair> candidates =
                CollectionSimilarityService.screenCandidatesBySimHash(docs, 6);
        double filteredRatio = (double) (totalPairs - candidates.size()) / totalPairs;

        assertTrue(filteredRatio >= 0.95d, "SimHash should filter >= 95% of unrelated pairs, got " + filteredRatio);

        DocVaultGovernanceProperties.PipelineGovernance gov = DocVaultGovernanceProperties.PipelineGovernance.defaults();
        int highRiskConfirmed = 0;
        for (CollectionSimilarityService.CandidatePair pair : candidates) {
            CollectionSimilarityService.PairEvaluation eval = CollectionSimilarityService.evaluateParagraphPair(
                    vectorStore.get(pair.docA().fileId()),
                    vectorStore.get(pair.docB().fileId()),
                    gov
            );
            if ("HIGH".equals(eval.riskLevel())) {
                highRiskConfirmed++;
                assertFalse(eval.matchedSegments().isEmpty());
                assertTrue(eval.maxCosine() >= 0.84d);
            }
        }
        assertEquals(5, highRiskConfirmed, "All 5 planted near-duplicate pairs must be recalled and confirmed HIGH risk");
    }
}
