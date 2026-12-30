package com.xddcodec.fs.file.rag.service;

import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsChildHit;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsParentChunk;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagHitVO;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * M5 加权倒数排名融合（Weighted RRF）+ 交叉特征重排（Cross-Feature Rerank）+ 父块归并回填组件。
 * <p>
 * 解决纯向量检索对错误码、配置键、专有缩写词不敏感的问题，同时保留子块精确页码用于 PDF.js 跳转，
 * 并以父块完整章节/Markdown 整表作为 LLM 上下文回填。
 */
@Component
public class HybridReranker {

    private static final Pattern ASCII_TERM_PATTERN = Pattern.compile("[a-z0-9_\\-\\.]{2,}");
    private static final Set<String> PDF_JUMPABLE_SUFFIXES = Set.of("pdf", "doc", "docx", "ppt", "pptx");

    public record SubQueryRecall(
            String subQuery,
            List<EsChildHit> bm25Hits,
            List<EsChildHit> knnHits
    ) {
    }

    public record RankedCandidate(
            EsChildHit child,
            double bm25Score,
            double vectorScore,
            double rrfScore,
            double rerankScore
    ) {
    }

    /**
     * 对多子查询的 BM25 与 kNN 双路召回列表执行加权 RRF 融合 + 轻量交叉特征重排，并按 parent_id 去重截取 Top-K。
     */
    public List<RankedCandidate> fuseAndRerank(
            String standaloneQuery,
            List<SubQueryRecall> recalls,
            double bm25Weight,
            double vectorWeight,
            int rrfK,
            int topK,
            boolean rerankEnabled
    ) {
        if (recalls == null || recalls.isEmpty()) {
            return List.of();
        }
        int safeK = Math.max(1, rrfK);
        Map<String, CandidateAccumulator> accMap = new LinkedHashMap<>();

        for (SubQueryRecall recall : recalls) {
            if (recall == null) {
                continue;
            }
            List<EsChildHit> bm25 = recall.bm25Hits() != null ? recall.bm25Hits() : List.of();
            for (int i = 0; i < bm25.size(); i++) {
                EsChildHit hit = bm25.get(i);
                CandidateAccumulator acc = accMap.computeIfAbsent(hit.chunkId(), id -> new CandidateAccumulator(hit));
                acc.mergeHit(hit);
                acc.maxBm25 = Math.max(acc.maxBm25, hit.score());
                acc.rrfScore += bm25Weight / (safeK + i + 1);
                acc.bm25HitSubQueries++;
            }

            List<EsChildHit> knn = recall.knnHits() != null ? recall.knnHits() : List.of();
            for (int i = 0; i < knn.size(); i++) {
                EsChildHit hit = knn.get(i);
                CandidateAccumulator acc = accMap.computeIfAbsent(hit.chunkId(), id -> new CandidateAccumulator(hit));
                acc.mergeHit(hit);
                acc.maxVector = Math.max(acc.maxVector, hit.score());
                acc.rrfScore += vectorWeight / (safeK + i + 1);
                acc.knnHitSubQueries++;
            }
        }

        if (accMap.isEmpty()) {
            return List.of();
        }

        // 归一化 RRF 基准分并叠加交叉特征重排分
        double maxRrf = accMap.values().stream().mapToDouble(a -> a.rrfScore).max().orElse(1.0d);
        if (maxRrf <= 1e-12) {
            maxRrf = 1.0d;
        }
        double maxBm25All = accMap.values().stream().mapToDouble(a -> a.maxBm25).max().orElse(1.0d);
        if (maxBm25All <= 1e-12) {
            maxBm25All = 1.0d;
        }

        QueryFeatures qFeatures = extractQueryFeatures(standaloneQuery);
        List<RankedCandidate> scored = new ArrayList<>(accMap.size());
        Map<String, RankedCandidate> scoredByChunkId = new LinkedHashMap<>(accMap.size());
        for (CandidateAccumulator acc : accMap.values()) {
            double normRrf = acc.rrfScore / maxRrf;
            double normBm25 = acc.maxBm25 > 0.0d ? (acc.maxBm25 / maxBm25All) : 0.0d;
            double finalScore;
            if (!rerankEnabled) {
                finalScore = acc.rrfScore;
            } else {
                double lexicalBoost = computeCrossFeatureScore(qFeatures, acc.hit);
                double dualAgreementBonus = (acc.bm25HitSubQueries > 0 && acc.knnHitSubQueries > 0) ? 0.12d : 0.0d;
                finalScore = 0.42d * normRrf + 0.24d * normBm25 + 0.22d * lexicalBoost + dualAgreementBonus;
            }
            RankedCandidate rc = new RankedCandidate(
                    acc.hit,
                    acc.maxBm25,
                    acc.maxVector,
                    acc.rrfScore,
                    finalScore
            );
            scored.add(rc);
            scoredByChunkId.put(acc.hit.chunkId(), rc);
        }

        scored.sort(Comparator.comparingDouble(RankedCandidate::rerankScore).reversed()
                .thenComparing(c -> c.child().chunkId()));

        int limit = Math.max(1, topK);
        Map<String, RankedCandidate> dedupByParent = new LinkedHashMap<>();

        // 多子查询对比/拆解模式：优先为每条子查询保留其最相关的不同文档代表，防止单文档多父块霸屏挤掉对比另一方
        if (rerankEnabled && recalls.size() > 1) {
            Set<String> coveredFileIds = new HashSet<>();
            for (SubQueryRecall recall : recalls) {
                if (recall == null) {
                    continue;
                }
                RankedCandidate bestForSub = pickBestForSubQuery(recall, scoredByChunkId, coveredFileIds);
                if (bestForSub != null) {
                    String pKey = parentKeyOf(bestForSub.child());
                    dedupByParent.putIfAbsent(pKey, bestForSub);
                    if (bestForSub.child().fileId() != null) {
                        coveredFileIds.add(bestForSub.child().fileId());
                    }
                    if (dedupByParent.size() >= limit) {
                        break;
                    }
                }
            }
        }

        // 其余槽位按全局重排分补齐（同 parent_id 去重）
        for (RankedCandidate candidate : scored) {
            if (dedupByParent.size() >= limit) {
                break;
            }
            dedupByParent.putIfAbsent(parentKeyOf(candidate.child()), candidate);
        }
        return new ArrayList<>(dedupByParent.values());
    }

    private static RankedCandidate pickBestForSubQuery(
            SubQueryRecall recall,
            Map<String, RankedCandidate> scoredByChunkId,
            Set<String> alreadyCoveredFiles
    ) {
        List<EsChildHit> orderedPool = new ArrayList<>();
        if (recall.bm25Hits() != null) {
            orderedPool.addAll(recall.bm25Hits());
        }
        if (recall.knnHits() != null) {
            orderedPool.addAll(recall.knnHits());
        }
        RankedCandidate fallback = null;
        for (EsChildHit hit : orderedPool) {
            RankedCandidate rc = scoredByChunkId.get(hit.chunkId());
            if (rc == null) {
                continue;
            }
            if (fallback == null) {
                fallback = rc;
            }
            if (hit.fileId() != null && !alreadyCoveredFiles.contains(hit.fileId())) {
                return rc;
            }
        }
        return fallback;
    }

    private static String parentKeyOf(EsChildHit child) {
        String parentKey = child.parentId();
        return (parentKey == null || parentKey.isBlank()) ? child.chunkId() : parentKey;
    }

    /**
     * 将重排后的子块候选与 ES 批量拉回的父块组装为对外返回的 RagHitVO（保留精确页码与完整父块上下文）。
     */
    public List<RagHitVO> assembleWithParents(
            List<RankedCandidate> ranked,
            Map<String, EsParentChunk> parentMap
    ) {
        if (ranked == null || ranked.isEmpty()) {
            return List.of();
        }
        List<RagHitVO> hits = new ArrayList<>(ranked.size());
        for (RankedCandidate candidate : ranked) {
            EsChildHit child = candidate.child();
            EsParentChunk parent = parentMap != null ? parentMap.get(child.parentId()) : null;
            String parentContent = (parent != null && parent.content() != null && !parent.content().isBlank())
                    ? parent.content()
                    : child.content();
            int pageNo = Math.max(1, child.pageNo());
            int pageStart = parent != null && parent.pageStart() > 0 ? parent.pageStart() : pageNo;
            int pageEnd = parent != null && parent.pageEnd() >= pageStart ? parent.pageEnd() : pageNo;
            boolean hasTable = parent != null && parent.hasTable();
            String sectionTitle = (child.sectionTitle() != null && !child.sectionTitle().isBlank())
                    ? child.sectionTitle()
                    : (parent != null ? parent.sectionTitle() : "");
            String snippet = (child.highlight() != null && !child.highlight().isBlank())
                    ? child.highlight()
                    : truncateSnippet(child.content(), 240);
            String suffix = child.suffix() == null ? "" : child.suffix().toLowerCase(Locale.ROOT);
            boolean canPdfJump = PDF_JUMPABLE_SUFFIXES.contains(suffix);

            hits.add(new RagHitVO(
                    child.chunkId(),
                    child.parentId(),
                    child.fileId(),
                    child.fileName(),
                    suffix,
                    child.treePath(),
                    sectionTitle,
                    pageNo,
                    pageStart,
                    pageEnd,
                    hasTable,
                    snippet,
                    parentContent,
                    round4(candidate.rerankScore()),
                    round4(candidate.bm25Score()),
                    round4(candidate.vectorScore()),
                    round4(candidate.rrfScore()),
                    canPdfJump
            ));
        }
        return hits;
    }

    private static double computeCrossFeatureScore(QueryFeatures q, EsChildHit hit) {
        if (q.asciiTerms.isEmpty() && q.hanBigrams.isEmpty()) {
            return 0.0d;
        }
        String contentLower = hit.content() == null ? "" : hit.content().toLowerCase(Locale.ROOT);
        String titleLower = ((hit.sectionTitle() == null ? "" : hit.sectionTitle()) + " "
                + (hit.fileName() == null ? "" : hit.fileName())).toLowerCase(Locale.ROOT);

        double asciiScore = 0.0d;
        if (!q.asciiTerms.isEmpty()) {
            int matchedContent = 0;
            int matchedTitle = 0;
            for (String term : q.asciiTerms) {
                if (contentLower.contains(term)) {
                    matchedContent++;
                }
                if (titleLower.contains(term)) {
                    matchedTitle++;
                }
            }
            asciiScore = 0.70d * ((double) matchedContent / q.asciiTerms.size())
                    + 0.30d * ((double) matchedTitle / q.asciiTerms.size());
        }

        double hanScore = 0.0d;
        if (!q.hanBigrams.isEmpty()) {
            int matchedContent = 0;
            int matchedTitle = 0;
            for (String bg : q.hanBigrams) {
                if (contentLower.contains(bg)) {
                    matchedContent++;
                }
                if (titleLower.contains(bg)) {
                    matchedTitle++;
                }
            }
            hanScore = 0.75d * ((double) matchedContent / q.hanBigrams.size())
                    + 0.25d * ((double) matchedTitle / q.hanBigrams.size());
        }

        if (!q.asciiTerms.isEmpty() && !q.hanBigrams.isEmpty()) {
            // 技术文档中精确英文标识/错误码/参数名区分度更高，赋予 0.6 权重
            return 0.60d * asciiScore + 0.40d * hanScore;
        }
        return !q.asciiTerms.isEmpty() ? asciiScore : hanScore;
    }

    private static QueryFeatures extractQueryFeatures(String query) {
        Set<String> asciiTerms = new HashSet<>();
        Set<String> hanBigrams = new HashSet<>();
        if (query == null || query.isBlank()) {
            return new QueryFeatures(asciiTerms, hanBigrams);
        }
        String lower = query.toLowerCase(Locale.ROOT);
        Matcher m = ASCII_TERM_PATTERN.matcher(lower);
        while (m.find()) {
            String t = m.group();
            if (t.length() >= 2) {
                asciiTerms.add(t);
            }
        }
        StringBuilder hanRun = new StringBuilder();
        for (int i = 0; i < lower.length(); i++) {
            char ch = lower.charAt(i);
            if (Character.UnicodeScript.of(ch) == Character.UnicodeScript.HAN) {
                hanRun.append(ch);
            } else {
                flushBigrams(hanRun, hanBigrams);
            }
        }
        flushBigrams(hanRun, hanBigrams);
        return new QueryFeatures(asciiTerms, hanBigrams);
    }

    private static void flushBigrams(StringBuilder hanRun, Set<String> out) {
        if (hanRun.length() < 2) {
            hanRun.setLength(0);
            return;
        }
        String s = hanRun.toString();
        hanRun.setLength(0);
        for (int i = 0; i < s.length() - 1; i++) {
            out.add(s.substring(i, i + 2));
        }
    }

    private static String truncateSnippet(String content, int maxLen) {
        if (content == null) {
            return "";
        }
        String clean = content.replaceAll("\\s+", " ").trim();
        return clean.length() <= maxLen ? clean : clean.substring(0, maxLen) + "...";
    }

    private static double round4(double val) {
        return Math.round(val * 10000.0d) / 10000.0d;
    }

    private record QueryFeatures(Set<String> asciiTerms, Set<String> hanBigrams) {
    }

    private static final class CandidateAccumulator {
        EsChildHit hit;
        double maxBm25;
        double maxVector;
        double rrfScore;
        int bm25HitSubQueries;
        int knnHitSubQueries;

        CandidateAccumulator(EsChildHit initial) {
            this.hit = initial;
        }

        void mergeHit(EsChildHit incoming) {
            if ((this.hit.highlight() == null || this.hit.highlight().isBlank())
                    && incoming.highlight() != null && !incoming.highlight().isBlank()) {
                this.hit = new EsChildHit(
                        this.hit.chunkId(),
                        this.hit.parentId(),
                        this.hit.fileId(),
                        this.hit.workspaceId(),
                        this.hit.treePath(),
                        this.hit.fileName(),
                        this.hit.suffix(),
                        this.hit.sectionTitle(),
                        this.hit.pageNo(),
                        this.hit.chunkIndex(),
                        this.hit.contentMd5(),
                        this.hit.content(),
                        incoming.highlight(),
                        Math.max(this.hit.score(), incoming.score()),
                        this.hit.embedding() != null ? this.hit.embedding() : incoming.embedding(),
                        this.hit.sortValues() != null ? this.hit.sortValues() : incoming.sortValues()
                );
            }
        }
    }
}
