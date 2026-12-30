package com.xddcodec.fs.file.pipeline.parser;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 父子结构化分块引擎（Parent-Child Chunking）。
 * <p>
 * 设计要点：
 * <ul>
 *     <li><b>父块（Parent Chunk，默认 1200 tokens）</b>：按章节标题聚集，完整 Markdown 表格与围栏代码块作为原子块整块保护，绝不腰斩；</li>
 *     <li><b>子块（Child Chunk，默认 200 tokens，重叠 30 tokens）</b>：在父块内部按自然句/行切分，自动附带章节标题前缀并继承精确 1-based {@code pageNo} 与 {@code parentId}。</li>
 * </ul>
 */
@Component
public class ParentChildChunker {

    private static final Pattern SENTENCE_SPLIT_PATTERN = Pattern.compile("(?<=[。！？.!?;；\\n])");
    private static final Pattern ASCII_WORD_PATTERN = Pattern.compile("[A-Za-z0-9_./:-]+");

    public ChunkingResult chunk(
            ParsedDocument document,
            ChunkContext ctx,
            int parentMaxTokens,
            int childTargetTokens,
            int childOverlapTokens
    ) {
        if (document == null || !document.supported() || document.blocks().isEmpty()) {
            return new ChunkingResult(List.of(), List.of());
        }
        int safeParentMax = Math.max(200, parentMaxTokens);
        int safeChildTarget = Math.max(50, Math.min(childTargetTokens, safeParentMax));
        int safeOverlap = Math.max(0, Math.min(childOverlapTokens, safeChildTarget / 2));

        List<ParentGroup> parentGroups = buildParentGroups(document.blocks(), safeParentMax);
        List<ParentChunk> parentChunks = new ArrayList<>(parentGroups.size());
        List<ChildChunk> childChunks = new ArrayList<>();
        int globalChildIndex = 0;

        for (int pIdx = 0; pIdx < parentGroups.size(); pIdx++) {
            ParentGroup group = parentGroups.get(pIdx);
            String parentId = ctx.fileId() + "_p" + pIdx;
            String parentText = group.renderContent();
            int parentTokens = estimateTokens(parentText);

            ParentChunk parent = new ParentChunk(
                    parentId,
                    ctx.fileId(),
                    ctx.workspaceId(),
                    ctx.treePath(),
                    ctx.isDeleted(),
                    ctx.fileName(),
                    group.sectionTitle,
                    group.pageStart,
                    group.pageEnd,
                    group.hasTable,
                    parentTokens,
                    parentText
            );
            parentChunks.add(parent);

            for (ParsedBlock block : group.blocks) {
                List<String> slices = sliceBlockToChildren(block, safeChildTarget, safeOverlap);
                for (String slice : slices) {
                    String enriched = enrichWithSection(block.sectionTitle(), slice);
                    String chunkId = parentId + "_c" + globalChildIndex;
                    childChunks.add(new ChildChunk(
                            chunkId,
                            parentId,
                            ctx.fileId(),
                            ctx.workspaceId(),
                            ctx.collectionId(),
                            ctx.submissionId(),
                            ctx.treePath(),
                            ctx.isDeleted(),
                            ctx.fileName(),
                            ctx.suffix(),
                            block.sectionTitle(),
                            block.pageNo(),
                            globalChildIndex,
                            estimateTokens(enriched),
                            ctx.contentMd5(),
                            enriched,
                            null
                    ));
                    globalChildIndex++;
                }
            }
        }
        return new ChunkingResult(List.copyOf(parentChunks), List.copyOf(childChunks));
    }

    private List<ParentGroup> buildParentGroups(List<ParsedBlock> blocks, int parentMaxTokens) {
        List<ParentGroup> groups = new ArrayList<>();
        ParentGroup current = null;

        for (ParsedBlock block : blocks) {
            int blockTokens = estimateTokens(block.content());
            if (current == null) {
                current = new ParentGroup(block.sectionTitle(), block.pageNo());
                current.add(block, blockTokens);
                continue;
            }
            boolean sameSection = current.sectionTitle.equals(block.sectionTitle());
            boolean fits = current.tokens + blockTokens <= parentMaxTokens;
            if (sameSection && fits) {
                current.add(block, blockTokens);
            } else {
                groups.add(current);
                current = new ParentGroup(block.sectionTitle(), block.pageNo());
                current.add(block, blockTokens);
            }
        }
        if (current != null && !current.blocks.isEmpty()) {
            groups.add(current);
        }
        return groups;
    }

    private List<String> sliceBlockToChildren(ParsedBlock block, int targetTokens, int overlapTokens) {
        String text = block.content() == null ? "" : block.content().trim();
        if (text.isEmpty()) {
            return List.of();
        }
        int totalTokens = estimateTokens(text);
        // 完整表格或短代码块尽可能整体保留在子块中（仅超长表格按行切分且每片携带表头）
        if (block.blockType() == ParsedBlock.BlockType.TABLE) {
            if (totalTokens <= targetTokens * 2) {
                return List.of(text);
            }
            return sliceMarkdownTableWithHeader(text, targetTokens);
        }
        if (block.atomic() && totalTokens <= targetTokens * 2) {
            return List.of(text);
        }
        if (totalTokens <= targetTokens) {
            return List.of(text);
        }

        String[] rawSentences = SENTENCE_SPLIT_PATTERN.split(text);
        List<String> units = new ArrayList<>();
        for (String s : rawSentences) {
            String trimmed = s.trim();
            if (!trimmed.isEmpty()) {
                if (estimateTokens(trimmed) > targetTokens) {
                    units.addAll(hardSplitLongUnit(trimmed, targetTokens));
                } else {
                    units.add(trimmed);
                }
            }
        }
        if (units.isEmpty()) {
            return List.of(text);
        }

        List<String> chunks = new ArrayList<>();
        int idx = 0;
        while (idx < units.size()) {
            StringBuilder buf = new StringBuilder();
            int accTokens = 0;
            int startIdx = idx;
            while (idx < units.size()) {
                String u = units.get(idx);
                int ut = estimateTokens(u);
                if (buf.length() > 0 && accTokens + ut > targetTokens) {
                    break;
                }
                if (buf.length() > 0) {
                    buf.append(' ');
                }
                buf.append(u);
                accTokens += ut;
                idx++;
            }
            chunks.add(buf.toString().trim());
            if (idx >= units.size()) {
                break;
            }
            // 回退重叠窗口，确保相邻子块保留语义衔接
            if (overlapTokens > 0) {
                int backTokens = 0;
                int backIdx = idx - 1;
                while (backIdx > startIdx && backTokens < overlapTokens) {
                    backTokens += estimateTokens(units.get(backIdx));
                    backIdx--;
                }
                idx = Math.max(startIdx + 1, backIdx + 1);
            }
        }
        return chunks;
    }

    private List<String> sliceMarkdownTableWithHeader(String tableText, int targetTokens) {
        String[] lines = tableText.split("\n");
        if (lines.length <= 3) {
            return List.of(tableText);
        }
        String headerPrefix = lines[0] + "\n" + lines[1];
        int headerTokens = estimateTokens(headerPrefix);
        List<String> slices = new ArrayList<>();
        StringBuilder current = new StringBuilder(headerPrefix);
        int currentTokens = headerTokens;

        for (int i = 2; i < lines.length; i++) {
            int rowTokens = estimateTokens(lines[i]);
            if (currentTokens > headerTokens && currentTokens + rowTokens > targetTokens * 2) {
                slices.add(current.toString());
                current = new StringBuilder(headerPrefix);
                currentTokens = headerTokens;
            }
            current.append('\n').append(lines[i]);
            currentTokens += rowTokens;
        }
        if (current.length() > headerPrefix.length()) {
            slices.add(current.toString());
        }
        return slices.isEmpty() ? List.of(tableText) : slices;
    }

    private List<String> hardSplitLongUnit(String text, int targetTokens) {
        List<String> out = new ArrayList<>();
        int approxChars = Math.max(80, targetTokens * 2);
        for (int start = 0; start < text.length(); start += approxChars) {
            out.add(text.substring(start, Math.min(text.length(), start + approxChars)));
        }
        return out;
    }

    private static String enrichWithSection(String sectionTitle, String body) {
        if (sectionTitle == null || sectionTitle.isBlank()) {
            return body;
        }
        if (body.startsWith("[" + sectionTitle + "]")) {
            return body;
        }
        return "[" + sectionTitle + "]\n" + body;
    }

    /**
     * 中英混合快速 Token 估算器：CJK 字符按 1 token，ASCII 连续词元按约 1.3 token 估算。
     */
    public static int estimateTokens(String text) {
        if (text == null || text.isBlank()) {
            return 0;
        }
        int cjkCount = 0;
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (Character.UnicodeScript.of(ch) == Character.UnicodeScript.HAN) {
                cjkCount++;
            }
        }
        int wordCount = 0;
        Matcher m = ASCII_WORD_PATTERN.matcher(text);
        while (m.find()) {
            wordCount++;
        }
        return Math.max(1, cjkCount + (int) Math.ceil(wordCount * 1.3d));
    }

    private static final class ParentGroup {
        final String sectionTitle;
        int pageStart;
        int pageEnd;
        boolean hasTable;
        int tokens;
        final List<ParsedBlock> blocks = new ArrayList<>();

        ParentGroup(String sectionTitle, int startPage) {
            this.sectionTitle = (sectionTitle == null || sectionTitle.isBlank()) ? "正文" : sectionTitle;
            this.pageStart = startPage;
            this.pageEnd = startPage;
        }

        void add(ParsedBlock block, int blockTokens) {
            blocks.add(block);
            pageStart = Math.min(pageStart, block.pageNo());
            pageEnd = Math.max(pageEnd, block.pageNo());
            if (block.blockType() == ParsedBlock.BlockType.TABLE) {
                hasTable = true;
            }
            tokens += blockTokens;
        }

        String renderContent() {
            StringBuilder sb = new StringBuilder();
            sb.append("## ").append(sectionTitle).append("\n\n");
            for (int i = 0; i < blocks.size(); i++) {
                if (i > 0) {
                    sb.append("\n\n");
                }
                sb.append(blocks.get(i).content());
            }
            return sb.toString().trim();
        }
    }

    public record ChunkContext(
            String fileId,
            String workspaceId,
            String treePath,
            boolean isDeleted,
            String fileName,
            String suffix,
            String contentMd5,
            String collectionId,
            String submissionId
    ) {
    }

    public record ChunkingResult(
            List<ParentChunk> parentChunks,
            List<ChildChunk> childChunks
    ) {
    }
}
