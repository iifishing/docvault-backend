package com.xddcodec.fs.file.pipeline;

import com.xddcodec.fs.file.pipeline.parser.ChildChunk;
import com.xddcodec.fs.file.pipeline.parser.MultiFormatDocumentParser;
import com.xddcodec.fs.file.pipeline.parser.ParentChildChunker;
import com.xddcodec.fs.file.pipeline.parser.ParentChunk;
import com.xddcodec.fs.file.pipeline.parser.ParsedDocument;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ParentChildChunkerTest {

    private final MultiFormatDocumentParser parser = new MultiFormatDocumentParser();
    private final ParentChildChunker chunker = new ParentChildChunker();

    @Test
    void pdfExtractionPreservesExactOneBasedPageNumbersInChildChunks() throws Exception {
        byte[] pdfBytes;
        try (PDDocument doc = new PDDocument(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            PDType1Font font = new PDType1Font(Standard14Fonts.FontName.HELVETICA);
            for (int p = 1; p <= 3; p++) {
                PDPage page = new PDPage();
                doc.addPage(page);
                try (PDPageContentStream cs = new PDPageContentStream(doc, page)) {
                    cs.beginText();
                    cs.setFont(font, 12);
                    cs.newLineAtOffset(50, 700);
                    cs.showText("Chapter " + p + " Architecture Notes for Page " + p + " with Kafka Outbox.");
                    cs.endText();
                }
            }
            doc.save(out);
            pdfBytes = out.toByteArray();
        }

        ParsedDocument parsed = parser.parse("design.pdf", "pdf", pdfBytes);
        assertTrue(parsed.supported());
        assertEquals(3, parsed.pageCount());

        ParentChildChunker.ChunkContext ctx = new ParentChildChunker.ChunkContext(
                "f-pdf-1", "ws-1", "/root/f-pdf-1/", false, "design.pdf", "pdf", "md5-1", null, null
        );
        ParentChildChunker.ChunkingResult result = chunker.chunk(parsed, ctx, 1200, 200, 30);

        assertFalse(result.parentChunks().isEmpty());
        List<Integer> pages = result.childChunks().stream().map(ChildChunk::pageNo).distinct().sorted().toList();
        assertEquals(List.of(1, 2, 3), pages);
        assertTrue(result.childChunks().stream().allMatch(c -> c.treePath().equals("/root/f-pdf-1/")));
    }

    @Test
    void docxAndMarkdownTablesStayIntactInsideParentAndChildChunks() throws Exception {
        byte[] docxBytes;
        try (XWPFDocument doc = new XWPFDocument(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            XWPFParagraph h1 = doc.createParagraph();
            h1.setStyle("Heading1");
            h1.createRun().setText("1. Performance Benchmark Summary");

            XWPFParagraph intro = doc.createParagraph();
            intro.createRun().setText("This section summarizes QPS and latency measurements across storage layers.");

            XWPFTable table = doc.createTable(3, 3);
            table.getRow(0).getCell(0).setText("Scenario");
            table.getRow(0).getCell(1).setText("P99 Latency");
            table.getRow(0).getCell(2).setText("QPS");
            table.getRow(1).getCell(0).setText("Before Cache");
            table.getRow(1).getCell(1).setText("45.2ms");
            table.getRow(1).getCell(2).setText("310");
            table.getRow(2).getCell(0).setText("After Two-Tier Cache");
            table.getRow(2).getCell(1).setText("19.8ms");
            table.getRow(2).getCell(2).setText("2480");

            doc.write(out);
            docxBytes = out.toByteArray();
        }

        ParsedDocument parsed = parser.parse("bench.docx", "docx", docxBytes);
        assertTrue(parsed.supported());
        assertTrue(parsed.fullText().contains("| Scenario | P99 Latency | QPS |"));

        ParentChildChunker.ChunkContext ctx = new ParentChildChunker.ChunkContext(
                "f-docx-1", "ws-1", "/root/f-docx-1/", false, "bench.docx", "docx", "md5-2", "col-1", "sub-1"
        );
        ParentChildChunker.ChunkingResult result = chunker.chunk(parsed, ctx, 1200, 200, 30);

        assertEquals(1, result.parentChunks().size());
        ParentChunk parent = result.parentChunks().getFirst();
        assertTrue(parent.hasTable());
        assertTrue(parent.content().contains("Before Cache") && parent.content().contains("After Two-Tier Cache"));

        boolean tableIntactInOneChild = result.childChunks().stream()
                .anyMatch(c -> c.content().contains("| Scenario | P99 Latency | QPS |")
                        && c.content().contains("Before Cache")
                        && c.content().contains("After Two-Tier Cache"));
        assertTrue(tableIntactInOneChild, "Markdown table should not be split mid-row when within atomic threshold");
    }

    @Test
    void longNarrativeSplitsIntoOverlappingChildChunksUnderTargetTokenBudget() {
        StringBuilder md = new StringBuilder("# 分布式消息可靠性设计\n\n");
        for (int i = 1; i <= 25; i++) {
            md.append("第").append(i).append("条架构规范指出本地事务发件箱与消息队列必须结合唯一事件编号实现严格幂等消费并防止重复投递导致状态错乱。");
        }
        ParsedDocument parsed = parser.parseMarkdownOrText("arch.md", "md", md.toString());
        ParentChildChunker.ChunkContext ctx = new ParentChildChunker.ChunkContext(
                "f-md-1", "ws-1", "/root/f-md-1/", false, "arch.md", "md", "md5-3", null, null
        );
        ParentChildChunker.ChunkingResult result = chunker.chunk(parsed, ctx, 1200, 180, 30);

        assertTrue(result.childChunks().size() >= 3, "Long narrative should produce multiple child chunks");
        assertTrue(result.childChunks().stream().allMatch(c -> c.parentId().startsWith("f-md-1_p")));
        assertTrue(result.childChunks().stream().allMatch(c -> c.sectionTitle().contains("分布式消息可靠性设计")));
    }
}
