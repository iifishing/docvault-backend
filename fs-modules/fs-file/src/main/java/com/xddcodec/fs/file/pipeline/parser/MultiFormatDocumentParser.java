package com.xddcodec.fs.file.pipeline.parser;

import lombok.extern.slf4j.Slf4j;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.DataFormatter;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.apache.poi.xwpf.usermodel.IBodyElement;
import org.apache.poi.xwpf.usermodel.XWPFDocument;
import org.apache.poi.xwpf.usermodel.XWPFParagraph;
import org.apache.poi.xwpf.usermodel.XWPFTable;
import org.apache.poi.xwpf.usermodel.XWPFTableCell;
import org.apache.poi.xwpf.usermodel.XWPFTableRow;
import org.springframework.stereotype.Component;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 多格式差异化文档结构解析器（PDF / DOCX / XLSX / Markdown / 代码 / 纯文本）。
 * <p>
 * 核心保真能力：
 * <ul>
 *     <li>PDF：按页调用 PDFBox {@link PDFTextStripper}，精确保留 1-based {@code pageNo}；</li>
 *     <li>DOCX：按正文流顺序提取标题层级与段落，将 {@link XWPFTable} 完整转为 Markdown 表格并标记原子块；</li>
 *     <li>XLSX：按工作表（Sheet）转为 Markdown 表格，超大表分片时自动补齐表头行；</li>
 *     <li>Markdown/代码/文本：识别 {@code #} 标题、围栏代码块与 Markdown 表格，防止分块硬切破坏语义。</li>
 * </ul>
 */
@Slf4j
@Component
public class MultiFormatDocumentParser {

    private static final int MAX_SHEET_ROWS_PER_BLOCK = 40;
    private static final int MAX_PARSE_BYTES = 20 * 1024 * 1024;

    private static final Set<String> TEXT_AND_CODE_EXTENSIONS = Set.of(
            "md", "markdown", "txt", "csv", "tsv", "log", "json", "yaml", "yml", "xml",
            "properties", "ini", "conf", "sql", "java", "kt", "py", "js", "ts", "tsx", "jsx",
            "go", "rs", "c", "cpp", "h", "hpp", "sh", "ps1", "html", "css", "scss", "vue"
    );

    private static final Set<String> BINARY_SKIP_EXTENSIONS = Set.of(
            "jpg", "jpeg", "png", "gif", "webp", "bmp", "ico", "svg", "tif", "tiff",
            "mp4", "mkv", "avi", "mov", "wmv", "flv", "webm",
            "mp3", "wav", "flac", "aac", "ogg", "m4a",
            "zip", "rar", "7z", "tar", "gz", "bz2", "xz",
            "exe", "dll", "so", "dylib", "class", "jar", "war", "bin", "iso", "dmg", "woff", "woff2", "ttf"
    );

    private static final Pattern MD_HEADING_PATTERN = Pattern.compile("^(#{1,6})\\s+(.+?)\\s*#*$");
    private static final Pattern CN_HEADING_PATTERN = Pattern.compile(
            "^(?:第[一二三四五六七八九十百0-9]+[章节部分篇]|[一二三四五六七八九十]+、|\\d+(?:\\.\\d+){0,2}[\\s、.])\\s*.{1,60}$"
    );

    public boolean isSupportedExtension(String suffix) {
        String ext = normalizeExt(suffix);
        if (ext.isEmpty()) {
            return false;
        }
        if (BINARY_SKIP_EXTENSIONS.contains(ext)) {
            return false;
        }
        return "pdf".equals(ext) || "docx".equals(ext) || "xlsx".equals(ext) || TEXT_AND_CODE_EXTENSIONS.contains(ext);
    }

    public ParsedDocument parse(String fileName, String suffix, byte[] rawBytes) throws IOException {
        String ext = normalizeExt(suffix);
        if (ext.isEmpty() && fileName != null && fileName.contains(".")) {
            ext = normalizeExt(fileName.substring(fileName.lastIndexOf('.') + 1));
        }
        if (BINARY_SKIP_EXTENSIONS.contains(ext) || rawBytes == null || rawBytes.length == 0) {
            return ParsedDocument.skipped(ext);
        }
        if (rawBytes.length > MAX_PARSE_BYTES) {
            log.warn("[MultiFormatParser] File {} exceeds max parse bytes ({}), skipping.", fileName, rawBytes.length);
            return ParsedDocument.skipped(ext);
        }

        return switch (ext) {
            case "pdf" -> parsePdf(fileName, rawBytes);
            case "docx" -> parseDocx(fileName, rawBytes);
            case "xlsx" -> parseXlsx(fileName, rawBytes);
            default -> {
                if (TEXT_AND_CODE_EXTENSIONS.contains(ext) || !looksBinary(rawBytes)) {
                    yield parseMarkdownOrText(fileName, ext, new String(rawBytes, StandardCharsets.UTF_8));
                }
                yield ParsedDocument.skipped(ext);
            }
        };
    }

    private ParsedDocument parsePdf(String fileName, byte[] rawBytes) throws IOException {
        List<ParsedBlock> blocks = new ArrayList<>();
        Set<String> headings = new LinkedHashSet<>();
        StringBuilder fullText = new StringBuilder();
        String currentSection = stripExt(fileName);

        try (PDDocument doc = Loader.loadPDF(rawBytes)) {
            int totalPages = doc.getNumberOfPages();
            PDFTextStripper stripper = new PDFTextStripper();
            stripper.setSortByPosition(true);

            for (int page = 1; page <= totalPages; page++) {
                stripper.setStartPage(page);
                stripper.setEndPage(page);
                String pageText = normalizeLineBreaks(stripper.getText(doc));
                if (pageText.isBlank()) {
                    continue;
                }
                fullText.append(pageText).append("\n\n");
                String[] lines = pageText.split("\n");
                StringBuilder paraBuf = new StringBuilder();
                for (String rawLine : lines) {
                    String line = rawLine.trim();
                    if (line.isEmpty()) {
                        flushParagraph(blocks, paraBuf, currentSection, page);
                        continue;
                    }
                    if (isLikelyHeading(line)) {
                        flushParagraph(blocks, paraBuf, currentSection, page);
                        currentSection = line;
                        headings.add(line);
                        continue;
                    }
                    if (paraBuf.length() > 0) {
                        paraBuf.append('\n');
                    }
                    paraBuf.append(line);
                }
                flushParagraph(blocks, paraBuf, currentSection, page);
            }
            return new ParsedDocument(true, "pdf", Math.max(1, totalPages), fullText.toString().trim(),
                    List.copyOf(headings), List.copyOf(blocks));
        }
    }

    private ParsedDocument parseDocx(String fileName, byte[] rawBytes) throws IOException {
        List<ParsedBlock> blocks = new ArrayList<>();
        Set<String> headings = new LinkedHashSet<>();
        StringBuilder fullText = new StringBuilder();
        String currentSection = stripExt(fileName);
        int logicalPage = 1;

        try (XWPFDocument document = new XWPFDocument(new ByteArrayInputStream(rawBytes))) {
            int elementsProcessed = 0;
            for (IBodyElement element : document.getBodyElements()) {
                elementsProcessed++;
                if (elementsProcessed % 25 == 0) {
                    logicalPage++;
                }
                if (element instanceof XWPFParagraph paragraph) {
                    String text = paragraph.getText() == null ? "" : paragraph.getText().trim();
                    if (text.isEmpty()) {
                        continue;
                    }
                    String style = paragraph.getStyle();
                    boolean heading = (style != null && (style.toLowerCase(Locale.ROOT).startsWith("heading")
                            || style.contains("标题"))) || isLikelyHeading(text);
                    if (heading) {
                        currentSection = text;
                        headings.add(text);
                        fullText.append("# ").append(text).append("\n\n");
                    } else {
                        blocks.add(new ParsedBlock(currentSection, logicalPage, ParsedBlock.BlockType.PARAGRAPH, false, text));
                        fullText.append(text).append("\n\n");
                    }
                } else if (element instanceof XWPFTable table) {
                    String mdTable = renderDocxTableAsMarkdown(table);
                    if (!mdTable.isBlank()) {
                        blocks.add(new ParsedBlock(currentSection, logicalPage, ParsedBlock.BlockType.TABLE, true, mdTable));
                        fullText.append(mdTable).append("\n\n");
                    }
                }
            }
        }
        return new ParsedDocument(true, "docx", logicalPage, fullText.toString().trim(),
                List.copyOf(headings), List.copyOf(blocks));
    }

    private ParsedDocument parseXlsx(String fileName, byte[] rawBytes) throws IOException {
        List<ParsedBlock> blocks = new ArrayList<>();
        Set<String> headings = new LinkedHashSet<>();
        StringBuilder fullText = new StringBuilder();
        DataFormatter formatter = new DataFormatter();
        int sheetCount = 0;

        try (XSSFWorkbook workbook = new XSSFWorkbook(new ByteArrayInputStream(rawBytes))) {
            sheetCount = workbook.getNumberOfSheets();
            for (int s = 0; s < sheetCount; s++) {
                Sheet sheet = workbook.getSheetAt(s);
                String sheetName = sheet.getSheetName() != null ? sheet.getSheetName().trim() : ("Sheet" + (s + 1));
                headings.add(sheetName);
                List<List<String>> rows = new ArrayList<>();
                int maxCols = 0;
                for (Row row : sheet) {
                    List<String> cells = new ArrayList<>();
                    boolean hasValue = false;
                    int lastCellNum = Math.max(0, row.getLastCellNum());
                    for (int c = 0; c < lastCellNum; c++) {
                        Cell cell = row.getCell(c);
                        String val = cell == null ? "" : formatter.formatCellValue(cell).trim().replace("|", "\\|").replace("\n", " ");
                        if (!val.isEmpty()) {
                            hasValue = true;
                        }
                        cells.add(val);
                    }
                    if (hasValue) {
                        maxCols = Math.max(maxCols, cells.size());
                        rows.add(cells);
                    }
                }
                if (rows.isEmpty() || maxCols == 0) {
                    continue;
                }
                List<String> header = padRow(rows.getFirst(), maxCols);
                List<List<String>> dataRows = rows.size() > 1 ? rows.subList(1, rows.size()) : List.of();
                if (dataRows.isEmpty()) {
                    String md = buildMarkdownTable(header, List.of(), maxCols);
                    blocks.add(new ParsedBlock(sheetName, s + 1, ParsedBlock.BlockType.TABLE, true, md));
                    fullText.append("## ").append(sheetName).append("\n").append(md).append("\n\n");
                    continue;
                }
                for (int start = 0; start < dataRows.size(); start += MAX_SHEET_ROWS_PER_BLOCK) {
                    int end = Math.min(dataRows.size(), start + MAX_SHEET_ROWS_PER_BLOCK);
                    String md = buildMarkdownTable(header, dataRows.subList(start, end), maxCols);
                    blocks.add(new ParsedBlock(sheetName, s + 1, ParsedBlock.BlockType.TABLE, true, md));
                    fullText.append("## ").append(sheetName).append("\n").append(md).append("\n\n");
                }
            }
        }
        return new ParsedDocument(true, "xlsx", Math.max(1, sheetCount), fullText.toString().trim(),
                List.copyOf(headings), List.copyOf(blocks));
    }

    public ParsedDocument parseMarkdownOrText(String fileName, String ext, String rawText) {
        String normalized = normalizeLineBreaks(rawText);
        if (normalized.isBlank()) {
            return new ParsedDocument(true, ext, 1, "", List.of(), List.of());
        }

        List<ParsedBlock> blocks = new ArrayList<>();
        Set<String> headings = new LinkedHashSet<>();
        String currentSection = stripExt(fileName);
        String[] lines = normalized.split("\n", -1);

        StringBuilder paraBuf = new StringBuilder();
        StringBuilder codeBuf = new StringBuilder();
        StringBuilder tableBuf = new StringBuilder();
        boolean inCodeFence = false;
        boolean inTable = false;

        for (int i = 0; i < lines.length; i++) {
            String line = lines[i];
            String trimmed = line.trim();

            if (trimmed.startsWith("```")) {
                if (!inCodeFence) {
                    flushParagraph(blocks, paraBuf, currentSection, 1);
                    flushTable(blocks, tableBuf, currentSection, 1);
                    inTable = false;
                    inCodeFence = true;
                    codeBuf.append(line).append('\n');
                } else {
                    codeBuf.append(line);
                    blocks.add(new ParsedBlock(currentSection, 1, ParsedBlock.BlockType.CODE, true, codeBuf.toString().trim()));
                    codeBuf.setLength(0);
                    inCodeFence = false;
                }
                continue;
            }
            if (inCodeFence) {
                codeBuf.append(line).append('\n');
                continue;
            }

            if (isMarkdownTableRow(trimmed)) {
                flushParagraph(blocks, paraBuf, currentSection, 1);
                inTable = true;
                if (tableBuf.length() > 0) {
                    tableBuf.append('\n');
                }
                tableBuf.append(trimmed);
                continue;
            } else if (inTable) {
                flushTable(blocks, tableBuf, currentSection, 1);
                inTable = false;
            }

            if (trimmed.isEmpty()) {
                flushParagraph(blocks, paraBuf, currentSection, 1);
                continue;
            }

            Matcher mdHeading = MD_HEADING_PATTERN.matcher(trimmed);
            if (mdHeading.matches()) {
                flushParagraph(blocks, paraBuf, currentSection, 1);
                currentSection = mdHeading.group(2).trim();
                headings.add(currentSection);
                continue;
            }
            if (isLikelyHeading(trimmed)) {
                flushParagraph(blocks, paraBuf, currentSection, 1);
                currentSection = trimmed;
                headings.add(currentSection);
                continue;
            }

            if (paraBuf.length() > 0) {
                paraBuf.append('\n');
            }
            paraBuf.append(trimmed);
        }

        if (inCodeFence && codeBuf.length() > 0) {
            blocks.add(new ParsedBlock(currentSection, 1, ParsedBlock.BlockType.CODE, true, codeBuf.toString().trim()));
        }
        if (inTable) {
            flushTable(blocks, tableBuf, currentSection, 1);
        }
        flushParagraph(blocks, paraBuf, currentSection, 1);

        return new ParsedDocument(true, ext, 1, normalized.trim(), List.copyOf(headings), List.copyOf(blocks));
    }

    private static void flushParagraph(List<ParsedBlock> blocks, StringBuilder buf, String section, int pageNo) {
        if (buf.length() == 0) {
            return;
        }
        String text = buf.toString().trim();
        buf.setLength(0);
        if (!text.isEmpty()) {
            blocks.add(new ParsedBlock(section, pageNo, ParsedBlock.BlockType.PARAGRAPH, false, text));
        }
    }

    private static void flushTable(List<ParsedBlock> blocks, StringBuilder buf, String section, int pageNo) {
        if (buf.length() == 0) {
            return;
        }
        String text = buf.toString().trim();
        buf.setLength(0);
        if (!text.isEmpty()) {
            blocks.add(new ParsedBlock(section, pageNo, ParsedBlock.BlockType.TABLE, true, text));
        }
    }

    private static String renderDocxTableAsMarkdown(XWPFTable table) {
        List<XWPFTableRow> rows = table.getRows();
        if (rows == null || rows.isEmpty()) {
            return "";
        }
        List<List<String>> matrix = new ArrayList<>();
        int maxCols = 0;
        for (XWPFTableRow row : rows) {
            List<XWPFTableCell> cells = row.getTableCells();
            List<String> values = new ArrayList<>();
            for (XWPFTableCell cell : cells) {
                String text = cell.getText() == null ? "" : cell.getText().trim().replace("|", "\\|").replace("\n", " ");
                values.add(text);
            }
            if (!values.isEmpty()) {
                maxCols = Math.max(maxCols, values.size());
                matrix.add(values);
            }
        }
        if (matrix.isEmpty() || maxCols == 0) {
            return "";
        }
        List<String> header = padRow(matrix.getFirst(), maxCols);
        List<List<String>> data = matrix.size() > 1 ? matrix.subList(1, matrix.size()) : List.of();
        return buildMarkdownTable(header, data, maxCols);
    }

    private static String buildMarkdownTable(List<String> header, List<List<String>> dataRows, int cols) {
        StringBuilder sb = new StringBuilder();
        sb.append("| ").append(String.join(" | ", padRow(header, cols))).append(" |\n");
        sb.append("|");
        for (int i = 0; i < cols; i++) {
            sb.append(" --- |");
        }
        for (List<String> row : dataRows) {
            sb.append("\n| ").append(String.join(" | ", padRow(row, cols))).append(" |");
        }
        return sb.toString();
    }

    private static List<String> padRow(List<String> row, int cols) {
        List<String> out = new ArrayList<>(cols);
        for (int i = 0; i < cols; i++) {
            out.add(i < row.size() && row.get(i) != null ? row.get(i) : "");
        }
        return out;
    }

    private static boolean isMarkdownTableRow(String trimmed) {
        return trimmed.startsWith("|") && trimmed.endsWith("|") && trimmed.length() >= 3 && trimmed.indexOf('|', 1) > 0;
    }

    private static boolean isLikelyHeading(String line) {
        if (line.length() < 2 || line.length() > 64) {
            return false;
        }
        if (line.endsWith("。") || line.endsWith(";") || line.endsWith("；") || line.endsWith(",")) {
            return false;
        }
        return CN_HEADING_PATTERN.matcher(line).matches();
    }

    private static String normalizeLineBreaks(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.replace("\r\n", "\n").replace("\r", "\n");
    }

    private static String normalizeExt(String suffix) {
        if (suffix == null) {
            return "";
        }
        String clean = suffix.trim().toLowerCase(Locale.ROOT);
        return clean.startsWith(".") ? clean.substring(1) : clean;
    }

    private static String stripExt(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return "正文";
        }
        int dot = fileName.lastIndexOf('.');
        return dot > 0 ? fileName.substring(0, dot) : fileName;
    }

    private static boolean looksBinary(byte[] bytes) {
        int checkLen = Math.min(bytes.length, 1024);
        int nulls = 0;
        for (int i = 0; i < checkLen; i++) {
            if (bytes[i] == 0) {
                nulls++;
                if (nulls > 2) {
                    return true;
                }
            }
        }
        return false;
    }
}
