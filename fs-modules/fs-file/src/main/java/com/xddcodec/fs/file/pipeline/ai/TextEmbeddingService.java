package com.xddcodec.fs.file.pipeline.ai;

import java.util.List;

/**
 * 文本稠密向量化服务接口（供 ES kNN 索引、段落级查重精判与 M5 混合检索共享）。
 */
public interface TextEmbeddingService {

    int dimensions();

    float[] embed(String text);

    List<float[]> embedBatch(List<String> texts);

    static double cosineSimilarity(float[] a, float[] b) {
        if (a == null || b == null || a.length == 0 || a.length != b.length) {
            return 0.0d;
        }
        double dot = 0.0d;
        double normA = 0.0d;
        double normB = 0.0d;
        for (int i = 0; i < a.length; i++) {
            double va = a[i];
            double vb = b[i];
            dot += va * vb;
            normA += va * va;
            normB += vb * vb;
        }
        if (normA <= 1e-12 || normB <= 1e-12) {
            return 0.0d;
        }
        double cos = dot / (Math.sqrt(normA) * Math.sqrt(normB));
        return Math.max(-1.0d, Math.min(1.0d, cos));
    }
}
