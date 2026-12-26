package com.xddcodec.fs.file.config;

import cn.hutool.core.util.StrUtil;
import com.mybatisflex.core.query.QueryWrapper;
import com.mybatisflex.core.update.UpdateChain;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.mapper.FileInfoMapper;
import com.xddcodec.fs.file.util.FileTreePathHelper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.*;

import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;

/**
 * Idempotently backfills {@code file_info.tree_path} on startup for any legacy rows
 * that still carry the default placeholder {@code "/"}.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TreePathBootstrapRunner {

    private final FileInfoMapper fileInfoMapper;

    @EventListener(ApplicationReadyEvent.class)
    public void backfillLegacyTreePaths() {
        try {
            long uninitializedCount = fileInfoMapper.selectCountByQuery(
                    QueryWrapper.create()
                            .where(FILE_INFO.TREE_PATH.isNull().or(FILE_INFO.TREE_PATH.eq(FileTreePathHelper.ROOT_PLACEHOLDER)))
            );
            if (uninitializedCount == 0) {
                return;
            }

            List<FileInfo> allNodes = fileInfoMapper.selectListByQuery(
                    QueryWrapper.create().select(FILE_INFO.ID, FILE_INFO.PARENT_ID, FILE_INFO.TREE_PATH)
            );
            Map<String, FileInfo> nodeMap = new HashMap<>(allNodes.size() * 2);
            for (FileInfo node : allNodes) {
                nodeMap.put(node.getId(), node);
            }

            Map<String, String> resolvedPaths = new HashMap<>(allNodes.size() * 2);
            int updated = 0;
            for (FileInfo node : allNodes) {
                String computed = computePathMemoized(node.getId(), nodeMap, resolvedPaths, new HashSet<>());
                if (!Objects.equals(computed, node.getTreePath())) {
                    UpdateChain.of(FileInfo.class)
                            .set(FileInfo::getTreePath, computed)
                            .where(FILE_INFO.ID.eq(node.getId()))
                            .update();
                    updated++;
                }
            }
            log.info("[TreePathBootstrap] Backfilled tree_path for {} legacy file_info rows.", updated);
        } catch (Exception ex) {
            log.warn("[TreePathBootstrap] Skipped or failed legacy tree_path backfill: {}", ex.getMessage());
        }
    }

    private String computePathMemoized(
            String nodeId,
            Map<String, FileInfo> nodeMap,
            Map<String, String> memo,
            Set<String> visiting
    ) {
        String cached = memo.get(nodeId);
        if (cached != null) {
            return cached;
        }
        FileInfo node = nodeMap.get(nodeId);
        if (node == null) {
            return FileTreePathHelper.buildTreePath(null, nodeId);
        }
        if (!FileTreePathHelper.isUninitialized(node.getTreePath())) {
            String normalized = FileTreePathHelper.normalizePrefix(node.getTreePath());
            memo.put(nodeId, normalized);
            return normalized;
        }
        if (!visiting.add(nodeId) || StrUtil.isBlank(node.getParentId()) || !nodeMap.containsKey(node.getParentId())) {
            String rootPath = FileTreePathHelper.buildTreePath(null, nodeId);
            memo.put(nodeId, rootPath);
            return rootPath;
        }
        String parentPath = computePathMemoized(node.getParentId(), nodeMap, memo, visiting);
        visiting.remove(nodeId);
        String fullPath = FileTreePathHelper.buildTreePath(parentPath, nodeId);
        memo.put(nodeId, fullPath);
        return fullPath;
    }
}
