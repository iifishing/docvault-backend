package com.xddcodec.fs.file.service.impl;

import cn.dev33.satoken.stp.StpUtil;
import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.IdUtil;
import cn.hutool.core.util.StrUtil;
import com.mybatisflex.core.paginate.Page;
import com.mybatisflex.core.query.QueryCondition;
import com.mybatisflex.core.query.QueryWrapper;
import com.mybatisflex.core.update.UpdateChain;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.pipeline.outbox.DocumentEventTypes;
import com.xddcodec.fs.file.pipeline.outbox.OutboxEventService;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService;
import com.xddcodec.fs.file.domain.qry.FileRecycleQry;
import com.xddcodec.fs.file.domain.table.FileInfoTableDef;
import com.xddcodec.fs.file.domain.vo.FileRecycleVO;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.file.service.FileObjectReferenceService;
import com.xddcodec.fs.file.service.FileRecycleService;
import com.xddcodec.fs.file.service.FileUserFavoritesService;
import com.xddcodec.fs.file.util.FileTreePathHelper;
import com.xddcodec.fs.framework.common.context.WorkspaceContext;
import com.xddcodec.fs.framework.common.domain.PageResult;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.framework.common.utils.I18nUtils;
import com.xddcodec.fs.storage.plugin.core.context.StoragePlatformContextHolder;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import io.github.linpeilie.Converter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.mybatisflex.core.query.QueryMethods.notExists;
import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;

/**
 * 回收站服务接口实现
 *
 * @Author: xddcode
 * @Date: 2025/5/8 9:35
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class FileRecycleServiceImpl implements FileRecycleService {

    private final Converter converter;

    private final FileInfoService fileInfoService;

    private final FileUserFavoritesService fileUserFavoritesService;

    private final FileObjectReferenceService objectReferenceService;

    private final ObjectProvider<WorkspaceQuotaService> workspaceQuotaServiceProvider;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private OutboxEventService outboxEventService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private VersionAwareSemanticCacheService semanticCacheService;

    @Override
    public PageResult<FileRecycleVO> getRecyclePages(FileRecycleQry qry) {
        String workspaceId = WorkspaceContext.getWorkspaceId();
        String configId = StoragePlatformContextHolder.getConfigId();
        int pageNum = qry.getPage() == null ? 1 : qry.getPage();
        int pageSize = qry.getPageSize() == null ? 10 : qry.getPageSize();

        FileInfoTableDef t1 = FILE_INFO.as("t1");
        FileInfoTableDef t2 = FILE_INFO.as("t2");

        QueryWrapper queryWrapper = QueryWrapper.create()
                .select(t1.ALL_COLUMNS)
                .from(t1)
                .where(t1.WORKSPACE_ID.eq(workspaceId))
                .and(t1.STORAGE_PLATFORM_SETTING_ID.eq(configId))
                .and(t1.IS_DELETED.eq(true));

        if (StrUtil.isNotBlank(qry.getKeyword())) {
            String keyword = qry.getKeyword().trim();
            queryWrapper.and(
                    t1.ORIGINAL_NAME.like(keyword)
                            .or(t1.DISPLAY_NAME.like(keyword))
            );
        } else {
            queryWrapper.and(
                    t1.PARENT_ID.isNull()
                            .or(
                                    notExists(
                                            QueryWrapper.create()
                                                    .select(t2.ID)
                                                    .from(t2)
                                                    .where(t2.ID.eq(t1.PARENT_ID))
                                                    .and(t2.IS_DELETED.eq(true))
                                    )
                            )
            );
        }

        queryWrapper.orderBy(FILE_INFO.IS_DIR.desc())
                .orderBy(FILE_INFO.UPDATE_TIME.desc());

        Page<FileInfo> resultPage = fileInfoService.page(new Page<>(pageNum, pageSize), queryWrapper);

        List<FileRecycleVO> voList = converter.convert(resultPage.getRecords(), FileRecycleVO.class);
        return PageResult.success(voList, resultPage.getTotalRow());
    }


    @Override
    @Transactional(rollbackFor = Exception.class)
    public void restoreFiles(List<String> fileIds) {
        if (CollUtil.isEmpty(fileIds)) {
            return;
        }
        String workspaceId = WorkspaceContext.getWorkspaceId();
        List<FileInfo> selectedDeleted = fileInfoService.list(new QueryWrapper()
                .where(FILE_INFO.ID.in(fileIds))
                .and(FILE_INFO.WORKSPACE_ID.eq(workspaceId))
                .and(FILE_INFO.IS_DELETED.eq(true)));
        if (CollUtil.isEmpty(selectedDeleted)) {
            throw new BusinessException(I18nUtils.getMessage("recycle.file.not.found"));
        }

        // 从物化路径零 SQL 解析全部祖先目录 ID，并收集目录子树前缀，单条 UPDATE 原子恢复
        Set<String> idsToRestore = new LinkedHashSet<>();
        List<String> dirPrefixes = new ArrayList<>();
        for (FileInfo file : selectedDeleted) {
            idsToRestore.add(file.getId());
            if (!FileTreePathHelper.isUninitialized(file.getTreePath())) {
                idsToRestore.addAll(FileTreePathHelper.extractStrictAncestorIds(file.getTreePath()));
                if (Boolean.TRUE.equals(file.getIsDir())) {
                    dirPrefixes.add(FileTreePathHelper.normalizePrefix(file.getTreePath()));
                }
            }
        }

        QueryCondition restoreScope = FILE_INFO.ID.in(idsToRestore);
        for (String prefix : dirPrefixes) {
            restoreScope = restoreScope.or(FILE_INFO.TREE_PATH.likeRaw(prefix + "%"));
        }

        List<FileInfo> filesToRestore = (outboxEventService == null && semanticCacheService == null) ? List.of() : fileInfoService.list(new QueryWrapper()
                .where(FILE_INFO.WORKSPACE_ID.eq(workspaceId))
                .and(FILE_INFO.IS_DELETED.eq(true))
                .and(FILE_INFO.IS_DIR.eq(false))
                .and(restoreScope));

        UpdateChain.of(FileInfo.class)
                .set(FileInfo::getIsDeleted, false)
                .set(FileInfo::getDeletedTime, null)
                .where(FILE_INFO.WORKSPACE_ID.eq(workspaceId))
                .and(FILE_INFO.IS_DELETED.eq(true))
                .and(restoreScope)
                .update();

        if (outboxEventService != null) {
            for (FileInfo restored : filesToRestore) {
                restored.setIsDeleted(false);
                outboxEventService.enqueueFileLifecycleEvent(restored, DocumentEventTypes.FILE_RESTORED);
            }
        }
        if (semanticCacheService != null) {
            for (FileInfo restored : filesToRestore) {
                semanticCacheService.invalidateByFileId(workspaceId, restored.getId());
            }
        }

        log.info("工作空间 {} 恢复文件/文件夹（含祖先及目录子树），选定 {} 项", workspaceId, selectedDeleted.size());
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void permanentlyDeleteFiles(List<String> fileIds) {
        if (CollUtil.isEmpty(fileIds)) {
            return;
        }
        String workspaceId = WorkspaceContext.getWorkspaceId();
        List<FileInfo> selectedDeleted = fileInfoService.list(new QueryWrapper()
                .where(FILE_INFO.ID.in(fileIds))
                .and(FILE_INFO.WORKSPACE_ID.eq(workspaceId))
                .and(FILE_INFO.IS_DELETED.eq(true)));
        if (CollUtil.isEmpty(selectedDeleted)) {
            throw new BusinessException(I18nUtils.getMessage("recycle.file.not.found.delete"));
        }

        List<String> directIds = new ArrayList<>(selectedDeleted.size());
        List<String> dirPrefixes = new ArrayList<>();
        for (FileInfo file : selectedDeleted) {
            directIds.add(file.getId());
            if (Boolean.TRUE.equals(file.getIsDir()) && !FileTreePathHelper.isUninitialized(file.getTreePath())) {
                dirPrefixes.add(FileTreePathHelper.normalizePrefix(file.getTreePath()));
            }
        }

        List<FileInfo> allFiles;
        if (dirPrefixes.isEmpty()) {
            allFiles = selectedDeleted;
        } else {
            QueryCondition deleteScope = FILE_INFO.ID.in(directIds);
            for (String prefix : dirPrefixes) {
                deleteScope = deleteScope.or(FILE_INFO.TREE_PATH.likeRaw(prefix + "%"));
            }
            allFiles = fileInfoService.list(new QueryWrapper()
                    .where(FILE_INFO.WORKSPACE_ID.eq(workspaceId))
                    .and(FILE_INFO.IS_DELETED.eq(true))
                    .and(deleteScope));
        }

        Set<String> allFileIds = allFiles.stream()
                .map(FileInfo::getId)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        List<FileInfo> physicalObjects = allFiles.stream()
                .filter(file -> StrUtil.isNotBlank(file.getObjectKey()))
                .collect(Collectors.toMap(
                        file -> String.valueOf(file.getStoragePlatformSettingId()) + "|" + file.getObjectKey(),
                        file -> file,
                        (left, right) -> left,
                        LinkedHashMap::new
                ))
                .values().stream().toList();

        long freedBytes = allFiles.stream()
                .filter(file -> !Boolean.TRUE.equals(file.getIsDir()) && file.getSize() != null && file.getSize() > 0L)
                .mapToLong(FileInfo::getSize)
                .sum();

        fileInfoService.removeByIds(allFileIds);

        if (outboxEventService != null || semanticCacheService != null) {
            for (FileInfo removed : allFiles) {
                if (!Boolean.TRUE.equals(removed.getIsDir())) {
                    if (outboxEventService != null) {
                        outboxEventService.enqueueFileLifecycleEvent(removed, DocumentEventTypes.FILE_PERMANENTLY_DELETED);
                    }
                    if (semanticCacheService != null) {
                        semanticCacheService.invalidateByFileId(workspaceId, removed.getId());
                    }
                }
            }
        }

        // M2: 回收站彻底删除后幂等退还工作空间已实扣存储容量
        WorkspaceQuotaService quotaService = workspaceQuotaServiceProvider.getIfAvailable();
        if (quotaService != null && freedBytes > 0L) {
            quotaService.refundStorage(
                    workspaceId,
                    "perm-del:" + IdUtil.fastSimpleUUID(),
                    freedBytes,
                    "回收站彻底删除释放(" + allFileIds.size() + "项)"
            );
        }

        try {
            String userId = StpUtil.getLoginIdAsString();
            fileUserFavoritesService.removeByFileIds(allFileIds, userId);
        } catch (Exception e) {
            fileUserFavoritesService.removeByFileIds(allFileIds);
        }

        TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        for (FileInfo file : physicalObjects) {
                            try {
                                objectReferenceService.deletePhysicalFileIfUnreferencedWithLock(file);
                            } catch (Exception e) {
                                log.error("删除无引用物理文件失败: {}", file.getObjectKey(), e);
                            }
                        }
                    }
                }
        );
    }

    @Transactional(rollbackFor = Exception.class)
    @Override
    public void clearRecycles() {
        String workspaceId = WorkspaceContext.getWorkspaceId();
        String configId = StoragePlatformContextHolder.getConfigId();

        FileInfoTableDef t1 = FILE_INFO.as("t1");
        FileInfoTableDef t2 = FILE_INFO.as("t2");

        // 直接从数据库查出所有回收站的“顶层项”ID
        List<String> topLevelIds = fileInfoService.queryChain()
                .select(t1.ID)
                .from(t1)
                .where(t1.WORKSPACE_ID.eq(workspaceId))
                .and(t1.STORAGE_PLATFORM_SETTING_ID.eq(configId))
                .and(t1.IS_DELETED.eq(true))
                .and(t1.PARENT_ID.isNull().or(
                        notExists(QueryWrapper.create().from(t2).where(t2.ID.eq(t1.PARENT_ID)).and(t2.IS_DELETED.eq(true)))
                ))
                .listAs(String.class);

        if (CollUtil.isNotEmpty(topLevelIds)) {
            this.permanentlyDeleteFiles(topLevelIds);
        }
    }
}
