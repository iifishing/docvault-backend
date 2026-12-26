package com.xddcodec.fs.file.schedule;

import cn.hutool.core.util.StrUtil;
import com.mybatisflex.core.query.QueryWrapper;
import com.xddcodec.fs.file.cache.TransferTaskCacheManager;
import com.xddcodec.fs.file.domain.FileTransferTask;
import com.xddcodec.fs.file.enums.TransferTaskStatus;
import com.xddcodec.fs.file.enums.TransferTaskType;
import com.xddcodec.fs.file.service.FileTransferTaskService;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.storage.facade.StorageServiceFacade;
import com.xddcodec.fs.storage.plugin.core.IStorageOperationService;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

import static com.xddcodec.fs.file.domain.table.FileTransferTaskTableDef.FILE_TRANSFER_TASK;

/**
 * Periodic cleanup scheduler for terminal and orphaned multipart transfer tasks.
 * Orphan cutoff is dynamically governed by Nacos {@code transfer.orphanExpireHours} (default 24h).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TransferTaskCleanupScheduler {

    private final FileTransferTaskService fileTransferTaskService;
    private final TransferTaskCacheManager cacheManager;
    private final StorageServiceFacade storageServiceFacade;
    private final ObjectProvider<DocVaultDynamicConfigManager> configManagerProvider;
    private final ObjectProvider<WorkspaceQuotaService> workspaceQuotaServiceProvider;

    @Scheduled(cron = "0 0 2 * * ?")
    public void cleanupExpiredTasks() {
        int orphanExpireHours = resolveOrphanExpireHours();
        log.info("开始清理过期传输任务记录 (orphanExpireHours={}h)", orphanExpireHours);

        try {
            LocalDateTime now = LocalDateTime.now();
            LocalDateTime sevenDaysAgo = now.minusDays(7);
            LocalDateTime orphanCutoff = now.minusHours(orphanExpireHours);

            QueryWrapper completedOrCanceledQuery = new QueryWrapper();
            completedOrCanceledQuery.where(
                    FILE_TRANSFER_TASK.STATUS.in(TransferTaskStatus.completed, TransferTaskStatus.canceled)
                            .and(FILE_TRANSFER_TASK.UPDATED_AT.lt(sevenDaysAgo))
            );
            List<FileTransferTask> completedOrCanceledTasks = fileTransferTaskService.list(completedOrCanceledQuery);

            if (!completedOrCanceledTasks.isEmpty()) {
                List<String> taskIds = completedOrCanceledTasks.stream()
                        .map(FileTransferTask::getTaskId)
                        .collect(Collectors.toList());

                fileTransferTaskService.removeByIds(completedOrCanceledTasks);
                cacheManager.cleanTasks(taskIds);
                log.info("清理已完成或已取消的任务: count={}", completedOrCanceledTasks.size());
            }

            QueryWrapper failedQuery = new QueryWrapper();
            failedQuery.where(
                    FILE_TRANSFER_TASK.STATUS.eq(TransferTaskStatus.failed)
                            .and(FILE_TRANSFER_TASK.UPDATED_AT.lt(sevenDaysAgo))
            );
            List<FileTransferTask> failedTasks = fileTransferTaskService.list(failedQuery);

            if (!failedTasks.isEmpty()) {
                List<String> taskIds = failedTasks.stream()
                        .map(FileTransferTask::getTaskId)
                        .collect(Collectors.toList());

                fileTransferTaskService.removeByIds(failedTasks);
                cacheManager.cleanTasks(taskIds);
                log.info("清理失败的任务: count={}", failedTasks.size());
            }

            QueryWrapper inactiveQuery = new QueryWrapper();
            inactiveQuery.where(
                    FILE_TRANSFER_TASK.STATUS.in(
                                    TransferTaskStatus.initialized,
                                    TransferTaskStatus.checking,
                                    TransferTaskStatus.uploading,
                                    TransferTaskStatus.paused,
                                    TransferTaskStatus.merging)
                            .and(FILE_TRANSFER_TASK.UPDATED_AT.lt(orphanCutoff))
            );
            List<FileTransferTask> inactiveTasks = fileTransferTaskService.list(inactiveQuery);

            if (!inactiveTasks.isEmpty()) {
                abortIncompleteMultipartUploads(inactiveTasks);
                List<String> taskIds = inactiveTasks.stream()
                        .map(FileTransferTask::getTaskId)
                        .collect(Collectors.toList());

                fileTransferTaskService.removeByIds(inactiveTasks);
                cacheManager.cleanTasks(taskIds);
                log.info("清理超期孤儿分片任务 (>{}h): count={}", orphanExpireHours, inactiveTasks.size());
            }

            int totalCleaned = completedOrCanceledTasks.size() + failedTasks.size() + inactiveTasks.size();
            log.info("传输任务清理完成: totalCleaned={}", totalCleaned);
        } catch (Exception e) {
            log.error("清理过期传输任务失败", e);
        }
    }

    public int resolveOrphanExpireHours() {
        DocVaultDynamicConfigManager manager = configManagerProvider.getIfAvailable();
        if (manager == null) {
            return 24;
        }
        int configured = manager.getSnapshot().transfer().orphanExpireHours();
        return configured > 0 ? configured : 24;
    }

    private void abortIncompleteMultipartUploads(List<FileTransferTask> tasks) {
        WorkspaceQuotaService quotaService = workspaceQuotaServiceProvider.getIfAvailable();
        for (FileTransferTask task : tasks) {
            if (!TransferTaskType.upload.equals(task.getTaskType())) {
                continue;
            }
            if (StrUtil.isNotBlank(task.getUploadId()) && StrUtil.isNotBlank(task.getObjectKey())) {
                try {
                    IStorageOperationService storageService = storageServiceFacade
                            .getStorageService(task.getStoragePlatformSettingId());
                    storageService.abortMultipartUpload(task.getObjectKey(), task.getUploadId());
                } catch (Exception e) {
                    log.warn("清理过期分片上传失败: taskId={}, uploadId={}",
                            task.getTaskId(), task.getUploadId(), e);
                }
            }
            // M2: 孤儿分片任务超期回收时同步释放 TCC 冻结存储容量
            if (quotaService != null) {
                try {
                    quotaService.cancelStorage(task.getWorkspaceId(), task.getTaskId(), "超期孤儿分片清理释放");
                } catch (Exception ex) {
                    log.warn("释放超期孤儿分片冻结配额失败: taskId={}, err={}", task.getTaskId(), ex.getMessage());
                }
            }
        }
    }
}
