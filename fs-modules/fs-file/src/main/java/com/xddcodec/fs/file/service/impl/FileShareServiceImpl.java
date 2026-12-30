package com.xddcodec.fs.file.service.impl;

import cn.dev33.satoken.stp.StpUtil;
import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import com.mybatisflex.core.paginate.Page;
import com.mybatisflex.core.query.QueryWrapper;
import com.mybatisflex.spring.service.impl.ServiceImpl;
import com.xddcodec.fs.file.dlp.DlpScanCmd;
import com.xddcodec.fs.file.dlp.DlpScanResultVO;
import com.xddcodec.fs.file.dlp.ShareDlpScannerService;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.domain.FileShare;
import com.xddcodec.fs.file.domain.FileShareItem;
import com.xddcodec.fs.file.domain.dto.CreateFileShareAccessRecordCmd;
import com.xddcodec.fs.file.domain.dto.CreateShareCmd;
import com.xddcodec.fs.file.domain.dto.VerifyShareCodeCmd;
import com.xddcodec.fs.file.domain.qry.FileShareQry;
import com.xddcodec.fs.file.domain.vo.FileDownloadVO;
import com.xddcodec.fs.file.domain.vo.FileShareThinVO;
import com.xddcodec.fs.file.domain.vo.FileShareVO;
import com.xddcodec.fs.file.domain.vo.FileVO;
import com.xddcodec.fs.file.domain.vo.FolderDownloadTaskVO;
import com.xddcodec.fs.file.mapper.FileShareMapper;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.file.service.FileShareItemService;
import com.xddcodec.fs.file.service.FileShareService;
import com.xddcodec.fs.file.service.FileTransferTaskService;
import com.xddcodec.fs.file.share.cache.ShareCacheSnapshot;
import com.xddcodec.fs.file.share.cache.ShareMetadataCacheService;
import com.xddcodec.fs.file.share.guard.ShareAccessGuardService;
import com.xddcodec.fs.file.share.telemetry.ShareTelemetryPublisher;
import com.xddcodec.fs.file.util.FileTreePathHelper;
import com.xddcodec.fs.framework.common.context.WorkspaceContext;
import com.xddcodec.fs.framework.common.domain.PageResult;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.framework.common.utils.I18nUtils;
import com.xddcodec.fs.framework.common.utils.Ip2RegionUtils;
import com.xddcodec.fs.framework.common.utils.IpUtils;
import com.xddcodec.fs.framework.common.utils.StringUtils;
import com.xddcodec.fs.storage.facade.StorageServiceFacade;
import com.xddcodec.fs.storage.plugin.core.IStorageOperationService;
import io.github.linpeilie.Converter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.InputStreamResource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.io.InputStream;
import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;
import static com.xddcodec.fs.file.domain.table.FileShareTableDef.FILE_SHARE;

/**
 * 文件分享服务实现类（M3 重构：两级缓存 + SingleFlight + 版本防旧回填 + Lua 限次防爆破 + 异步聚合 + AI DLP 护栏）
 *
 * @Author: xddcode
 * @Date: 2025/10/30 10:02
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class FileShareServiceImpl extends ServiceImpl<FileShareMapper, FileShare> implements FileShareService {

    private final FileInfoService fileInfoService;

    private final FileShareItemService fileShareItemService;

    private final FileTransferTaskService fileTransferTaskService;

    private final Converter converter;

    private final ShareMetadataCacheService shareMetadataCacheService;

    private final ShareAccessGuardService shareAccessGuardService;

    private final ShareTelemetryPublisher shareTelemetryPublisher;

    private final ShareDlpScannerService shareDlpScannerService;

    @Autowired
    private StorageServiceFacade storageServiceFacade;

    @Override
    public PageResult<FileShareVO> getPages(FileShareQry qry) {
        String workspaceId = WorkspaceContext.getWorkspaceId();
        int page = qry.getPage() == null ? 1 : qry.getPage();
        int pageSize = qry.getPageSize() == null ? 10 : qry.getPageSize();

        Page<FileShare> p = new Page<>(page, pageSize);

        QueryWrapper wrapper = new QueryWrapper();
        wrapper.where(FILE_SHARE.WORKSPACE_ID.eq(workspaceId));

        if (StringUtils.isNotEmpty(qry.getKeyword())) {
            String keyword = "%" + qry.getKeyword().trim() + "%";
            wrapper.and(FILE_SHARE.SHARE_NAME.like(keyword));
        }
        if (StringUtils.isEmpty(qry.getOrderBy()) || StringUtils.isEmpty(qry.getOrderDirection())) {
            wrapper.orderBy(FILE_SHARE.CREATED_AT.desc());
        } else {
            String orderBy = StrUtil.toUnderlineCase(qry.getOrderBy());
            boolean isAsc = "ASC".equalsIgnoreCase(qry.getOrderDirection());
            wrapper.orderBy(orderBy, isAsc);
        }
        this.page(p, wrapper);
        List<FileShare> fileShares = p.getRecords();
        List<FileShareVO> fileShareVOS = converter.convert(fileShares, FileShareVO.class);

        return PageResult.success(fileShareVOS, p.getTotalRow());
    }

    @Override
    public FileShareVO getDetail(String shareId) {
        String workspaceId = WorkspaceContext.getWorkspaceId();
        FileShare share = this.getOne(new QueryWrapper()
                .where(FILE_SHARE.ID.eq(shareId))
                .and(FILE_SHARE.WORKSPACE_ID.eq(workspaceId)));
        if (share == null) {
            throw new BusinessException(I18nUtils.getMessage("share.not.exist"));
        }
        return buildShareVO(share);
    }

    private FileShareVO buildShareVO(FileShare share) {
        FileShareVO vo = converter.convert(share, FileShareVO.class);
        vo.setIsPermanent(share.getExpireTime() == null);
        vo.setFileCount(fileShareItemService.countByShareId(share.getId()));
        return vo;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public FileShareVO createShare(CreateShareCmd cmd) {
        String userId = StpUtil.getLoginIdAsString();
        String workspaceId = WorkspaceContext.getWorkspaceId();

        List<FileInfo> authorizedFiles = cmd.getFileIds().stream()
                .distinct()
                .map(fileInfoService::getAuthorizedFile)
                .toList();

        // M3 核心护栏：公开外链前置双层 AI DLP 敏感信息扫描（Nacos 无锁热更新规则）
        shareDlpScannerService.assertSafeForPublicShare(authorizedFiles);

        FileShare share = new FileShare();
        share.setUserId(userId);
        share.setWorkspaceId(workspaceId);
        share.setViewCount(0);
        share.setDownloadCount(0);

        if (StrUtil.isNotBlank(cmd.getShareName())) {
            share.setShareName(cmd.getShareName());
        } else {
            FileInfo fileInfo = authorizedFiles.getFirst();
            if (cmd.getFileIds().size() > 1) {
                if (fileInfo != null) {
                    share.setShareName(fileInfo.getDisplayName() + "等" + cmd.getFileIds().size() + "个文件");
                }
            } else {
                if (fileInfo != null) {
                    share.setShareName(fileInfo.getDisplayName());
                }
            }
        }
        int expireType = cmd.getExpireType() != null ? cmd.getExpireType() : 1;
        if (expireType == 4) {
            share.setExpireTime(null);
        } else if (expireType == 3) {
            share.setExpireTime(cmd.getExpireTime());
        } else {
            share.setExpireTime(calculateExpireTime(expireType));
        }

        if (Boolean.TRUE.equals(cmd.getNeedShareCode())) {
            share.setShareCode(RandomUtil.randomString(4));
        }

        share.setScope(StrUtil.isNotBlank(cmd.getScope()) ? cmd.getScope() : "preview,download");
        share.setMaxViewCount(cmd.getMaxViewCount());
        share.setMaxDownloadCount(cmd.getMaxDownloadCount());

        this.save(share);

        fileShareItemService.saveShareItems(share.getId(), cmd.getFileIds());

        updateFileLastAccessTime(cmd.getFileIds());

        // 若该 ID 曾被负缓存占位，事务提交后失效
        scheduleCacheInvalidationAfterCommit(List.of(share.getId()), "CREATE_SHARE");

        return buildShareVO(share);
    }

    private void updateFileLastAccessTime(List<String> fileIds) {
        if (fileIds == null || fileIds.isEmpty()) {
            return;
        }
        LocalDateTime now = LocalDateTime.now();
        fileIds.forEach(fileId -> {
            FileInfo fileInfo = new FileInfo();
            fileInfo.setId(fileId);
            fileInfo.setLastAccessTime(now);
            fileInfoService.updateById(fileInfo);
        });
    }

    private static LocalDateTime calculateExpireTime(Integer expireType) {
        LocalDateTime now = LocalDateTime.now();
        return switch (expireType) {
            case 1 -> now.plusDays(7);
            case 2 -> now.plusDays(30);
            default -> now.plusDays(7);
        };
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void cancelShares(List<String> ids) {
        if (CollUtil.isEmpty(ids)) {
            return;
        }
        String workspaceId = WorkspaceContext.getWorkspaceId();
        List<String> authorizedIds = this.list(new QueryWrapper()
                        .where(FILE_SHARE.ID.in(ids))
                        .and(FILE_SHARE.WORKSPACE_ID.eq(workspaceId)))
                .stream()
                .map(FileShare::getId)
                .toList();
        if (authorizedIds.isEmpty()) {
            return;
        }
        this.removeByIds(authorizedIds);
        fileShareItemService.remove(new QueryWrapper().in(FileShareItem::getShareId, authorizedIds));

        // 事务提交后原子递增版本号、删 L2、清 L1 并经 Redis Pub/Sub 广播全集群失效
        scheduleCacheInvalidationAfterCommit(authorizedIds, "CANCEL_SHARE");
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void cancelAllShares() {
        String workspaceId = WorkspaceContext.getWorkspaceId();
        List<FileShare> shareIds = this.list(new QueryWrapper().where(FILE_SHARE.WORKSPACE_ID.eq(workspaceId)));
        List<String> shareIdList = shareIds.stream().map(FileShare::getId).toList();
        this.cancelShares(shareIdList);
    }

    @Override
    public boolean verifyShareCode(VerifyShareCodeCmd cmd) {
        // 1. Redis Lua 滑动窗口防爆破（阈值来自 Nacos share.verifyCodeMaxAttemptsPerMin）
        String clientIp = safeGetClientIp();
        shareAccessGuardService.checkVerifyRateLimit(cmd.getShareId(), clientIp);

        // 2. 通过两级缓存 + SingleFlight 读取公开分享快照（不依赖登录态与 WorkspaceContext）
        ShareCacheSnapshot snapshot = loadExistingShareSnapshot(cmd.getShareId());
        if (snapshot.isShareExpired()) {
            throw new BusinessException(I18nUtils.getMessage("share.expired"));
        }

        // 3. 常量时间安全比对（避免 NPE 与计时侧信道）
        if (!shareAccessGuardService.constantTimeMatches(snapshot.shareCode(), cmd.getShareCode())) {
            throw new BusinessException(I18nUtils.getMessage("share.code.incorrect"));
        }

        // 4. 验证通过清空该 IP 失败窗口计数
        shareAccessGuardService.clearVerifyRateLimit(cmd.getShareId(), clientIp);
        return true;
    }

    @Override
    public FileShareThinVO getFileShareThinVO(String shareId) {
        ShareCacheSnapshot snapshot = loadExistingShareSnapshot(shareId);
        FileShareThinVO vo = new FileShareThinVO();
        vo.setId(snapshot.id());
        vo.setShareName(snapshot.shareName());
        vo.setExpireTime(snapshot.expireTime());
        vo.setScope(snapshot.scope());
        vo.setHasCheckCode(StringUtils.isNotEmpty(snapshot.shareCode()));
        vo.setFileCount(snapshot.fileCount());
        vo.setIsExpire(snapshot.isShareExpired());
        return vo;
    }

    @Override
    public List<FileVO> getShareFileItems(String shareId, String parentId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        shareAccessGuardService.assertScopePermitted(snapshot, "preview");
        shareAccessGuardService.tryConsumeViewQuota(snapshot);

        FileShare fileShare = snapshot.toEntity();
        List<String> shareFileIds = snapshot.rootFileIds();
        List<FileInfo> fileInfos;

        if (StringUtils.isNotEmpty(parentId)) {
            FileInfo parent = getShareAccessibleFile(fileShare, shareFileIds, parentId);
            if (!Boolean.TRUE.equals(parent.getIsDir())) {
                throw new BusinessException(I18nUtils.getMessage("file.not.directory"));
            }

            fileInfos = fileInfoService.list(new QueryWrapper()
                    .where(FILE_INFO.PARENT_ID.eq(parentId))
                    .and(FILE_INFO.WORKSPACE_ID.eq(fileShare.getWorkspaceId()))
                    .and(FILE_INFO.IS_DELETED.eq(false))
                    .orderBy(FILE_INFO.IS_DIR.desc(), FILE_INFO.UPDATE_TIME.desc()));
        } else {
            if (CollUtil.isEmpty(shareFileIds)) {
                fileInfos = List.of();
            } else {
                fileInfos = fileInfoService.list(new QueryWrapper()
                        .where(FILE_INFO.ID.in(shareFileIds))
                        .and(FILE_INFO.WORKSPACE_ID.eq(fileShare.getWorkspaceId()))
                        .and(FILE_INFO.IS_DELETED.eq(false)));
            }
        }

        // 异步窗口聚合浏览增量与访问日志（削峰填谷，批量落库）
        shareTelemetryPublisher.recordView(shareId, buildAccessRecordCmd(shareId));

        return converter.convert(fileInfos, FileVO.class);
    }

    @Override
    public FileDownloadVO downloadFiles(String shareId, String fileId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        shareAccessGuardService.assertScopePermitted(snapshot, "download");

        FileShare fileShare = snapshot.toEntity();
        List<String> shareFileIds = snapshot.rootFileIds();
        FileInfo fileInfo = getShareAccessibleFile(fileShare, shareFileIds, fileId);

        // 先校验文件存在并定位存储，再走 Redis Lua 原子扣减限次配额，防止无效 fileId 浪费次数
        IStorageOperationService storageService = storageServiceFacade.getStorageService(fileInfo.getStoragePlatformSettingId());
        if (!storageService.isFileExist(fileInfo.getObjectKey())) {
            throw new BusinessException(I18nUtils.getMessage("file.download.failed.not.exist"));
        }

        boolean quotaConsumed = shareAccessGuardService.tryConsumeDownloadQuota(snapshot);
        try {
            InputStream inputStream = storageService.downloadFile(fileInfo.getObjectKey());
            InputStreamResource resource = new InputStreamResource(inputStream);

            FileDownloadVO downloadVO = new FileDownloadVO();
            downloadVO.setFileName(fileInfo.getDisplayName());
            downloadVO.setFileSize(fileInfo.getSize());
            downloadVO.setResource(resource);

            shareTelemetryPublisher.recordDownload(shareId);
            return downloadVO;
        } catch (Exception ex) {
            if (quotaConsumed) {
                shareAccessGuardService.rollbackDownloadQuota(shareId);
            }
            throw ex;
        }
    }

    @Override
    public FolderDownloadTaskVO createFolderDownloadTask(String shareId, String folderId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        shareAccessGuardService.assertScopePermitted(snapshot, "download");
        FileShare fileShare = snapshot.toEntity();
        List<String> shareFileIds = snapshot.rootFileIds();
        FileInfo folder = getShareAccessibleFile(fileShare, shareFileIds, folderId);
        if (!Boolean.TRUE.equals(folder.getIsDir())) {
            throw new BusinessException(I18nUtils.getMessage("file.not.directory"));
        }
        return fileTransferTaskService.createFolderDownloadTask(folderId);
    }

    @Override
    public FolderDownloadTaskVO getFolderDownloadTask(String shareId, String taskId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        FolderDownloadTaskVO task = fileTransferTaskService.getFolderDownloadTask(taskId);
        getShareAccessibleFile(snapshot.toEntity(), snapshot.rootFileIds(), task.getFolderId());
        return task;
    }

    @Override
    public void cancelFolderDownloadTask(String shareId, String taskId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        FolderDownloadTaskVO task = fileTransferTaskService.getFolderDownloadTask(taskId);
        getShareAccessibleFile(snapshot.toEntity(), snapshot.rootFileIds(), task.getFolderId());
        fileTransferTaskService.cancelFolderDownloadTask(taskId);
    }

    @Override
    public FileDownloadVO downloadFolderTaskFile(String shareId, String taskId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        shareAccessGuardService.assertScopePermitted(snapshot, "download");
        FolderDownloadTaskVO task = fileTransferTaskService.getFolderDownloadTask(taskId);
        getShareAccessibleFile(snapshot.toEntity(), snapshot.rootFileIds(), task.getFolderId());

        boolean quotaConsumed = shareAccessGuardService.tryConsumeDownloadQuota(snapshot);
        try {
            FileDownloadVO vo = fileTransferTaskService.downloadFolderTaskFile(taskId);
            shareTelemetryPublisher.recordDownload(shareId);
            return vo;
        } catch (Exception ex) {
            if (quotaConsumed) {
                shareAccessGuardService.rollbackDownloadQuota(shareId);
            }
            throw ex;
        }
    }

    @Override
    public DlpScanResultVO scanShareDlp(DlpScanCmd cmd) {
        boolean bypass = Boolean.TRUE.equals(cmd.getBypassDisambiguation());
        if (StrUtil.isNotBlank(cmd.getSampleText())) {
            return shareDlpScannerService.scanSampleText(cmd.getFileName(), cmd.getSampleText(), bypass);
        }
        if (CollUtil.isEmpty(cmd.getFileIds())) {
            throw new BusinessException(400, "请提供待扫描的 fileIds 或 sampleText");
        }
        List<FileInfo> authorizedFiles = cmd.getFileIds().stream()
                .distinct()
                .map(fileInfoService::getAuthorizedFile)
                .toList();
        return shareDlpScannerService.scanFiles(authorizedFiles, bypass, true);
    }

    @Override
    public FileInfo getSharePreviewFile(String shareId, String fileId) {
        ShareCacheSnapshot snapshot = getValidShareSnapshot(shareId);
        shareAccessGuardService.assertScopePermitted(snapshot, "preview");
        return getShareAccessibleFile(snapshot.toEntity(), snapshot.rootFileIds(), fileId);
    }

    private ShareCacheSnapshot loadExistingShareSnapshot(String shareId) {
        ShareCacheSnapshot snapshot = shareMetadataCacheService.getOrLoad(shareId, version -> {
            FileShare share = this.getById(shareId);
            if (share == null) {
                return ShareCacheSnapshot.notFound(shareId, version, 30_000L);
            }
            List<String> rootIds = fileShareItemService.getShareFileIds(shareId);
            return ShareCacheSnapshot.fromEntity(share, rootIds, version, shareMetadataCacheService.resolveLocalTtlMillis());
        });
        if (snapshot == null || !snapshot.exists()) {
            throw new BusinessException(I18nUtils.getMessage("share.not.exist"));
        }
        return snapshot;
    }

    private ShareCacheSnapshot getValidShareSnapshot(String shareId) {
        ShareCacheSnapshot snapshot = shareMetadataCacheService.getOrLoad(shareId, version -> {
            FileShare share = this.getById(shareId);
            if (share == null) {
                return ShareCacheSnapshot.notFound(shareId, version, 30_000L);
            }
            List<String> rootIds = fileShareItemService.getShareFileIds(shareId);
            return ShareCacheSnapshot.fromEntity(share, rootIds, version, shareMetadataCacheService.resolveLocalTtlMillis());
        });
        if (snapshot == null || !snapshot.exists()) {
            throw new BusinessException(I18nUtils.getMessage("share.not.exist.or.deleted"));
        }
        if (snapshot.isShareExpired()) {
            throw new BusinessException(I18nUtils.getMessage("share.expired"));
        }
        return snapshot;
    }

    private FileInfo getShareAccessibleFile(FileShare share, List<String> shareFileIds, String fileId) {
        if (CollUtil.isEmpty(shareFileIds)) {
            throw new BusinessException(I18nUtils.getMessage("share.file.not.in.share"));
        }
        FileInfo target = fileInfoService.getOne(new QueryWrapper()
                .where(FILE_INFO.ID.eq(fileId))
                .and(FILE_INFO.WORKSPACE_ID.eq(share.getWorkspaceId()))
                .and(FILE_INFO.IS_DELETED.eq(false)));
        if (target == null) {
            throw new BusinessException(I18nUtils.getMessage("share.file.not.in.share"));
        }
        Set<String> shareIdSet = new HashSet<>(shareFileIds);
        if (shareIdSet.contains(target.getId())) {
            return target;
        }

        // 优先走物化路径 O(1) 鉴权：内存定位最近被分享祖先 + 单次 COUNT 校验中间目录均未被软删
        if (!FileTreePathHelper.isUninitialized(target.getTreePath())) {
            List<String> pathIds = FileTreePathHelper.extractPathIds(target.getTreePath());
            int matchedIdx = -1;
            for (int i = pathIds.size() - 2; i >= 0; i--) {
                if (shareIdSet.contains(pathIds.get(i))) {
                    matchedIdx = i;
                    break;
                }
            }
            if (matchedIdx < 0) {
                throw new BusinessException(I18nUtils.getMessage("share.file.not.in.share"));
            }
            List<String> ancestorsToVerify = pathIds.subList(matchedIdx, pathIds.size() - 1);
            long aliveCount = fileInfoService.count(new QueryWrapper()
                    .where(FILE_INFO.WORKSPACE_ID.eq(share.getWorkspaceId()))
                    .and(FILE_INFO.IS_DELETED.eq(false))
                    .and(FILE_INFO.ID.in(ancestorsToVerify)));
            if (aliveCount == ancestorsToVerify.size()) {
                return target;
            }
            throw new BusinessException(I18nUtils.getMessage("share.file.not.in.share"));
        }

        // 兼容兜底：若极个别历史脏行未初始化 tree_path，回退父链遍历
        FileInfo current = target;
        Set<String> visited = new HashSet<>();
        while (current != null && visited.add(current.getId())) {
            if (shareIdSet.contains(current.getId())) {
                return target;
            }
            if (StringUtils.isEmpty(current.getParentId())) {
                break;
            }
            current = fileInfoService.getOne(new QueryWrapper()
                    .where(FILE_INFO.ID.eq(current.getParentId()))
                    .and(FILE_INFO.WORKSPACE_ID.eq(share.getWorkspaceId()))
                    .and(FILE_INFO.IS_DELETED.eq(false)));
        }

        throw new BusinessException(I18nUtils.getMessage("share.file.not.in.share"));
    }

    private CreateFileShareAccessRecordCmd buildAccessRecordCmd(String shareId) {
        String ip = safeGetClientIp();
        String address = "";
        String browser = "";
        String os = "";
        try {
            address = Ip2RegionUtils.search(ip);
            browser = IpUtils.getBrowser();
            os = IpUtils.getOs();
        } catch (Exception ex) {
            log.debug("[Share] Access client metadata unavailable outside HTTP thread: {}", ex.getMessage());
        }
        CreateFileShareAccessRecordCmd cmd = new CreateFileShareAccessRecordCmd();
        cmd.setShareId(shareId);
        cmd.setAccessIp(ip);
        cmd.setAccessAddress(address);
        cmd.setBrowser(browser);
        cmd.setOs(os);
        return cmd;
    }

    private String safeGetClientIp() {
        try {
            String ip = IpUtils.getIpAddr();
            return StrUtil.isNotBlank(ip) ? ip : "127.0.0.1";
        } catch (Exception ex) {
            return "127.0.0.1";
        }
    }

    private void scheduleCacheInvalidationAfterCommit(List<String> shareIds, String reason) {
        if (CollUtil.isEmpty(shareIds)) {
            return;
        }
        Runnable action = () -> shareIds.forEach(id -> shareMetadataCacheService.invalidate(id, reason));
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }
}
