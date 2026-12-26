-- M1 Migration: Materialized path (tree_path) and composite prefix index on file_info
SET NAMES utf8mb4;

ALTER TABLE `file_info`
  ADD COLUMN `tree_path` VARCHAR(768) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '/'
    COMMENT '物化祖先路径：/{rootId}/.../{selfId}/' AFTER `parent_id`,
  ADD INDEX `idx_workspace_treepath` (`workspace_id`, `is_deleted`, `tree_path`);
