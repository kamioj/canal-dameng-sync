package com.tddq.sync.handler.update;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.database.dameng.DamengColumnCache;
import com.tddq.sync.database.dameng.DamengSqlExecutor;
import com.tddq.sync.database.dameng.PrimaryKeyCache;
import com.tddq.sync.handler.basic.AbstractDataHandler;
import com.tddq.sync.handler.basic.HandlerContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * UPDATE操作处理器
 */
public class UpdateHandler extends AbstractDataHandler {

    @Override
    public void handle(CanalEntry.Entry entry, CanalEntry.RowChange rowChange, HandlerContext context) throws Exception {
        String tableName = context.getTableName();

        // 检查表是否存在
        if (!checkTableExists(context)) {
            return;
        }

        // 获取主键列
        List<String> primaryKeys = PrimaryKeyCache.getInstance().getPrimaryKeys(context.getConnection(), tableName);

        // 如果没有主键，使用回退策略
        if (primaryKeys.isEmpty()) {
            logger.warn("表 {} 没有主键，UPDATE 操作可能不准确", tableName);
            if (!rowChange.getRowDatasList().isEmpty()) {
                CanalEntry.RowData sampleRow = rowChange.getRowDatasList().get(0);
                List<CanalEntry.Column> beforeColumns = sampleRow.getBeforeColumnsList();
                List<CanalEntry.Column> afterColumns = sampleRow.getAfterColumnsList();
                if (containsColumn(beforeColumns, "id") || containsColumn(afterColumns, "id")) {
                    primaryKeys = new ArrayList<>();
                    primaryKeys.add("id");
                    logger.info("表 {} 无主键，使用 id 列作为 WHERE 条件", tableName);
                } else {
                    primaryKeys = extractAllColumnNames(beforeColumns);
                }
            }
        }

        // 获取达梦目标表的列集合，用于过滤源表中不存在的列
        Set<String> targetColumns = DamengColumnCache.getInstance()
                .getColumns(context.getConnection(), tableName);

        // 构建UPDATE SQL
        UpdateSqlBuilder sqlBuilder = new UpdateSqlBuilder();
        PrimaryKeyResolver pkResolver = new PrimaryKeyResolver();

        String sql = null;
        List<List<Object>> paramsList = new ArrayList<>();

        for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {
            List<CanalEntry.Column> beforeColumns = rowData.getBeforeColumnsList();
            List<CanalEntry.Column> afterColumns = rowData.getAfterColumnsList();

            // 过滤掉达梦目标表中不存在的列
            List<CanalEntry.Column> filteredAfter = filterColumns(afterColumns, targetColumns, tableName);
            List<CanalEntry.Column> filteredBefore = filterColumns(beforeColumns, targetColumns, tableName);

            if (filteredAfter.isEmpty()) {
                logger.warn("UPDATE: 表 {} 所有列都不存在于目标表，跳过此行", tableName);
                continue;
            }

            // 检查是否有非主键列需要更新（SET子句不能为空）
            boolean hasNonPkColumn = false;
            for (CanalEntry.Column col : filteredAfter) {
                if (!pkResolver.isPrimaryKey(col.getName(), primaryKeys)) {
                    hasNonPkColumn = true;
                    break;
                }
            }
            if (!hasNonPkColumn) {
                logger.debug("UPDATE: 表 {} 过滤后仅剩主键列，无需更新，跳过此行", tableName);
                continue;
            }

            if (sql == null) {
                sql = sqlBuilder.build(tableName, filteredAfter, primaryKeys);
            }
            List<Object> params = new ArrayList<>();

            // 收集非主键列的值（用于 SET 子句）
            for (CanalEntry.Column col : filteredAfter) {
                if (!pkResolver.isPrimaryKey(col.getName(), primaryKeys)) {
                    params.add(convertValue(col));
                }
            }

            // 收集主键列的值（用于 WHERE 子句，按照主键顺序）
            for (String pk : primaryKeys) {
                for (CanalEntry.Column col : filteredBefore) {
                    if (pk.equalsIgnoreCase(col.getName())) {
                        params.add(convertValue(col));
                        break;
                    }
                }
            }
            paramsList.add(params);
        }

        if (sql != null && !paramsList.isEmpty()) {
            logger.debug("UPDATE: sql={}, rows={}", sql, paramsList.size());
            DamengSqlExecutor.executeBatch(context.getConnection(), sql, paramsList);
        }

        logger.debug("UPDATE: table={}, rows={}", tableName, rowChange.getRowDatasList().size());
    }

    /**
     * 提取所有列名（用于没有主键的情况）
     */
    private List<String> extractAllColumnNames(List<CanalEntry.Column> columns) {
        List<String> names = new ArrayList<>();
        for (CanalEntry.Column col : columns) {
            names.add(col.getName());
        }
        return names;
    }

    /**
     * 判断是否包含指定列名
     */
    private boolean containsColumn(List<CanalEntry.Column> columns, String targetName) {
        for (CanalEntry.Column col : columns) {
            if (col.getName().equalsIgnoreCase(targetName)) {
                return true;
            }
        }
        return false;
    }
}

