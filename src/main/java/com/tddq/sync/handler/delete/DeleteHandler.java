package com.tddq.sync.handler.delete;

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
 * DELETE操作处理器
 */
public class DeleteHandler extends AbstractDataHandler {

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
            logger.warn("表 {} 没有主键，DELETE 操作可能不准确", tableName);
            if (!rowChange.getRowDatasList().isEmpty()) {
                CanalEntry.RowData sampleRow = rowChange.getRowDatasList().get(0);
                List<CanalEntry.Column> beforeColumns = sampleRow.getBeforeColumnsList();
                if (containsColumn(beforeColumns, "id")) {
                    primaryKeys = new ArrayList<>();
                    primaryKeys.add("id");
                    logger.info("表 {} 无主键，使用 id 列作为 WHERE 条件", tableName);
                } else {
                    // 获取达梦目标表的列集合，过滤掉不存在的列
                    Set<String> targetColumns = DamengColumnCache.getInstance()
                            .getColumns(context.getConnection(), tableName);
                    List<CanalEntry.Column> filteredBefore = filterColumns(beforeColumns, targetColumns, tableName);
                    primaryKeys = extractAllColumnNames(filteredBefore);
                }
            }
        }

        // 构建DELETE SQL
        DeleteSqlBuilder sqlBuilder = new DeleteSqlBuilder();
        String sql = sqlBuilder.buildDeleteSql(tableName, primaryKeys);
        List<List<Object>> paramsList = new ArrayList<>();

        for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {
            List<CanalEntry.Column> columns = rowData.getBeforeColumnsList();
            List<Object> params = new ArrayList<>();

            // 按照主键顺序收集参数值（使用大小写不敏感比较）
            for (String pk : primaryKeys) {
                for (CanalEntry.Column col : columns) {
                    if (pk.equalsIgnoreCase(col.getName())) {
                        params.add(convertValue(col));
                        break;
                    }
                }
            }
            paramsList.add(params);
        }

        if (!paramsList.isEmpty()) {
            logger.debug("DELETE: sql={}, rows={}", sql, paramsList.size());
            DamengSqlExecutor.executeBatch(context.getConnection(), sql, paramsList);
        }

        logger.debug("DELETE: table={}, rows={}", tableName, rowChange.getRowDatasList().size());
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

