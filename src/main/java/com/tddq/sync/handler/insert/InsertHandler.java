package com.tddq.sync.handler.insert;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.database.dameng.DamengColumnCache;
import com.tddq.sync.database.dameng.DamengSqlExecutor;
import com.tddq.sync.handler.basic.AbstractDataHandler;
import com.tddq.sync.handler.basic.HandlerContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * INSERT操作处理器
 */
public class InsertHandler extends AbstractDataHandler {

    @Override
    public void handle(CanalEntry.Entry entry, CanalEntry.RowChange rowChange, HandlerContext context) throws Exception {
        String entryTableName = context.getTableName();

        // 检查表是否存在
        if (!checkTableExists(context)) {
            return;
        }

        // 构建INSERT SQL
        InsertSqlBuilder sqlBuilder = new InsertSqlBuilder();

        // 获取达梦目标表的列集合，用于过滤源表中不存在的列
        Set<String> targetColumns = DamengColumnCache.getInstance()
                .getColumns(context.getConnection(), entryTableName);

        String sql = null;
        List<List<Object>> paramsList = new ArrayList<>();

        for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {
            List<CanalEntry.Column> columns = rowData.getAfterColumnsList();

            // 过滤掉达梦目标表中不存在的列
            List<CanalEntry.Column> filteredColumns = filterColumns(columns, targetColumns, entryTableName);
            if (filteredColumns.isEmpty()) {
                logger.warn("INSERT: 表 {} 所有列都不存在于目标表，跳过此行", entryTableName);
                continue;
            }

            if (sql == null) {
                sql = sqlBuilder.build(entryTableName, filteredColumns);
            }
            paramsList.add(extractColumnValues(filteredColumns));
        }

        if (sql != null && !paramsList.isEmpty()) {
            logger.debug("INSERT: sql={}, rows={}", sql, paramsList.size());
            DamengSqlExecutor.executeBatch(context.getConnection(), sql, paramsList);
        }

        logger.debug("INSERT: table={}, rows={}", entryTableName, rowChange.getRowDatasList().size());
    }

    /**
     * 提取列值
     */
    private List<Object> extractColumnValues(List<CanalEntry.Column> columns) {
        List<Object> values = new ArrayList<>();
        for (CanalEntry.Column col : columns) {
            values.add(convertValue(col));
        }
        return values;
    }
}

