package com.tddq.sync.sync.incremental;

import com.alibaba.otter.canal.protocol.CanalEntry;

/**
 * Canal DDL 事件监听器
 */
public interface DdlEventListener {
    /**
     * 处理 DDL 事件
     *
     * @param schemaName Canal Entry 中的库名
     * @param tableName  Canal Entry 中的表名（可能为空）
     * @param eventType  DDL 对应的 Canal 事件类型
     * @param sql        原始 SQL
     */
    void onDdlEvent(String schemaName, String tableName, CanalEntry.EventType eventType, String sql);
}

