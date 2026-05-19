package com.tddq.sync.sync.incremental;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.database.dameng.DamengColumnCache;
import com.tddq.sync.database.dameng.PrimaryKeyCache;
import com.tddq.sync.handler.delete.DeleteSqlBuilder;
import com.tddq.sync.handler.insert.InsertSqlBuilder;
import com.tddq.sync.handler.update.UpdateSqlBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DDL 事件缓存清除监听器
 * 当表结构发生变更时，自动清除相关的主键缓存和 SQL 模板缓存
 */
public class CacheInvalidationDdlListener implements DdlEventListener {
    private static final Logger logger = LoggerFactory.getLogger(CacheInvalidationDdlListener.class);

    @Override
    public void onDdlEvent(String schemaName, String tableName, CanalEntry.EventType eventType, String sql) {
        if (tableName == null || tableName.isEmpty()) {
            logger.debug("DDL 事件无表名，跳过缓存清除: eventType={}, sql={}", eventType, sql);
            return;
        }

        String upperTableName = tableName.toUpperCase();
        logger.info("检测到 DDL 事件，清除表 {} 的缓存: eventType={}", upperTableName, eventType);

        // 清除主键缓存
        PrimaryKeyCache.getInstance().invalidate(upperTableName);

        // 清除列缓存
        DamengColumnCache.getInstance().invalidate(upperTableName);

        // 清除 SQL 模板缓存
        InsertSqlBuilder.invalidateByTable(upperTableName);
        UpdateSqlBuilder.invalidateByTable(upperTableName);
        DeleteSqlBuilder.invalidateByTable(upperTableName);

        logger.info("表 {} 的所有缓存已清除（主键、列、SQL模板）", upperTableName);
    }
}
