package com.tddq.sync.sync.incremental;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.database.dameng.DamengColumnCache;
import com.tddq.sync.ddl.converter.MysqlToDamengConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.Statement;

/**
 * DDL 事件转发监听器
 * 收到 Canal DDL 事件时，将 ALTER TABLE 等 DDL 直接转换并在达梦执行。
 * 直接使用 Canal 提供的原始 SQL 进行转换，不回读 MySQL 表结构，避免脏读。
 */
public class DdlForwardingListener implements DdlEventListener {
    private static final Logger logger = LoggerFactory.getLogger(DdlForwardingListener.class);

    private final MysqlToDamengConverter converter = new MysqlToDamengConverter();

    @Override
    public void onDdlEvent(String schemaName, String tableName, CanalEntry.EventType eventType, String sql) {
        if (sql == null || sql.isEmpty()) {
            return;
        }

        String upperSql = sql.trim().toUpperCase();

        // 仅处理 ALTER TABLE 语句（ADD COLUMN / DROP COLUMN / MODIFY COLUMN）
        if (!upperSql.startsWith("ALTER")) {
            logger.debug("非 ALTER 语句，跳过 DDL 转发: eventType={}, sql={}", eventType, sql);
            return;
        }

        // 跳过 ALTER TABLE ... ADD INDEX / ADD PRIMARY KEY / ADD UNIQUE 等非列操作
        // 这些操作中不包含列定义的数据类型，convertAlterTable 会正确忽略
        try {
            String damengDdl = converter.convertAlterTable(sql, tableName);

            if (damengDdl == null || damengDdl.isEmpty()) {
                logger.warn("ALTER TABLE DDL 转换结果为空，跳过执行: table={}, sql={}", tableName, sql);
                return;
            }

            // 在达梦执行转换后的 DDL（可能包含多条语句，如 CHANGE COLUMN 拆分为 RENAME + MODIFY）
            try (Connection conn = ConnectionManager.getDamengConnection();
                 Statement stmt = conn.createStatement()) {
                String[] statements = damengDdl.split("\\n");
                for (String singleDdl : statements) {
                    singleDdl = singleDdl.trim();
                    if (!singleDdl.isEmpty()) {
                        stmt.execute(singleDdl);
                        logger.info("DDL 转发执行成功: table={}, 执行SQL=[{}]", tableName, singleDdl);
                    }
                }
                if (statements.length <= 1) {
                    logger.info("DDL 转发执行成功: table={}, 原始SQL=[{}], 转换后=[{}]", tableName, sql, damengDdl);
                } else {
                    logger.info("DDL 转发执行成功(多语句): table={}, 原始SQL=[{}]", tableName, sql);
                }
            }

            // 清除该表的列缓存（DDL 变更后列信息已过期）
            DamengColumnCache.getInstance().invalidate(tableName);

        } catch (Exception e) {
            // DDL 转发失败不应中断增量同步流程
            // 常见场景：列已存在（重复执行）、语法不兼容等
            String errorMsg = e.getMessage();
            if (errorMsg != null && (errorMsg.contains("已存在") || errorMsg.contains("already exists")
                    || errorMsg.contains("对象已存在") || errorMsg.contains("duplicate"))) {
                logger.info("DDL 转发跳过（目标对象已存在）: table={}, sql={}", tableName, sql);
            } else {
                logger.error("DDL 转发执行失败: table={}, sql={}", tableName, sql, e);
            }
        }
    }
}
