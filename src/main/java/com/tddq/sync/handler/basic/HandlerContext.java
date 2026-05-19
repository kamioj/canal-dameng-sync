package com.tddq.sync.handler.basic;

import com.tddq.sync.database.dameng.DamengIdentifier;

import java.sql.Connection;

/**
 * 处理器上下文
 * 包含处理器执行所需的环境信息
 */
public class HandlerContext {
    private final Connection connection;
    private final String tableName;

    public HandlerContext(Connection connection, String tableName) {
        this.connection = connection;
        this.tableName = DamengIdentifier.convert(tableName);
    }

    public Connection getConnection() {
        return connection;
    }

    public String getTableName() {
        return tableName;
    }
}
