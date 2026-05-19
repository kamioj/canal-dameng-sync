package com.tddq.sync.database.dameng;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * 达梦SQL执行器
 * 提供SQL执行相关的方法
 */
public class DamengSqlExecutor {
    
    /**
     * 执行更新
     */
    public static void executeUpdate(Connection conn, String sql, List<Object> params) throws SQLException {
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            if (params != null) {
                for (int i = 0; i < params.size(); i++) {
                    stmt.setObject(i + 1, params.get(i));
                }
            }
            stmt.executeUpdate();
        }
    }
    
    /**
     * 执行删除
     */
    public static void executeDelete(Connection conn, String sql, List<Object> params) throws SQLException {
        executeUpdate(conn, sql, params);
    }

    /**
     * 批量执行SQL（使用addBatch/executeBatch）
     * 将多行参数合并为一个批次执行，大幅减少网络往返开销
     *
     * @param conn   数据库连接
     * @param sql    SQL模板（所有行共用）
     * @param paramsList 每行的参数列表
     */
    public static void executeBatch(Connection conn, String sql, List<List<Object>> paramsList) throws SQLException {
        if (paramsList == null || paramsList.isEmpty()) {
            return;
        }
        if (paramsList.size() == 1) {
            executeUpdate(conn, sql, paramsList.get(0));
            return;
        }
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            for (List<Object> params : paramsList) {
                if (params != null) {
                    for (int i = 0; i < params.size(); i++) {
                        stmt.setObject(i + 1, params.get(i));
                    }
                }
                stmt.addBatch();
            }
            stmt.executeBatch();
        }
    }
}

