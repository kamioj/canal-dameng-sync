package com.tddq.sync.ddl.executor;

import com.tddq.sync.ddl.converter.DdlParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * 达梦数据库DDL执行器
 */
public class DamengDdlExecutor implements DdlExecutor {
    private static final Logger logger = LoggerFactory.getLogger(DamengDdlExecutor.class);
    
    @Override
    public void executeCreateTable(Connection conn, String tableName, String ddl) throws SQLException {
        // 提取索引定义（在转换之前）
        List<DdlParser.IndexInfo> indexes = DdlParser.extractIndexes(ddl);
        
        logger.info("创建表 {} 的 DDL: {}", tableName, ddl);
        
        try (Statement stmt = conn.createStatement()) {
            // 1. 创建表
            stmt.execute(ddl);
            logger.info("表 {} 创建成功", tableName);
            
            // 2. 创建索引（如果有）
            if (!indexes.isEmpty()) {
                for (DdlParser.IndexInfo index : indexes) {
                    try {
                        // 先检查索引是否已存在
                        if (indexExists(conn, index.getName())) {
                            logger.debug("索引 {} 已存在，跳过创建", index.getName());
                            continue;
                        }
                        String indexSql = DdlParser.buildCreateIndexSql(tableName, index);
                        logger.debug("创建索引: {}", indexSql);
                        stmt.execute(indexSql);
                        logger.debug("索引 {} 创建成功", index.getName());
                    } catch (SQLException e) {
                        // 索引可能已存在或其他错误，记录警告但不中断流程
                        String errorMsg = e.getMessage();
                        if (errorMsg != null && (errorMsg.contains("已存在") || errorMsg.contains("already exists"))) {
                            logger.debug("索引 {} 已存在，跳过创建", index.getName());
                        } else {
                            logger.warn("创建索引 {} 失败: {}", index.getName(), errorMsg);
                        }
                    }
                }
            }
        }
    }
    
    @Override
    public boolean tableExists(Connection conn, String tableName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM USER_TABLES WHERE TABLE_NAME = ?";
        try (java.sql.PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (java.sql.ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) > 0;
                }
            }
        }
        return false;
    }
    
    @Override
    public boolean indexExists(Connection conn, String indexName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM USER_INDEXES WHERE INDEX_NAME = ?";
        try (java.sql.PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, indexName.toUpperCase());
            try (java.sql.ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) > 0;
                }
            }
        }
        return false;
    }
}

