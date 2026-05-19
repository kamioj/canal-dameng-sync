package com.tddq.sync.ddl.strategy;

import com.tddq.sync.ddl.converter.DdlConverter;
import com.tddq.sync.ddl.converter.MysqlToDamengConverter;
import com.tddq.sync.ddl.executor.DamengDdlExecutor;
import com.tddq.sync.ddl.executor.DdlExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 默认DDL策略
 * 同步表结构到目标数据库
 */
public class DefaultDdlStrategy implements DdlStrategy {
    private static final Logger logger = LoggerFactory.getLogger(DefaultDdlStrategy.class);
    
    private final DdlConverter ddlConverter;
    private final DdlExecutor ddlExecutor;
    
    public DefaultDdlStrategy() {
        this.ddlConverter = new MysqlToDamengConverter();
        this.ddlExecutor = new DamengDdlExecutor();
    }
    
    @Override
    public void syncTableStructure(Connection mysqlConn, Connection damengConn, String tableName) throws Exception {
        // 获取 MySQL 表结构
        String createTableSql = getMysqlCreateTableSql(mysqlConn, tableName);
        
        // 检查达梦表是否存在
        if (ddlExecutor.tableExists(damengConn, tableName)) {
            // 表已存在，对比并补齐缺少的列
            alignColumns(mysqlConn, damengConn, tableName);
            return;
        }
        
        // 转换DDL
        String damengDdl = ddlConverter.convert(createTableSql, tableName);
        
        // 创建达梦表
        ddlExecutor.executeCreateTable(damengConn, tableName, damengDdl);
    }
    
    @Override
    public boolean tableExists(Connection damengConn, String tableName) throws Exception {
        return ddlExecutor.tableExists(damengConn, tableName);
    }
    
    /**
     * 对比 MySQL 与达梦的列差异，自动补齐达梦缺少的列
     */
    private void alignColumns(Connection mysqlConn, Connection damengConn, String tableName) throws SQLException {
        // 获取 MySQL 列信息
        List<MysqlColumnInfo> mysqlColumns = getMysqlColumnInfos(mysqlConn, tableName);

        // 获取达梦已有列名（大写）
        Set<String> damengColumnNames = getDamengColumnNames(damengConn, tableName);

        // 找出缺少的列
        List<MysqlColumnInfo> missingColumns = new ArrayList<>();
        for (MysqlColumnInfo col : mysqlColumns) {
            if (!damengColumnNames.contains(col.name.toUpperCase())) {
                missingColumns.add(col);
            }
        }

        if (missingColumns.isEmpty()) {
            logger.debug("表 {} 已存在且列结构一致，无需补齐", tableName);
            return;
        }

        logger.info("表 {} 已存在，发现 {} 个缺少的列，开始补齐: {}", tableName, missingColumns.size(),
                missingColumns);

        MysqlToDamengConverter alterConverter = new MysqlToDamengConverter();
        for (MysqlColumnInfo col : missingColumns) {
            // 构造 MySQL ALTER TABLE ADD COLUMN 语句
            String mysqlAlterSql = buildMysqlAlterAddColumn(tableName, col);
            // 转换为达梦 DDL
            String damengAlterSql = alterConverter.convertAlterTable(mysqlAlterSql, tableName);
            if (damengAlterSql == null || damengAlterSql.isEmpty()) {
                logger.warn("表 {} 列 {} 的 ALTER TABLE 转换失败，跳过", tableName, col.name);
                continue;
            }
            try (Statement stmt = damengConn.createStatement()) {
                stmt.execute(damengAlterSql);
                logger.info("表 {} 补齐列 {} 成功: {}", tableName, col.name, damengAlterSql);
            } catch (SQLException e) {
                String errorMsg = e.getMessage();
                if (errorMsg != null && (errorMsg.contains("已存在") || errorMsg.contains("already exists"))) {
                    logger.debug("表 {} 列 {} 已存在，跳过", tableName, col.name);
                } else {
                    logger.error("表 {} 补齐列 {} 失败: {}", tableName, col.name, damengAlterSql, e);
                }
            }
        }
    }

    /**
     * MySQL 列信息
     */
    private static class MysqlColumnInfo {
        final String name;
        final String columnType;  // e.g. varchar(50), int(11), decimal(10,2)
        final boolean nullable;
        final String defaultValue;

        MysqlColumnInfo(String name, String columnType, boolean nullable, String defaultValue) {
            this.name = name;
            this.columnType = columnType;
            this.nullable = nullable;
            this.defaultValue = defaultValue;
        }

        @Override
        public String toString() {
            return name;
        }
    }

    /**
     * 获取 MySQL 表的列信息
     */
    private List<MysqlColumnInfo> getMysqlColumnInfos(Connection conn, String tableName) throws SQLException {
        List<MysqlColumnInfo> columns = new ArrayList<>();
        String sql = "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT " +
                "FROM INFORMATION_SCHEMA.COLUMNS " +
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? " +
                "ORDER BY ORDINAL_POSITION";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    columns.add(new MysqlColumnInfo(
                            rs.getString("COLUMN_NAME"),
                            rs.getString("COLUMN_TYPE"),
                            "YES".equalsIgnoreCase(rs.getString("IS_NULLABLE")),
                            rs.getString("COLUMN_DEFAULT")
                    ));
                }
            }
        }
        return columns;
    }

    /**
     * 获取达梦表的列名集合（大写）
     */
    private Set<String> getDamengColumnNames(Connection conn, String tableName) throws SQLException {
        Set<String> columns = new HashSet<>();
        String sql = "SELECT COLUMN_NAME FROM USER_TAB_COLUMNS WHERE TABLE_NAME = ?";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME").toUpperCase());
                }
            }
        }
        return columns;
    }

    /**
     * 构造 MySQL ALTER TABLE ADD COLUMN 语句
     */
    private String buildMysqlAlterAddColumn(String tableName, MysqlColumnInfo col) {
        StringBuilder sb = new StringBuilder("ALTER TABLE `");
        sb.append(tableName).append("` ADD COLUMN `").append(col.name).append("` ").append(col.columnType);
        if (col.nullable) {
            sb.append(" DEFAULT NULL");
        } else {
            sb.append(" NOT NULL");
            if (col.defaultValue != null) {
                sb.append(" DEFAULT '").append(col.defaultValue).append("'");
            }
        }
        return sb.toString();
    }

    /**
     * 获取 MySQL 表的 CREATE TABLE SQL
     */
    private String getMysqlCreateTableSql(Connection conn, String tableName) throws SQLException {
        String sql = "SHOW CREATE TABLE `" + tableName + "`";
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                return rs.getString("Create Table");
            }
        }
        throw new SQLException("无法获取表 " + tableName + " 的创建语句");
    }
}

