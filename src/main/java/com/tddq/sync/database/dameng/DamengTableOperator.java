package com.tddq.sync.database.dameng;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 达梦表操作器
 * 提供表相关的操作，如检查表是否存在、获取主键等
 */
public class DamengTableOperator {
    private static final Logger logger = LoggerFactory.getLogger(DamengTableOperator.class);
    
    /**
     * 检查表是否存在
     */
    public static boolean tableExists(Connection conn, String schema, String tableName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM USER_TABLES WHERE TABLE_NAME = ?";
        logger.debug("检查表是否存在 schema={}, table={}", schema, tableName);
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    boolean exists = rs.getInt(1) > 0;
                    logger.debug("表存在检查结果 schema={}, table={}, exists={}", schema, tableName, exists);
                    return exists;
                }
            }
        } catch (SQLException e) {
            logger.error("检查表是否存在失败 schema={}, table={}", schema, tableName, e);
            throw e;
        }
        logger.debug("表存在检查结果 schema={}, table={}, exists={}", schema, tableName, false);
        return false;
    }
    
    /**
     * 获取表的主键列
     */
    public static List<String> getPrimaryKeys(Connection conn, String tableName) throws SQLException {
        // 使用LinkedHashSet保持顺序并去重
        Set<String> keySet = new LinkedHashSet<>();
        String sql = "SELECT cc.COLUMN_NAME FROM USER_CONS_COLUMNS cc " +
                "JOIN USER_CONSTRAINTS c ON cc.CONSTRAINT_NAME = c.CONSTRAINT_NAME AND cc.OWNER = c.OWNER " +
                "WHERE c.TABLE_NAME = ? AND c.CONSTRAINT_TYPE = 'P' " +
                "ORDER BY cc.POSITION";
        logger.debug("查询表主键 table={}", tableName);
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    if (columnName != null) {
                        keySet.add(columnName);
                    }
                }
            }
        } catch (SQLException e) {
            logger.error("查询表主键失败 table={}", tableName, e);
            throw e;
        }
        List<String> keys = new ArrayList<>(keySet);
        logger.debug("查询表主键结果 table={}, keys={}", tableName, keys);
        return keys;
    }
    
    /**
     * 外键约束信息
     */
    public static class ForeignKeyInfo {
        private String constraintName;
        private String tableName;
        private List<String> columnNames;
        private String referencedTableName;
        private List<String> referencedColumnNames;
        
        public ForeignKeyInfo(String constraintName, String tableName, List<String> columnNames,
                             String referencedTableName, List<String> referencedColumnNames) {
            this.constraintName = constraintName;
            this.tableName = tableName;
            this.columnNames = columnNames;
            this.referencedTableName = referencedTableName;
            this.referencedColumnNames = referencedColumnNames;
        }
        
        public String getConstraintName() { return constraintName; }
        public String getTableName() { return tableName; }
        public List<String> getColumnNames() { return columnNames; }
        public String getReferencedTableName() { return referencedTableName; }
        public List<String> getReferencedColumnNames() { return referencedColumnNames; }
        
        @Override
        public String toString() {
            return String.format("FK[%s]: %s(%s) -> %s(%s)", 
                constraintName, tableName, String.join(",", columnNames),
                referencedTableName, String.join(",", referencedColumnNames));
        }
    }
    
    /**
     * 获取表的外键约束信息
     */
    public static List<ForeignKeyInfo> getForeignKeys(Connection conn, String tableName) throws SQLException {
        List<ForeignKeyInfo> foreignKeys = new ArrayList<>();
        String sql = "SELECT " +
                "    c.CONSTRAINT_NAME, " +
                "    c.TABLE_NAME, " +
                "    rc.TABLE_NAME AS R_TABLE_NAME, " +
                "    cc.COLUMN_NAME, " +
                "    cc.POSITION " +
                "FROM USER_CONSTRAINTS c " +
                "JOIN USER_CONS_COLUMNS cc ON c.CONSTRAINT_NAME = cc.CONSTRAINT_NAME " +
                "LEFT JOIN USER_CONSTRAINTS rc ON c.R_CONSTRAINT_NAME = rc.CONSTRAINT_NAME AND c.OWNER = rc.OWNER " +
                "WHERE c.TABLE_NAME = ? AND c.CONSTRAINT_TYPE = 'R' " +
                "ORDER BY c.CONSTRAINT_NAME, cc.POSITION";
        logger.debug("查询表外键 table={}", tableName);
        
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                Map<String, ForeignKeyInfo> fkMap = new HashMap<>();
                
                while (rs.next()) {
                    String constraintName = rs.getString("CONSTRAINT_NAME");
                    String refTableName = rs.getString("R_TABLE_NAME");
                    String columnName = rs.getString("COLUMN_NAME");
                    
                    ForeignKeyInfo fk = fkMap.get(constraintName);
                    if (fk == null) {
                        List<String> refColumns = getPrimaryKeys(conn, refTableName);
                        fk = new ForeignKeyInfo(constraintName, tableName, new ArrayList<>(), 
                                               refTableName, refColumns);
                        fkMap.put(constraintName, fk);
                    }
                    fk.getColumnNames().add(columnName);
                }
                
                foreignKeys.addAll(fkMap.values());
            }
        } catch (SQLException e) {
            logger.error("查询表外键失败 table={}", tableName, e);
            throw e;
        }

        logger.debug("查询表外键结果 table={}, fks={}", tableName, foreignKeys);
        return foreignKeys;
    }
    
    /**
     * 根据约束名称获取外键信息
     */
    public static ForeignKeyInfo getForeignKeyByConstraintName(Connection conn, String constraintName) throws SQLException {
        String sql = "SELECT " +
                "    c.TABLE_NAME, " +
                "    rc.TABLE_NAME AS R_TABLE_NAME, " +
                "    cc.COLUMN_NAME, " +
                "    cc.POSITION " +
                "FROM USER_CONSTRAINTS c " +
                "JOIN USER_CONS_COLUMNS cc ON c.CONSTRAINT_NAME = cc.CONSTRAINT_NAME " +
                "LEFT JOIN USER_CONSTRAINTS rc ON c.R_CONSTRAINT_NAME = rc.CONSTRAINT_NAME AND c.OWNER = rc.OWNER " +
                "WHERE c.CONSTRAINT_NAME = ? AND c.CONSTRAINT_TYPE = 'R' " +
                "ORDER BY cc.POSITION";
        logger.debug("根据约束名查询外键 constraint={}", constraintName);
        
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, constraintName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                List<String> columnNames = new ArrayList<>();
                String tableName = null;
                String refTableName = null;
                
                while (rs.next()) {
                    if (tableName == null) {
                        tableName = rs.getString("TABLE_NAME");
                        refTableName = rs.getString("R_TABLE_NAME");
                    }
                    columnNames.add(rs.getString("COLUMN_NAME"));
                }
                
                if (tableName != null) {
                    List<String> refColumns = getPrimaryKeys(conn, refTableName);
                    ForeignKeyInfo info = new ForeignKeyInfo(constraintName, tableName, columnNames, refTableName, refColumns);
                    logger.debug("根据约束名查询到外键 {}", info);
                    return info;
                }
            }
        } catch (SQLException e) {
            logger.error("依据约束名查询外键失败 constraint={}", constraintName, e);
            throw e;
        }
        
        logger.debug("未查询到外键 constraint={}", constraintName);
        return null;
    }
}

