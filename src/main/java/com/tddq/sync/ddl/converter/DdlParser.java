package com.tddq.sync.ddl.converter;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * DDL解析器
 * 用于从DDL语句中提取索引、主键等信息
 */
public class DdlParser {
    
    /**
     * 索引信息
     */
    public static class IndexInfo {
        private String name;
        private String columns;
        private boolean isUnique;
        
        public IndexInfo(String name, String columns, boolean isUnique) {
            this.name = name;
            this.columns = columns;
            this.isUnique = isUnique;
        }
        
        public String getName() {
            return name;
        }
        
        public String getColumns() {
            return columns;
        }
        
        public boolean isUnique() {
            return isUnique;
        }
    }
    
    /**
     * 从 MySQL CREATE TABLE 语句中提取索引信息
     */
    public static List<IndexInfo> extractIndexes(String mysqlDDL) {
        List<IndexInfo> indexes = new ArrayList<>();
        
        // 匹配 KEY index_name (column) 或 UNIQUE KEY index_name (column)
        // 也匹配 KEY (column) 的情况
        // 忽略 USING BTREE/USING HASH 等后缀
        Pattern pattern = Pattern.compile(
            "(?i)(UNIQUE\\s+)?KEY\\s+(?:`)?(\\w+)(?:`)?\\s*\\(([^)]+)\\)(?:\\s+USING\\s+\\w+)?",
            Pattern.CASE_INSENSITIVE
        );
        
        Matcher matcher = pattern.matcher(mysqlDDL);
        while (matcher.find()) {
            boolean isUnique = matcher.group(1) != null && matcher.group(1).trim().toUpperCase().contains("UNIQUE");
            String indexName = matcher.group(2);
            String columns = matcher.group(3).trim();
            
            // 清理列名中的反引号
            columns = columns.replaceAll("`", "");
            
            indexes.add(new IndexInfo(indexName.toUpperCase(), columns.toUpperCase(), isUnique));
        }
        
        return indexes;
    }
    
    /**
     * 构建 CREATE INDEX SQL 语句
     */
    public static String buildCreateIndexSql(String tableName, IndexInfo index) {
        StringBuilder sql = new StringBuilder();
        if (index.isUnique()) {
            sql.append("CREATE UNIQUE INDEX ");
        } else {
            sql.append("CREATE INDEX ");
        }
        sql.append(index.getName()).append(" ON ").append(tableName.toUpperCase());
        sql.append(" (").append(index.getColumns()).append(")");
        return sql.toString();
    }
}

