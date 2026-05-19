package com.tddq.sync.util;

import com.tddq.sync.database.dameng.PrimaryKeyCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 达梦数据库操作工具类
 */
public class DamengUtil {
    private static final Logger logger = LoggerFactory.getLogger(DamengUtil.class);

    /**
     * 检查表是否存在
     */
    public static boolean tableExists(Connection conn, String schema, String tableName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM USER_TABLES WHERE TABLE_NAME = ?";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) > 0;
                }
            }
        }
        return false;
    }

    /**
     * 检查索引是否存在
     */
    private static boolean indexExists(Connection conn, String indexName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM USER_INDEXES WHERE INDEX_NAME = ?";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, indexName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) > 0;
                }
            }
        }
        return false;
    }

    /**
     * 创建表（基于 MySQL 表结构）
     */
    public static void createTable(Connection conn, String tableName, String createSql) throws SQLException {
        // 提取索引定义（在转换之前）
        List<IndexInfo> indexes = extractIndexes(createSql);
        
        // 转换 MySQL DDL 到达梦 DDL（会移除索引定义）
        String damengSql = convertMysqlToDamengDDL(createSql, tableName);
        logger.info("创建表 {} 的 DDL: {}", tableName, damengSql);
        
        try (Statement stmt = conn.createStatement()) {
            // 1. 创建表
            stmt.execute(damengSql);
            logger.info("表 {} 创建成功", tableName);
            
            // 2. 创建索引（如果有）
            if (!indexes.isEmpty()) {
                for (IndexInfo index : indexes) {
                    try {
                        // 先检查索引是否已存在
                        if (indexExists(conn, index.name)) {
                            logger.debug("索引 {} 已存在，跳过创建", index.name);
                            continue;
                        }
                        String indexSql = buildCreateIndexSql(tableName, index);
                        logger.debug("创建索引: {}", indexSql);
                        stmt.execute(indexSql);
                        logger.debug("索引 {} 创建成功", index.name);
                    } catch (SQLException e) {
                        // 索引可能已存在或其他错误，记录警告但不中断流程
                        String errorMsg = e.getMessage();
                        if (errorMsg != null && (errorMsg.contains("已存在") || errorMsg.contains("already exists"))) {
                            logger.debug("索引 {} 已存在，跳过创建", index.name);
                        } else {
                            logger.warn("创建索引 {} 失败: {}", index.name, errorMsg);
                        }
                    }
                }
            }
        }
    }
    
    /**
     * 索引信息
     */
    private static class IndexInfo {
        String name;
        String columns;
        boolean isUnique;
        
        IndexInfo(String name, String columns, boolean isUnique) {
            this.name = name;
            this.columns = columns;
            this.isUnique = isUnique;
        }
    }
    
    /**
     * 从 MySQL CREATE TABLE 语句中提取索引信息
     */
    private static List<IndexInfo> extractIndexes(String mysqlDDL) {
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
    private static String buildCreateIndexSql(String tableName, IndexInfo index) {
        StringBuilder sql = new StringBuilder();
        if (index.isUnique) {
            sql.append("CREATE UNIQUE INDEX ");
        } else {
            sql.append("CREATE INDEX ");
        }
        sql.append(index.name).append(" ON \"").append(tableName.toUpperCase()).append("\"");
        sql.append(" (").append(index.columns).append(")");
        return sql.toString();
    }

    /**
     * SQL 关键字集合（用于识别哪些标识符不应该加引号）
     */
    private static final java.util.Set<String> SQL_KEYWORDS = java.util.Collections.unmodifiableSet(
        java.util.stream.Stream.of(
            // 数据类型
            "VARCHAR", "CHAR", "TEXT", "CLOB", "BLOB", "INT", "INTEGER", "BIGINT", "SMALLINT", 
            "TINYINT", "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL", "DATE", "TIME", 
            "TIMESTAMP", "DATETIME", "BOOLEAN", "BIT",
            // 约束关键字
            "PRIMARY", "KEY", "FOREIGN", "REFERENCES", "CONSTRAINT", "UNIQUE", "INDEX",
            "NOT", "NULL", "DEFAULT", "AUTO_INCREMENT", "IDENTITY", "COLLATE",
            // 其他关键字
            "CREATE", "TABLE", "ALTER", "DROP", "SELECT", "INSERT", "UPDATE", "DELETE",
            "FROM", "WHERE", "ON", "SET", "AS", "AND", "OR", "IN", "EXISTS", "LIKE",
            "ORDER", "BY", "GROUP", "HAVING", "LIMIT", "OFFSET", "UNION", "JOIN",
            "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "USING", "WITH"
        ).collect(java.util.stream.Collectors.toSet())
    );

    /**
     * 为 DDL 中的所有列名加引号（避免保留字问题）
     */
    private static String quoteColumnNamesInDDL(String ddl) {
        // 使用正则表达式匹配列名并加引号
        // 策略：匹配 CREATE TABLE ... ( ... ) 中的列定义，为列名加引号
        
        // 1. 为列定义中的列名加引号
        // 匹配模式：在 CREATE TABLE ... ( 和 ) 之间，匹配列定义
        // 列定义格式：列名 数据类型 [约束...]
        // 需要避免匹配关键字和已经加引号的列名
        
        // 找到 CREATE TABLE ... ( 的位置
        java.util.regex.Pattern tablePattern = java.util.regex.Pattern.compile(
            "CREATE\\s+TABLE\\s+[^(]*\\(",
            java.util.regex.Pattern.CASE_INSENSITIVE
        );
        java.util.regex.Matcher tableMatcher = tablePattern.matcher(ddl);
        if (tableMatcher.find()) {
            int tableStart = tableMatcher.end();
            // 找到对应的右括号（需要考虑嵌套括号）
            int depth = 1;
            int tableEnd = tableStart;
            for (int i = tableStart; i < ddl.length() && depth > 0; i++) {
                if (ddl.charAt(i) == '(') depth++;
                else if (ddl.charAt(i) == ')') depth--;
                if (depth == 0) {
                    tableEnd = i;
                    break;
                }
            }
            
            // 提取表定义内容
            String tableContent = ddl.substring(tableStart, tableEnd);
            String beforeTable = ddl.substring(0, tableStart);
            String afterTable = ddl.substring(tableEnd);
            
            // 在表定义内容中匹配列定义
            // 列定义模式：列名（可能已加引号） 数据类型 [约束...]
            // 匹配: 列名（字母数字下划线，可能已加引号）后面跟空格和数据类型关键字
            java.util.regex.Pattern colDefPattern = java.util.regex.Pattern.compile(
                "(^|,|\\s)(\"?)([A-Z_][A-Z0-9_]*)(\"?)\\s+([A-Z]+(?:\\s*\\([^)]+\\))?)",
                java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.MULTILINE
            );
            java.util.regex.Matcher colDefMatcher = colDefPattern.matcher(tableContent);
            StringBuffer colDefBuffer = new StringBuffer();
            while (colDefMatcher.find()) {
                String prefix = colDefMatcher.group(1);
                String quoteBefore = colDefMatcher.group(2);
                String colName = colDefMatcher.group(3);
                String quoteAfter = colDefMatcher.group(4);
                String dataType = colDefMatcher.group(5);
                
                // 如果已经加引号，跳过
                if (!quoteBefore.isEmpty() || !quoteAfter.isEmpty()) {
                    colDefMatcher.appendReplacement(colDefBuffer, colDefMatcher.group(0));
                    continue;
                }
                
                // 检查匹配到的标识符是否是 SQL 关键字
                // 如果是关键字（如 COLLATE、NOT、DEFAULT、PRIMARY、CONSTRAINT 等），不应该加引号
                if (SQL_KEYWORDS.contains(colName.toUpperCase())) {
                    // 是关键字，跳过不加引号
                    colDefMatcher.appendReplacement(colDefBuffer, colDefMatcher.group(0));
                    continue;
                }
                
                // 检查 dataType 是否是真正的数据类型
                // 真正的数据类型应该是：VARCHAR、CHAR、INT、BIGINT、DOUBLE、TIMESTAMP 等
                // 如果 dataType 不是数据类型关键字，说明匹配错误（可能是将关键字误认为数据类型），跳过
                java.util.Set<String> dataTypes = java.util.stream.Stream.of(
                    "VARCHAR", "CHAR", "TEXT", "CLOB", "BLOB", "INT", "INTEGER", "BIGINT", 
                    "SMALLINT", "TINYINT", "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL", 
                    "DATE", "TIME", "TIMESTAMP", "DATETIME", "BOOLEAN", "BIT"
                ).collect(java.util.stream.Collectors.toSet());
                
                // 提取数据类型名称（去掉括号部分，如 VARCHAR(64) -> VARCHAR）
                String dataTypeName = dataType.split("\\s*\\(")[0].trim().toUpperCase();
                if (!dataTypes.contains(dataTypeName)) {
                    // 不是数据类型，说明匹配错误，跳过
                    colDefMatcher.appendReplacement(colDefBuffer, colDefMatcher.group(0));
                    continue;
                }
                
                // 为列名加引号
                String replacement = prefix + "\"" + colName + "\" " + dataType;
                colDefMatcher.appendReplacement(colDefBuffer, replacement);
            }
            colDefMatcher.appendTail(colDefBuffer);
            tableContent = colDefBuffer.toString();
            
            // 重新组合 DDL
            ddl = beforeTable + tableContent + afterTable;
        }
        
        // 2. 为 PRIMARY KEY (列名) 中的列名加引号
        java.util.regex.Pattern primaryKeyPattern = java.util.regex.Pattern.compile(
            "PRIMARY\\s+KEY\\s*\\(([^)]+)\\)",
            java.util.regex.Pattern.CASE_INSENSITIVE
        );
        java.util.regex.Matcher primaryKeyMatcher = primaryKeyPattern.matcher(ddl);
        StringBuffer primaryKeyBuffer = new StringBuffer();
        while (primaryKeyMatcher.find()) {
            String cols = primaryKeyMatcher.group(1);
            // 分割列名（可能有多个，用逗号分隔）
            String[] colArray = cols.split(",");
            StringBuilder quotedCols = new StringBuilder();
            for (int i = 0; i < colArray.length; i++) {
                if (i > 0) quotedCols.append(", ");
                String col = colArray[i].trim();
                // 如果还没有引号，则添加
                if (!col.startsWith("\"")) {
                    quotedCols.append("\"").append(col).append("\"");
                } else {
                    quotedCols.append(col);
                }
            }
            primaryKeyMatcher.appendReplacement(primaryKeyBuffer, "PRIMARY KEY (" + quotedCols.toString() + ")");
        }
        primaryKeyMatcher.appendTail(primaryKeyBuffer);
        ddl = primaryKeyBuffer.toString();
        
        // 3. 为 FOREIGN KEY (列名) REFERENCES 表名(列名) 中的列名加引号
        java.util.regex.Pattern foreignKeyPattern = java.util.regex.Pattern.compile(
            "FOREIGN\\s+KEY\\s*\\(([^)]+)\\)\\s+REFERENCES\\s+(\\w+)\\s*\\(([^)]+)\\)",
            java.util.regex.Pattern.CASE_INSENSITIVE
        );
        java.util.regex.Matcher foreignKeyMatcher = foreignKeyPattern.matcher(ddl);
        StringBuffer foreignKeyBuffer = new StringBuffer();
        while (foreignKeyMatcher.find()) {
            String fkCols = foreignKeyMatcher.group(1);
            String refTable = foreignKeyMatcher.group(2);
            String refCols = foreignKeyMatcher.group(3);
            
            // 处理外键列名
            String[] fkColArray = fkCols.split(",");
            StringBuilder quotedFkCols = new StringBuilder();
            for (int i = 0; i < fkColArray.length; i++) {
                if (i > 0) quotedFkCols.append(", ");
                String col = fkColArray[i].trim();
                if (!col.startsWith("\"")) {
                    quotedFkCols.append("\"").append(col).append("\"");
                } else {
                    quotedFkCols.append(col);
                }
            }
            
            // 处理引用列名
            String[] refColArray = refCols.split(",");
            StringBuilder quotedRefCols = new StringBuilder();
            for (int i = 0; i < refColArray.length; i++) {
                if (i > 0) quotedRefCols.append(", ");
                String col = refColArray[i].trim();
                if (!col.startsWith("\"")) {
                    quotedRefCols.append("\"").append(col).append("\"");
                } else {
                    quotedRefCols.append(col);
                }
            }
            
            foreignKeyMatcher.appendReplacement(foreignKeyBuffer, 
                "FOREIGN KEY (" + quotedFkCols.toString() + ") REFERENCES " + refTable + "(" + quotedRefCols.toString() + ")");
        }
        foreignKeyMatcher.appendTail(foreignKeyBuffer);
        ddl = foreignKeyBuffer.toString();
        
        // 4. 为 CONSTRAINT 名称中的列名加引号（如果 CONSTRAINT 名包含列名）
        // 这个步骤主要是为了完整性，通常 CONSTRAINT 名不需要加引号
        
        return ddl;
    }
    
    /**
     * 转换 MySQL DDL 到达梦 DDL
     */
    private static String convertMysqlToDamengDDL(String mysqlDDL, String tableName) {
        String ddl = mysqlDDL;
        
        // 1. 移除反引号
        ddl = ddl.replaceAll("`", "");
        
        // 2. 数据类型转换（在转换为大写之前处理，因为正则表达式需要匹配小写）
        // 转换 TEXT 类型
        ddl = ddl.replaceAll("(?i)LONGTEXT", "CLOB");
        ddl = ddl.replaceAll("(?i)MEDIUMTEXT", "CLOB");
        ddl = ddl.replaceAll("(?i)TEXT", "CLOB");
        ddl = ddl.replaceAll("(?i)TINYTEXT", "VARCHAR(4000)");
        // 转换 BLOB 类型（达梦数据库使用 BLOB）
        // 注意：先转换 LONGBLOB 和 MEDIUMBLOB，再转换 TINYBLOB，最后处理普通 BLOB
        // 这样可以避免重复替换
        ddl = ddl.replaceAll("(?i)LONGBLOB", "BLOB");
        ddl = ddl.replaceAll("(?i)MEDIUMBLOB", "BLOB");
        ddl = ddl.replaceAll("(?i)TINYBLOB", "BLOB");
        // BLOB 类型在达梦中也是 BLOB，不需要转换，但为了统一处理，可以保留原样
        // 转换数值类型
        ddl = ddl.replaceAll("(?i)DOUBLE\\(\\d+,\\d+\\)", "DOUBLE");
        ddl = ddl.replaceAll("(?i)DOUBLE\\(\\d+\\)", "DOUBLE");
        ddl = ddl.replaceAll("(?i)FLOAT\\(\\d+,\\d+\\)", "FLOAT");
        ddl = ddl.replaceAll("(?i)FLOAT\\(\\d+\\)", "FLOAT");
        ddl = ddl.replaceAll("(?i)DECIMAL\\(\\d+,\\d+\\)", "DECIMAL");
        ddl = ddl.replaceAll("(?i)DECIMAL\\(\\d+\\)", "DECIMAL");
        // 转换 YEAR 类型
        ddl = ddl.replaceAll("(?i)YEAR\\(\\d+\\)", "INT");
        ddl = ddl.replaceAll("(?i)YEAR", "INT");
        
        // 3. 移除列定义中的 COMMENT（达梦数据库不支持在列定义中使用COMMENT）
        // 匹配: COMMENT 'xxx' 或 COMMENT "xxx"
        ddl = ddl.replaceAll("(?i)\\s+COMMENT\\s+('[^']*'|\"[^\"]*\")", "");
        
        // 4. 移除 UNSIGNED 关键字（达梦数据库不支持）
        ddl = ddl.replaceAll("(?i)\\s+UNSIGNED\\s+", " ");
        ddl = ddl.replaceAll("(?i)\\s+UNSIGNED", "");
        
        // 4.1 移除 ON UPDATE CURRENT_TIMESTAMP（达梦数据库不支持）
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+UPDATE\\s+CURRENT_TIMESTAMP", "");
        
        // 4.2 移除列定义中的 ON DELETE CASCADE 和 ON UPDATE CASCADE（这些应该只在外键约束中）
        // 注意：这些子句不应该出现在列定义中，只应该在外键约束中
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+DELETE\\s+(CASCADE|SET\\s+NULL|RESTRICT|NO\\s+ACTION)", "");
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+UPDATE\\s+(CASCADE|SET\\s+NULL|RESTRICT|NO\\s+ACTION)", "");
        
        // 5. 提取并保存外键约束定义（在移除其他KEY定义之前）
        List<String> foreignKeyDefs = new ArrayList<>();
        java.util.regex.Pattern fkPattern = java.util.regex.Pattern.compile(
            "(?i),?\\s*CONSTRAINT\\s+(\\w+)\\s+FOREIGN\\s+KEY\\s*\\(([^)]+)\\)\\s+REFERENCES\\s+(\\w+)\\s*\\(([^)]+)\\)",
            java.util.regex.Pattern.CASE_INSENSITIVE
        );
        java.util.regex.Matcher fkMatcher = fkPattern.matcher(ddl);
        while (fkMatcher.find()) {
            String fkDef = fkMatcher.group(0).trim();
            // 移除开头的逗号（如果有）
            fkDef = fkDef.replaceFirst("^,?\\s*", "");
            foreignKeyDefs.add(fkDef);
        }
        // 移除外键约束定义（临时移除，稍后添加回去）
        ddl = fkPattern.matcher(ddl).replaceAll("");
        
        // 6. 提取并保存 PRIMARY KEY 定义（在移除其他KEY定义之前）
        String primaryKeyDef = null;
        java.util.regex.Pattern primaryKeyPattern = java.util.regex.Pattern.compile(
            "(?i),?\\s*PRIMARY\\s+KEY\\s*\\([^)]+\\)", 
            java.util.regex.Pattern.CASE_INSENSITIVE
        );
        java.util.regex.Matcher primaryKeyMatcher = primaryKeyPattern.matcher(ddl);
        if (primaryKeyMatcher.find()) {
            primaryKeyDef = primaryKeyMatcher.group(0).trim();
            // 移除开头的逗号（如果有）
            primaryKeyDef = primaryKeyDef.replaceFirst("^,?\\s*", "");
            // 转换为大写
            primaryKeyDef = primaryKeyDef.toUpperCase();
        }
        
        // 7. 处理索引定义（在转换为大写之前处理，使用不区分大小写的正则）
        // 移除 USING BTREE/USING HASH 等索引类型
        ddl = ddl.replaceAll("(?i)\\s+USING\\s+\\w+", "");
        
        // 将 KEY index_name (column) 转换为 CREATE INDEX 语句（需要分离）
        // 这里先移除 KEY 定义，索引将在后续单独创建
        // 匹配各种KEY定义（包括PRIMARY KEY，因为我们已经提取了）：
        // - PRIMARY KEY (column)
        // - KEY index_name (column)
        // - UNIQUE KEY index_name (column)
        // - FULLTEXT KEY index_name (column)
        // - KEY (column)
        // 使用多次替换确保移除所有KEY定义
        // 先处理 PRIMARY KEY（有逗号前缀）
        ddl = ddl.replaceAll("(?i),?\\s*PRIMARY\\s+KEY\\s*\\([^)]+\\)", "");
        // 先处理带索引名的KEY定义（有逗号前缀）
        ddl = ddl.replaceAll("(?i),\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        // 处理不带索引名的KEY定义（有逗号前缀）
        ddl = ddl.replaceAll("(?i),\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        // 处理带索引名的KEY定义（无逗号前缀，但在列定义之后）
        ddl = ddl.replaceAll("(?i)\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        // 处理不带索引名的KEY定义（无逗号前缀）
        ddl = ddl.replaceAll("(?i)\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        
        // 8. 处理列定义中的 AUTO_INCREMENT（在转换为大写之前处理）
        // 匹配模式：数据类型后跟 AUTO_INCREMENT，如 INT AUTO_INCREMENT 或 INT NOT NULL AUTO_INCREMENT
        // 转换为：INT IDENTITY(1,1) 或 INT IDENTITY(1,1) NOT NULL
        // 注意：达梦数据库的 IDENTITY 应该在数据类型之后，NOT NULL 之前
        // 先处理 "NOT NULL AUTO_INCREMENT" 的情况
        ddl = ddl.replaceAll("(?i)(\\w+(?:\\([^)]+\\))?)\\s+NOT\\s+NULL\\s+AUTO_INCREMENT", "$1 IDENTITY(1,1) NOT NULL");
        // 再处理只有 "AUTO_INCREMENT" 的情况
        ddl = ddl.replaceAll("(?i)(\\w+(?:\\([^)]+\\))?)\\s+AUTO_INCREMENT", "$1 IDENTITY(1,1)");
        
        // 9. 转换为大写（达梦通常使用大写）
        ddl = ddl.toUpperCase();
        
        // 10. 基本转换规则（在转换为大写之后）
        ddl = ddl.replaceAll("INT\\(\\d+\\)", "INT");
        ddl = ddl.replaceAll("BIGINT\\(\\d+\\)", "BIGINT");
        ddl = ddl.replaceAll("SMALLINT\\(\\d+\\)", "SMALLINT");
        ddl = ddl.replaceAll("TINYINT\\(\\d+\\)", "TINYINT");
        ddl = ddl.replaceAll("DATETIME", "TIMESTAMP");
        
        // 11. 移除 MySQL 特有的表选项（在转换为大写之后处理）
        // 移除表级别的 AUTO_INCREMENT=数字（这是表选项，不是列定义）
        ddl = ddl.replaceAll("AUTO_INCREMENT\\s*=\\s*\\d+", "");
        ddl = ddl.replaceAll("ENGINE\\s*=\\s*[^\\s,);]+", "");
        ddl = ddl.replaceAll("DEFAULT\\s+CHARSET\\s*=\\s*[^\\s,);]+", "");
        ddl = ddl.replaceAll("COLLATE\\s*=\\s*[^\\s,);]+", "");
        ddl = ddl.replaceAll("COMMENT\\s*=\\s*'[^']*'", "");
        ddl = ddl.replaceAll("COMMENT\\s*=\\s*\"[^\"]*\"", "");
        // 移除 ROW_FORMAT（MySQL特有）
        ddl = ddl.replaceAll("ROW_FORMAT\\s*=\\s*[^\\s,);]+", "");
        
        // 12. 再次检查并移除任何残留的KEY定义（包括PRIMARY KEY，因为我们已经提取了）
        // 这是在转换为大写后的安全检查
        ddl = ddl.replaceAll(",?\\s*PRIMARY\\s+KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll(",\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll(",\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        // 清理可能的错误模式 "PRIMARY )"
        ddl = ddl.replaceAll("PRIMARY\\s+\\)", "");
        
        // 12. 清理多余的空格、逗号和括号
        ddl = ddl.replaceAll(",\\s*,", ",");
        ddl = ddl.replaceAll(",\\s*\\)", ")");
        ddl = ddl.replaceAll("\\(\\s*,", "(");
        // 清理末尾的逗号（在右括号前）
        ddl = ddl.replaceAll(",\\s*\\)\\s*;", ");");
        ddl = ddl.replaceAll(",\\s*\\)\\s*$", ")");
        ddl = ddl.replaceAll("\\s+", " ");
        ddl = ddl.trim();
        
        // 13. 将提取的 PRIMARY KEY 添加回去（在右括号之前）
        if (primaryKeyDef != null && !primaryKeyDef.isEmpty()) {
            // 找到 CREATE TABLE ... ( ... ) 的右括号位置
            int lastParenIndex = ddl.lastIndexOf(')');
            if (lastParenIndex > 0) {
                // 检查右括号前是否有内容（列定义）
                String beforeParen = ddl.substring(0, lastParenIndex).trim();
                // 如果右括号前有内容，需要添加逗号
                if (!beforeParen.endsWith("(") && !beforeParen.isEmpty()) {
                    // 检查是否已经有逗号
                    if (!beforeParen.endsWith(",")) {
                        primaryKeyDef = ", " + primaryKeyDef;
                    } else {
                        primaryKeyDef = " " + primaryKeyDef;
                    }
                }
                // 插入 PRIMARY KEY 定义
                ddl = ddl.substring(0, lastParenIndex) + primaryKeyDef + ddl.substring(lastParenIndex);
            }
        }
        
        // 14. 不添加外键约束到 CREATE TABLE 语句中
        // 原因：外键约束引用的表可能尚未创建，会导致创建表失败
        // 外键约束将在所有表创建完成后单独添加（如果需要）
        // 注意：foreignKeyDefs 已提取但暂不使用，可以用于后续添加外键约束
        
        // 15. 最终清理：确保没有多余的空格和逗号
        ddl = ddl.replaceAll(",\\s*,", ",");
        ddl = ddl.replaceAll(",\\s*\\)", ")");
        ddl = ddl.replaceAll("\\s+", " ");
        ddl = ddl.trim();
        
        // 16. 清理可能残留的错误 IDENTITY 语法（如 ) IDENTITY(1,1, PRIMARY KEY ("ID"))=4;）
        // 移除右括号后的 IDENTITY(1,1, ... )=数字 这样的错误模式
        ddl = ddl.replaceAll("\\)\\s+IDENTITY\\([^)]+\\)\\s*=\\s*\\d+", ")");
        // 移除右括号后的 IDENTITY(1,1, ... ) 这样的错误模式（没有等号和数字）
        ddl = ddl.replaceAll("\\)\\s+IDENTITY\\([^)]+,\\s*[^)]+\\)", ")");
        
        // 17. 修复可能残留的错误外键约束语法（如果还有遗漏的）
        // 匹配: CONSTRAINT name FOREIGN REFERENCES table(col) 并修复
        java.util.regex.Pattern brokenFkPattern = java.util.regex.Pattern.compile(
            "CONSTRAINT\\s+(\\w+)\\s+FOREIGN\\s+REFERENCES\\s+(\\w+)\\s*\\(([^)]+)\\)",
            java.util.regex.Pattern.CASE_INSENSITIVE
        );
        java.util.regex.Matcher brokenFkMatcher = brokenFkPattern.matcher(ddl);
        StringBuffer brokenFkBuffer = new StringBuffer();
        while (brokenFkMatcher.find()) {
            String constraintName = brokenFkMatcher.group(1);
            String refTable = brokenFkMatcher.group(2);
            String refCol = brokenFkMatcher.group(3);
            // 尝试从约束名推断列名（通常约束名包含表名和列名信息，如 ACT_GE_BYTEARRAY_IBFK_1）
            // 或者使用引用列名作为默认值
            String fkCol = refCol;
            // 查找约束前的最后一个列定义
            int constraintStart = brokenFkMatcher.start();
            String beforeConstraint = ddl.substring(0, constraintStart);
            java.util.regex.Pattern colPattern = java.util.regex.Pattern.compile(
                "([A-Z_][A-Z0-9_]*)\\s+[^,)]+,",
                java.util.regex.Pattern.CASE_INSENSITIVE
            );
            java.util.regex.Matcher colMatcher = colPattern.matcher(beforeConstraint);
            String lastCol = null;
            while (colMatcher.find()) {
                lastCol = colMatcher.group(1);
            }
            if (lastCol != null) {
                fkCol = lastCol;
            }
            String replacement = "CONSTRAINT " + constraintName + " FOREIGN KEY (" + fkCol + ") REFERENCES " + refTable + "(" + refCol + ")";
            brokenFkMatcher.appendReplacement(brokenFkBuffer, replacement);
        }
        brokenFkMatcher.appendTail(brokenFkBuffer);
        ddl = brokenFkBuffer.toString();
        
        // 18. 为所有列名加引号（避免保留字问题）
        // 这是一个关键步骤，可以避免 EXCHANGE、MODEL、ON、AUDIT 等保留字导致的错误
        ddl = quoteColumnNamesInDDL(ddl);
        
        // 19. 确保语句以分号结尾（如果没有）
        if (!ddl.endsWith(";")) {
            ddl = ddl + ";";
        }
        
        return ddl;
    }

    /**
     * 批量插入数据（如果主键冲突则更新）
     */
    public static void batchInsert(Connection conn, String tableName, List<String> columns, List<List<Object>> rows) throws SQLException {
        if (rows == null || rows.isEmpty()) {
            return;
        }

        // 获取主键列
        List<String> primaryKeys = PrimaryKeyCache.getInstance().getPrimaryKeys(conn, tableName);

        // 如果有主键，使用 MERGE 语句；否则使用普通 INSERT
        if (!primaryKeys.isEmpty()) {
            batchMerge(conn, tableName, columns, rows, primaryKeys);
        } else {
            batchInsertOnly(conn, tableName, columns, rows);
        }
    }

    /**
     * 批量插入数据（仅插入，不处理冲突）
     */
    private static void batchInsertOnly(Connection conn, String tableName, List<String> columns, List<List<Object>> rows) throws SQLException {
        String upperTableName = tableName.toUpperCase();
        java.util.function.Function<String, String> quoteColumn = col -> "\"" + col.toUpperCase() + "\"";
        StringBuilder sql = new StringBuilder("INSERT INTO ");
        sql.append("\"" + upperTableName + "\"").append(" (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append(quoteColumn.apply(columns.get(i)));
        }
        sql.append(") VALUES (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append("?");
        }
        sql.append(")");

        conn.setAutoCommit(false);
        try (PreparedStatement stmt = conn.prepareStatement(sql.toString())) {
            int count = 0;
            for (List<Object> row : rows) {
                for (int i = 0; i < columns.size(); i++) {
                    stmt.setObject(i + 1, row.get(i));
                }
                stmt.addBatch();
                count++;
                if (count % 1000 == 0) {
                    stmt.executeBatch();
                    conn.commit();
                }
            }
            if (count % 1000 != 0) {
                stmt.executeBatch();
                conn.commit();
            }
        } catch (SQLException e) {
            conn.rollback();
            throw e;
        } finally {
            conn.setAutoCommit(true);
        }
    }

    /**
     * 批量 MERGE 数据（存在则更新，不存在则插入）
     * 使用 addBatch/executeBatch 实现真正的批量执行，每 1000 行提交一次。
     * 遇到引用约束错误时，回滚该批次并逐行重试，失败行加入延迟队列。
     */
    private static void batchMerge(Connection conn, String tableName, List<String> columns,
                                   List<List<Object>> rows, List<String> primaryKeys) throws SQLException {
        String upperTableName = tableName.toUpperCase();
        java.util.function.Function<String, String> quoteColumn = col -> "\"" + col.toUpperCase() + "\"";

        // 构建 MERGE 语句模板
        StringBuilder sqlTemplate = new StringBuilder("MERGE INTO ");
        sqlTemplate.append("\"" + upperTableName + "\"").append(" T USING (SELECT ");

        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sqlTemplate.append(", ");
            sqlTemplate.append("? AS ").append(quoteColumn.apply(columns.get(i)));
        }
        sqlTemplate.append(" FROM DUAL) S ON (");

        for (int i = 0; i < primaryKeys.size(); i++) {
            if (i > 0) sqlTemplate.append(" AND ");
            sqlTemplate.append("T.").append(quoteColumn.apply(primaryKeys.get(i)))
                       .append(" = S.").append(quoteColumn.apply(primaryKeys.get(i)));
        }
        sqlTemplate.append(")");

        // WHEN MATCHED THEN UPDATE（排除主键列）
        sqlTemplate.append(" WHEN MATCHED THEN UPDATE SET ");
        boolean first = true;
        for (String col : columns) {
            boolean isPrimaryKey = false;
            for (String pk : primaryKeys) {
                if (col.equalsIgnoreCase(pk)) {
                    isPrimaryKey = true;
                    break;
                }
            }
            if (!isPrimaryKey) {
                if (!first) sqlTemplate.append(", ");
                sqlTemplate.append("T.").append(quoteColumn.apply(col))
                           .append(" = S.").append(quoteColumn.apply(col));
                first = false;
            }
        }

        if (first) {
            throw new SQLException("表 " + tableName + " 的所有列都是主键，无法使用 MERGE 语句。请使用 INSERT 语句。");
        }

        // WHEN NOT MATCHED THEN INSERT
        sqlTemplate.append(" WHEN NOT MATCHED THEN INSERT (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sqlTemplate.append(", ");
            sqlTemplate.append(quoteColumn.apply(columns.get(i)));
        }
        sqlTemplate.append(") VALUES (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sqlTemplate.append(", ");
            sqlTemplate.append("S.").append(quoteColumn.apply(columns.get(i)));
        }
        sqlTemplate.append(")");

        String mergeSql = sqlTemplate.toString();
        conn.setAutoCommit(false);

        try (PreparedStatement stmt = conn.prepareStatement(mergeSql)) {
            int totalCount = 0;
            List<List<Object>> deferredRows = new ArrayList<>();
            List<List<Object>> currentBatchRows = new ArrayList<>();

            // 预计算主键列在 columns 中的索引位置，用于过滤 NULL 主键行
            List<Integer> pkIndices = new ArrayList<>();
            for (String pk : primaryKeys) {
                for (int ci = 0; ci < columns.size(); ci++) {
                    if (columns.get(ci).equalsIgnoreCase(pk)) {
                        pkIndices.add(ci);
                        break;
                    }
                }
            }

            int skippedNullPkRows = 0;
            for (List<Object> row : rows) {
                // 跳过主键列为 NULL 的行
                boolean hasNullPk = false;
                for (int idx : pkIndices) {
                    if (idx < row.size() && row.get(idx) == null) {
                        hasNullPk = true;
                        break;
                    }
                }
                if (hasNullPk) {
                    skippedNullPkRows++;
                    continue;
                }

                for (int i = 0; i < columns.size(); i++) {
                    stmt.setObject(i + 1, row.get(i));
                }
                stmt.addBatch();
                currentBatchRows.add(row);

                if (currentBatchRows.size() == 1000) {
                    try {
                        stmt.executeBatch();
                        conn.commit();
                        totalCount += currentBatchRows.size();
                        logger.debug("MERGE 已处理 {} 条记录", totalCount);
                    } catch (SQLException e) {
                        conn.rollback();
                        if (isReferentialConstraintError(e)) {
                            logger.warn("批量 MERGE 遇到引用约束错误，回滚并逐行重试该批次 ({} 行)", currentBatchRows.size());
                            totalCount += retryBatchRowByRow(stmt, conn, columns, currentBatchRows, deferredRows);
                        } else {
                            logger.error("MERGE 执行失败，表: {}, 错误: {}", tableName, e.getMessage());
                            throw e;
                        }
                    }
                    currentBatchRows.clear();
                }
            }

            // 处理尾部不足 1000 行的剩余数据
            if (!currentBatchRows.isEmpty()) {
                try {
                    stmt.executeBatch();
                    conn.commit();
                    totalCount += currentBatchRows.size();
                    logger.debug("MERGE 已处理 {} 条记录（尾部批次）", totalCount);
                } catch (SQLException e) {
                    conn.rollback();
                    if (isReferentialConstraintError(e)) {
                        logger.warn("尾部批量 MERGE 遇到引用约束错误，回滚并逐行重试该批次 ({} 行)", currentBatchRows.size());
                        totalCount += retryBatchRowByRow(stmt, conn, columns, currentBatchRows, deferredRows);
                    } else {
                        logger.error("MERGE 执行失败，表: {}, 错误: {}", tableName, e.getMessage());
                        throw e;
                    }
                }
            }

            // 处理延迟队列中的行（逐行重试）
            if (!deferredRows.isEmpty()) {
                logger.info("开始处理 {} 条因引用约束失败的延迟记录", deferredRows.size());
                for (List<Object> row : deferredRows) {
                    for (int i = 0; i < columns.size(); i++) {
                        stmt.setObject(i + 1, row.get(i));
                    }
                    stmt.executeUpdate();
                    totalCount++;

                    if (totalCount % 1000 == 0) {
                        conn.commit();
                        logger.debug("MERGE 已处理 {} 条记录（含延迟重试）", totalCount);
                    }
                }
            }

            if (skippedNullPkRows > 0) {
                logger.warn("表 {} 跳过了 {} 条主键为NULL的记录", tableName, skippedNullPkRows);
            }

            // 提交剩余数据
            conn.commit();
        } catch (SQLException e) {
            conn.rollback();
            logger.error("MERGE 执行失败，表: {}, 错误: {}", tableName, e.getMessage());
            throw e;
        } finally {
            conn.setAutoCommit(true);
        }
    }

    /**
     * 判断是否为引用约束错误
     */
    private static boolean isReferentialConstraintError(SQLException e) {
        String msg = e.getMessage();
        return msg != null && (msg.contains("违反引用约束") || msg.contains("refrential constraint"));
    }

    /**
     * 对失败的批次逐行重试，成功的行正常计数，失败的行（引用约束）加入延迟队列
     * @return 成功执行的行数
     */
    private static int retryBatchRowByRow(PreparedStatement stmt, Connection conn, List<String> columns,
                                          List<List<Object>> batchRows, List<List<Object>> deferredRows) throws SQLException {
        int successCount = 0;
        for (List<Object> row : batchRows) {
            for (int i = 0; i < columns.size(); i++) {
                stmt.setObject(i + 1, row.get(i));
            }
            try {
                stmt.executeUpdate();
                successCount++;
            } catch (SQLException e) {
                if (isReferentialConstraintError(e)) {
                    logger.debug("逐行重试遇到引用约束违规，将行添加到延迟处理队列: {}", row);
                    deferredRows.add(row);
                } else {
                    throw e;
                }
            }
        }
        conn.commit();
        return successCount;
    }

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
    public static void executeDelete(Connection conn, String tableName, String whereClause, List<Object> params) throws SQLException {
        String sql = "DELETE FROM \"" + tableName + "\" WHERE " + whereClause;
        executeUpdate(conn, sql, params);
    }

    /**
     * 获取表的主键列
     */
    public static List<String> getPrimaryKeys(Connection conn, String tableName) throws SQLException {
        List<String> keys = new ArrayList<>();
        String sql = "SELECT COLUMN_NAME FROM USER_CONS_COLUMNS WHERE CONSTRAINT_NAME = " +
                "(SELECT CONSTRAINT_NAME FROM USER_CONSTRAINTS WHERE TABLE_NAME = ? AND CONSTRAINT_TYPE = 'P')";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName.toUpperCase());
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString("COLUMN_NAME"));
                }
            }
        }
        return keys;
    }
}
