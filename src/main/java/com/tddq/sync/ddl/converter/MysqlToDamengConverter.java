package com.tddq.sync.ddl.converter;


import com.tddq.sync.database.dameng.DamengIdentifier;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * MySQL到达梦数据库的DDL转换器
 */
public class MysqlToDamengConverter implements DdlConverter {
    
    /**
     * SQL 关键字集合（用于识别哪些标识符不应该加引号）
     */
    private static final Set<String> SQL_KEYWORDS = Stream.of(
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
    ).collect(Collectors.toSet());
    
    @Override
    public String convert(String mysqlDDL, String tableName) {
        String ddl = mysqlDDL;
        
        // 1. 移除反引号
        ddl = ddl.replaceAll("`", "");

        // 1.1 移除表名前的库名前缀（如 CREATE TABLE example_db.t_s_type → CREATE TABLE t_s_type）
        ddl = ddl.replaceAll("(?i)(CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?)\\w+\\.(\\w+)", "$1$2");

        // 2. 数据类型转换（在转换为大写之前处理，因为正则表达式需要匹配小写）
        // 转换 TEXT 类型
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])LONGTEXT(?![_a-zA-Z0-9])", "CLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])MEDIUMTEXT(?![_a-zA-Z0-9])", "CLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])TINYTEXT(?![_a-zA-Z0-9])", "VARCHAR(4000)");
        ddl = ddl.replaceAll("(?i)(?<!\\w)TEXT(?!\\w)", "CLOB");
        // 转换 BLOB 类型
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])LONGBLOB(?![_a-zA-Z0-9])", "BLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])MEDIUMBLOB(?![_a-zA-Z0-9])", "BLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])TINYBLOB(?![_a-zA-Z0-9])", "BLOB");
        // 转换数值类型
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])DOUBLE\\(\\d+,\\d+\\)", "DOUBLE");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])DOUBLE\\(\\d+\\)", "DOUBLE");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])FLOAT\\(\\d+,\\d+\\)", "FLOAT");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])FLOAT\\(\\d+\\)", "FLOAT");
        // 转换 YEAR 类型
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])YEAR\\(\\d+\\)", "INT");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])YEAR(?![_a-zA-Z0-9])", "INT");
        
        // 3. 移除列定义中的 COMMENT（达梦数据库不支持在列定义中使用COMMENT）
        ddl = ddl.replaceAll("(?i)\\s+COMMENT\\s+('[^']*'|\"[^\"]*\")", "");
        
        // 4. 移除 UNSIGNED 关键字（达梦数据库不支持）
        ddl = ddl.replaceAll("(?i)\\s+UNSIGNED\\s+", " ");
        ddl = ddl.replaceAll("(?i)\\s+UNSIGNED", "");
        
        // 4.1 移除 ON UPDATE CURRENT_TIMESTAMP（达梦数据库不支持）
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+UPDATE\\s+CURRENT_TIMESTAMP", "");
        
        // 4.2 移除列定义中的 ON DELETE CASCADE 和 ON UPDATE CASCADE
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+DELETE\\s+(CASCADE|SET\\s+NULL|RESTRICT|NO\\s+ACTION)", "");
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+UPDATE\\s+(CASCADE|SET\\s+NULL|RESTRICT|NO\\s+ACTION)", "");
        
        // 5. 提取并保存外键约束定义（在移除其他KEY定义之前）
        List<String> foreignKeyDefs = new ArrayList<>();
        Pattern fkPattern = Pattern.compile(
            "(?i),?\\s*CONSTRAINT\\s+(\\w+)\\s+FOREIGN\\s+KEY\\s*\\(([^)]+)\\)\\s+REFERENCES\\s+(\\w+)\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE
        );
        Matcher fkMatcher = fkPattern.matcher(ddl);
        while (fkMatcher.find()) {
            String fkDef = fkMatcher.group(0).trim();
            fkDef = fkDef.replaceFirst("^,?\\s*", "");
            foreignKeyDefs.add(fkDef);
        }
        ddl = fkPattern.matcher(ddl).replaceAll("");
        
        // 6. 提取并保存 PRIMARY KEY 定义
        String primaryKeyDef = null;
        Pattern primaryKeyPattern = Pattern.compile(
            "(?i),?\\s*PRIMARY\\s+KEY\\s*\\([^)]+\\)", 
            Pattern.CASE_INSENSITIVE
        );
        Matcher primaryKeyMatcher = primaryKeyPattern.matcher(ddl);
        if (primaryKeyMatcher.find()) {
            primaryKeyDef = primaryKeyMatcher.group(0).trim();
            primaryKeyDef = primaryKeyDef.replaceFirst("^,?\\s*", "");
            primaryKeyDef = primaryKeyDef.toUpperCase();
        }
        
        // 7. 处理索引定义
        ddl = ddl.replaceAll("(?i)\\s+USING\\s+\\w+", "");
        
        // 移除各种KEY定义
        ddl = ddl.replaceAll("(?i),?\\s*PRIMARY\\s+KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("(?i),\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("(?i),\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("(?i)\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("(?i)\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        
        // 8. 处理列定义中的 AUTO_INCREMENT
        // 同步场景中DM是被动目标端，所有ID值由MySQL/Canal提供，不需要自增能力
        // 使用IDENTITY会阻止显式INSERT导致增量同步失败，因此直接移除AUTO_INCREMENT
        ddl = ddl.replaceAll("(?i)\\s+AUTO_INCREMENT", "");
        
        // 9. 转换为大写（达梦通常使用大写）
        ddl = ddl.toUpperCase();
        
        // 10. 基本转换规则（在转换为大写之后）
        ddl = ddl.replaceAll("INT\\(\\d+\\)", "INT");
        ddl = ddl.replaceAll("BIGINT\\(\\d+\\)", "BIGINT");
        ddl = ddl.replaceAll("SMALLINT\\(\\d+\\)", "SMALLINT");
        ddl = ddl.replaceAll("TINYINT\\(\\d+\\)", "TINYINT");
        ddl = ddl.replaceAll("DATETIME", "TIMESTAMP");
        
        // 11. 移除 MySQL 特有的表选项
        ddl = ddl.replaceAll("AUTO_INCREMENT\\s*=\\s*\\d+", "");
        ddl = ddl.replaceAll("ENGINE\\s*=\\s*[^\\s,);]+", "");
        ddl = ddl.replaceAll("DEFAULT\\s+CHARSET\\s*=\\s*[^\\s,);]+", "");
        ddl = ddl.replaceAll("COLLATE\\s*=\\s*[^\\s,);]+", "");
        ddl = ddl.replaceAll("COMMENT\\s*=\\s*'[^']*'", "");
        ddl = ddl.replaceAll("COMMENT\\s*=\\s*\"[^\"]*\"", "");
        ddl = ddl.replaceAll("ROW_FORMAT\\s*=\\s*[^\\s,);]+", "");
        
        // 12. 再次检查并移除任何残留的KEY定义
        ddl = ddl.replaceAll(",?\\s*PRIMARY\\s+KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll(",\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll(",\\s*(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s+\\w+\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("\\s+(UNIQUE\\s+)?(FULLTEXT\\s+)?KEY\\s*\\([^)]+\\)", "");
        ddl = ddl.replaceAll("PRIMARY\\s+\\)", "");
        
        // 13. 清理多余的空格、逗号和括号
        ddl = ddl.replaceAll(",\\s*,", ",");
        ddl = ddl.replaceAll(",\\s*\\)", ")");
        ddl = ddl.replaceAll("\\(\\s*,", "(");
        ddl = ddl.replaceAll(",\\s*\\)\\s*;", ");");
        ddl = ddl.replaceAll(",\\s*\\)\\s*$", ")");
        ddl = ddl.replaceAll("\\s+", " ");
        ddl = ddl.trim();
        
        // 14. 将提取的 PRIMARY KEY 添加回去
        if (primaryKeyDef != null && !primaryKeyDef.isEmpty()) {
            int lastParenIndex = ddl.lastIndexOf(')');
            if (lastParenIndex > 0) {
                String beforeParen = ddl.substring(0, lastParenIndex).trim();
                if (!beforeParen.endsWith("(") && !beforeParen.isEmpty()) {
                    if (!beforeParen.endsWith(",")) {
                        primaryKeyDef = ", " + primaryKeyDef;
                    } else {
                        primaryKeyDef = " " + primaryKeyDef;
                    }
                }
                ddl = ddl.substring(0, lastParenIndex) + primaryKeyDef + ddl.substring(lastParenIndex);
            }
        }
        
        // 15. 最终清理
        ddl = ddl.replaceAll(",\\s*,", ",");
        ddl = ddl.replaceAll(",\\s*\\)", ")");
        ddl = ddl.replaceAll("\\s+", " ");
        ddl = ddl.trim();
        
        // 16. 清理可能残留的错误 IDENTITY 语法
        ddl = ddl.replaceAll("\\)\\s+IDENTITY\\([^)]+\\)\\s*=\\s*\\d+", ")");
        ddl = ddl.replaceAll("\\)\\s+IDENTITY\\([^)]+,\\s*[^)]+\\)", ")");
        
        // 17. 修复可能残留的错误外键约束语法
        Pattern brokenFkPattern = Pattern.compile(
            "CONSTRAINT\\s+(\\w+)\\s+FOREIGN\\s+REFERENCES\\s+(\\w+)\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE
        );
        Matcher brokenFkMatcher = brokenFkPattern.matcher(ddl);
        StringBuffer brokenFkBuffer = new StringBuffer();
        while (brokenFkMatcher.find()) {
            String constraintName = brokenFkMatcher.group(1);
            String refTable = brokenFkMatcher.group(2);
            String refCol = brokenFkMatcher.group(3);
            String fkCol = refCol;
            
            int constraintStart = brokenFkMatcher.start();
            String beforeConstraint = ddl.substring(0, constraintStart);
            Pattern colPattern = Pattern.compile(
                "([A-Z_][A-Z0-9_]*)\\s+[^,)]+,",
                Pattern.CASE_INSENSITIVE
            );
            Matcher colMatcher = colPattern.matcher(beforeConstraint);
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

        // 18. 清理可能残留的“裸列名列表”片段
        // 场景：从 KEY/INDEX 语句中清理不彻底，可能会出现
        // ..., FARES_ID VARCHAR(36) DEFAULT NULL,COLLECT_TYPE,DRIVE_TYPE) , PRIMARY KEY (ID)
        // 这种没有数据类型的列名列表在达梦中是非法语法，这里整体移除该片段
        ddl = ddl.replaceAll(
            ",\\s*[A-Z_][A-Z0-9_]*(?:\\s*,\\s*[A-Z_][A-Z0-9_]*)+\\)\\s*,\\s*PRIMARY\\s+KEY",
            ") , PRIMARY KEY"
        );
        
        // 19. 为所有列名加引号（避免保留字问题）
        ddl = quoteColumnNamesInDDL(ddl);
        
        // 20. 确保语句以分号结尾
        if (!ddl.endsWith(";")) {
            ddl = ddl + ";";
        }
        
        return ddl;
    }
    
    /**
     * 转换 MySQL ALTER TABLE DDL 为达梦 DDL
     * 直接使用 Canal 提供的 SQL，不回读 MySQL 表结构，避免脏读
     *
     * @param mysqlDDL 原始 MySQL ALTER TABLE SQL
     * @param tableName 表名（用于日志）
     * @return 转换后的达梦 DDL，无法转换时返回 null
     */
    public String convertAlterTable(String mysqlDDL, String tableName) {
        if (mysqlDDL == null || mysqlDDL.isEmpty()) return null;

        String ddl = mysqlDDL.trim();

        // 仅处理 ALTER TABLE 语句
        if (!ddl.toUpperCase().startsWith("ALTER")) return null;

        // 0. 预处理：移除反引号、库名前缀、尾部分号
        ddl = ddl.replaceAll("`", "");
        ddl = ddl.replaceAll("(?i)(ALTER\\s+TABLE\\s+)\\w+\\.(\\w+)", "$1$2");
        if (ddl.endsWith(";")) ddl = ddl.substring(0, ddl.length() - 1).trim();

        // 0.1 检测复合 ALTER TABLE（多个操作用逗号分隔），拆分为独立语句
        String compoundResult = tryConvertCompoundAlter(ddl, tableName);
        if (compoundResult != null) {
            return compoundResult;
        }

        // 单操作 ALTER TABLE 处理（统一走 convertSingleAlterOp 以正确路由 CHANGE COLUMN）
        return convertSingleAlterOp(ddl, tableName);
    }

    /**
     * 检测并处理复合 ALTER TABLE（如 DROP COLUMN x, ADD COLUMN y）
     * 达梦不支持单条语句多操作，需要拆分为独立语句
     *
     * @return 拆分后的多条语句（换行分隔），非复合语句返回 null
     */
    private String tryConvertCompoundAlter(String ddl, String tableName) {
        // 提取表名部分: ALTER TABLE table_name
        Pattern headerPattern = Pattern.compile("(?i)(ALTER\\s+TABLE\\s+\\w+)\\s+(.+)", Pattern.DOTALL);
        Matcher headerMatcher = headerPattern.matcher(ddl);
        if (!headerMatcher.find()) return null;

        String alterHeader = headerMatcher.group(1);
        String operationsPart = headerMatcher.group(2).trim();

        // 按顶层逗号拆分（忽略括号内的逗号）
        List<String> operations = splitByTopLevelComma(operationsPart);
        if (operations.size() <= 1) return null; // 非复合语句

        List<String> results = new ArrayList<>();
        for (String op : operations) {
            op = op.trim();
            if (op.isEmpty()) continue;
            String singleDdl = alterHeader + " " + op;
            String converted = convertSingleAlterOp(singleDdl, tableName);
            if (converted != null && !converted.isEmpty()) {
                results.add(converted);
            }
        }
        if (results.isEmpty()) return null;
        return String.join("\n", results);
    }

    /**
     * 按顶层逗号拆分（忽略括号和引号内的逗号）
     */
    private List<String> splitByTopLevelComma(String input) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        int start = 0;
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (c == '\'' && !inDoubleQuote) inSingleQuote = !inSingleQuote;
            else if (c == '"' && !inSingleQuote) inDoubleQuote = !inDoubleQuote;
            else if (!inSingleQuote && !inDoubleQuote) {
                if (c == '(') depth++;
                else if (c == ')') depth--;
                else if (c == ',' && depth == 0) {
                    parts.add(input.substring(start, i));
                    start = i + 1;
                }
            }
        }
        if (start < input.length()) {
            parts.add(input.substring(start));
        }
        return parts;
    }

    /**
     * 转换单个 ALTER TABLE 操作（可能是 CHANGE COLUMN 或其他）
     */
    private String convertSingleAlterOp(String ddl, String tableName) {
        // CHANGE COLUMN 走专用路径
        String upperDdl = ddl.toUpperCase();
        if (upperDdl.contains("CHANGE COLUMN") || upperDdl.contains("CHANGE ")) {
            if (!upperDdl.contains("ADD ") && !upperDdl.contains("DROP ") && !upperDdl.contains("MODIFY ")) {
                return convertChangeColumn(ddl, tableName);
            }
        }
        return convertSingleAlterTable(ddl, tableName);
    }

    /**
     * 转换单个 ALTER TABLE 操作（ADD/DROP/MODIFY）
     */
    private String convertSingleAlterTable(String ddl, String tableName) {

        // 3. 数据类型转换（与 CREATE TABLE 相同的转换逻辑）
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])LONGTEXT(?![_a-zA-Z0-9])", "CLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])MEDIUMTEXT(?![_a-zA-Z0-9])", "CLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])TINYTEXT(?![_a-zA-Z0-9])", "VARCHAR(4000)");
        ddl = ddl.replaceAll("(?i)(?<!\\w)TEXT(?!\\w)", "CLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])LONGBLOB(?![_a-zA-Z0-9])", "BLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])MEDIUMBLOB(?![_a-zA-Z0-9])", "BLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])TINYBLOB(?![_a-zA-Z0-9])", "BLOB");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])DOUBLE\\(\\d+,\\d+\\)", "DOUBLE");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])DOUBLE\\(\\d+\\)", "DOUBLE");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])FLOAT\\(\\d+,\\d+\\)", "FLOAT");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])FLOAT\\(\\d+\\)", "FLOAT");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])YEAR\\(\\d+\\)", "INT");
        ddl = ddl.replaceAll("(?i)(?<![_a-zA-Z0-9])YEAR(?![_a-zA-Z0-9])", "INT");

        // 4. 移除 MySQL 特有语法
        ddl = ddl.replaceAll("(?i)\\s+COMMENT\\s+('[^']*'|\"[^\"]*\")", "");
        ddl = ddl.replaceAll("(?i)\\s+UNSIGNED\\s+", " ");
        ddl = ddl.replaceAll("(?i)\\s+UNSIGNED", "");
        ddl = ddl.replaceAll("(?i)\\s+ON\\s+UPDATE\\s+CURRENT_TIMESTAMP", "");
        ddl = ddl.replaceAll("(?i)\\s+AUTO_INCREMENT", "");
        ddl = ddl.replaceAll("(?i)\\s+CHARACTER\\s+SET\\s+\\w+", "");
        ddl = ddl.replaceAll("(?i)\\s+COLLATE\\s+\\w+", "");

        // 5. 移除 AFTER/FIRST（MySQL 列位置指定，达梦不支持）
        ddl = ddl.replaceAll("(?i)\\s+AFTER\\s+\\w+", "");
        ddl = ddl.replaceAll("(?i)\\s+FIRST(?=\\s*$|\\s*;)", "");

        // 5.1 ADD COLUMN 带 NOT NULL 但没有 DEFAULT 时，根据类型补充默认值
        // 达梦对已有数据的表执行 ADD COLUMN ... NOT NULL 会报"违反非空约束"
        if (ddl.toUpperCase().contains("ADD")) {
            if (ddl.toUpperCase().contains("NOT NULL") && !ddl.toUpperCase().contains("DEFAULT")) {
                String defaultValue = inferDefaultValue(ddl);
                if (defaultValue != null) {
                    // 在 NOT NULL 后面插入 DEFAULT 子句
                    ddl = ddl.replaceAll("(?i)(NOT\\s+NULL)", "$1 DEFAULT " + defaultValue);
                } else {
                    // 无法推断类型（如 BLOB），退化为去掉 NOT NULL
                    ddl = ddl.replaceAll("(?i)\\s+NOT\\s+NULL", "");
                }
            }
        }

        // 6. 移除 MODIFY COLUMN 中的 COLUMN 关键字（达梦仅支持 MODIFY col_name type）
        ddl = ddl.replaceAll("(?i)MODIFY\\s+COLUMN\\s+", "MODIFY ");

        // 6.1 转换为大写
        ddl = ddl.toUpperCase();

        // 7. 修正数值类型精度（添加单词边界防止匹配列名中的类型关键字）
        ddl = ddl.replaceAll("(?<![_A-Z0-9])INT\\(\\d+\\)", "INT");
        ddl = ddl.replaceAll("(?<![_A-Z0-9])BIGINT\\(\\d+\\)", "BIGINT");
        ddl = ddl.replaceAll("(?<![_A-Z0-9])SMALLINT\\(\\d+\\)", "SMALLINT");
        ddl = ddl.replaceAll("(?<![_A-Z0-9])TINYINT\\(\\d+\\)", "TINYINT");
        ddl = ddl.replaceAll("(?<![_A-Z0-9])DATETIME(?![_A-Z0-9])", "TIMESTAMP");

        // 8. 为标识符加引号
        ddl = quoteAlterTableIdentifiers(ddl);

        // 9. 清理多余空格
        ddl = ddl.replaceAll("\\s+", " ").trim();

        // 10. 添加分号
        if (!ddl.endsWith(";")) ddl += ";";

        return ddl;
    }

    /**
     * 转换 MySQL CHANGE COLUMN 为达梦 DDL
     * MySQL: ALTER TABLE `db`.`table` CHANGE [COLUMN] `old_name` `new_name` varchar(36) ...
     * 达梦: ALTER TABLE "TABLE" RENAME COLUMN "OLD_NAME" TO "NEW_NAME";
     *       ALTER TABLE "TABLE" MODIFY "NEW_NAME" VARCHAR(36);  (如果类型也变了)
     *
     * @return 转换后的达梦 DDL（可能包含多条语句用分号分隔），无法解析时返回 null
     */
    private String convertChangeColumn(String mysqlDDL, String tableName) {
        String ddl = mysqlDDL.trim().replaceAll("`", "");
        if (ddl.endsWith(";")) ddl = ddl.substring(0, ddl.length() - 1).trim();

        // 提取表名: ALTER TABLE [db.]table_name CHANGE ...
        Pattern tablePattern = Pattern.compile(
            "(?i)ALTER\\s+TABLE\\s+(?:\\w+\\.)?([\\w]+)\\s+CHANGE",
            Pattern.CASE_INSENSITIVE
        );
        Matcher tableMatcher = tablePattern.matcher(ddl);
        if (!tableMatcher.find()) return null;
        String dmTableName = DamengIdentifier.convert(tableMatcher.group(1));

        // 提取 CHANGE [COLUMN] old_name new_name column_definition ...
        Pattern changePattern = Pattern.compile(
            "(?i)CHANGE\\s+(?:COLUMN\\s+)?(\\w+)\\s+(\\w+)\\s+(.+)",
            Pattern.CASE_INSENSITIVE
        );
        Matcher changeMatcher = changePattern.matcher(ddl);
        if (!changeMatcher.find()) return null;

        String oldColName = DamengIdentifier.convert(changeMatcher.group(1));
        String newColName = DamengIdentifier.convert(changeMatcher.group(2));
        String columnDef = changeMatcher.group(3).trim();

        // 清理列定义中的 MySQL 特有语法
        columnDef = columnDef.replaceAll("(?i)\\s+COMMENT\\s+('[^']*'|\"[^\"]*\")", "");
        columnDef = columnDef.replaceAll("(?i)\\s+UNSIGNED\\s+", " ");
        columnDef = columnDef.replaceAll("(?i)\\s+UNSIGNED", "");
        columnDef = columnDef.replaceAll("(?i)\\s+ON\\s+UPDATE\\s+CURRENT_TIMESTAMP", "");
        columnDef = columnDef.replaceAll("(?i)\\s+AUTO_INCREMENT", "");
        columnDef = columnDef.replaceAll("(?i)\\s+CHARACTER\\s+SET\\s+\\w+", "");
        columnDef = columnDef.replaceAll("(?i)\\s+COLLATE\\s+\\w+", "");
        columnDef = columnDef.replaceAll("(?i)\\s+AFTER\\s+\\w+", "");
        columnDef = columnDef.replaceAll("(?i)\\s+FIRST(?=\\s*$|\\s*;)", "");

        // 数据类型转换
        columnDef = columnDef.replaceAll("(?i)LONGTEXT", "CLOB");
        columnDef = columnDef.replaceAll("(?i)MEDIUMTEXT", "CLOB");
        columnDef = columnDef.replaceAll("(?i)TINYTEXT", "VARCHAR(4000)");
        columnDef = columnDef.replaceAll("(?i)(?<!\\w)TEXT(?!\\w)", "CLOB");
        columnDef = columnDef.replaceAll("(?i)LONGBLOB", "BLOB");
        columnDef = columnDef.replaceAll("(?i)MEDIUMBLOB", "BLOB");
        columnDef = columnDef.replaceAll("(?i)TINYBLOB", "BLOB");
        columnDef = columnDef.replaceAll("(?i)DOUBLE\\(\\d+,\\d+\\)", "DOUBLE");
        columnDef = columnDef.replaceAll("(?i)DOUBLE\\(\\d+\\)", "DOUBLE");
        columnDef = columnDef.replaceAll("(?i)FLOAT\\(\\d+,\\d+\\)", "FLOAT");
        columnDef = columnDef.replaceAll("(?i)FLOAT\\(\\d+\\)", "FLOAT");
        columnDef = columnDef.replaceAll("(?i)YEAR\\(\\d+\\)", "INT");
        columnDef = columnDef.replaceAll("(?i)YEAR", "INT");
        columnDef = columnDef.toUpperCase();
        columnDef = columnDef.replaceAll("INT\\(\\d+\\)", "INT");
        columnDef = columnDef.replaceAll("BIGINT\\(\\d+\\)", "BIGINT");
        columnDef = columnDef.replaceAll("SMALLINT\\(\\d+\\)", "SMALLINT");
        columnDef = columnDef.replaceAll("TINYINT\\(\\d+\\)", "TINYINT");
        columnDef = columnDef.replaceAll("DATETIME", "TIMESTAMP");
        columnDef = columnDef.replaceAll("\\s+", " ").trim();

        List<String> statements = new ArrayList<>();

        // 1. 如果列名变了，生成 RENAME COLUMN
        if (!oldColName.equals(newColName)) {
            statements.add("ALTER TABLE " + DamengIdentifier.quote(dmTableName) + " RENAME COLUMN " + DamengIdentifier.quote(oldColName) + " TO " + DamengIdentifier.quote(newColName) + ";");
        }

        // 2. 生成 MODIFY 语句（修改列类型/约束）
        // columnDef 示例: "VARCHAR(36) DEFAULT NULL" 或 "INT NOT NULL"
        if (!columnDef.isEmpty()) {
            statements.add("ALTER TABLE " + DamengIdentifier.quote(dmTableName) + " MODIFY " + DamengIdentifier.quote(newColName) + " " + columnDef + ";");
        }

        if (statements.isEmpty()) return null;
        return String.join("\n", statements);
    }

    /**
     * 根据 DDL 中的数据类型推断合理的默认值
     * 用于 ADD COLUMN ... NOT NULL 但没有 DEFAULT 的场景
     *
     * @param ddl 当前 DDL 语句
     * @return 默认值字面量，无法推断时返回 null
     */
    private String inferDefaultValue(String ddl) {
        String upper = ddl.toUpperCase();
        // 字符串类型
        if (upper.contains("VARCHAR") || upper.contains("CHAR") || upper.contains("CLOB")) {
            return "''";
        }
        // 整数类型
        if (upper.contains("INT") || upper.contains("BIGINT") || upper.contains("SMALLINT") || upper.contains("TINYINT")) {
            return "0";
        }
        // 浮点/定点类型
        if (upper.contains("DECIMAL") || upper.contains("NUMERIC") || upper.contains("FLOAT") || upper.contains("DOUBLE") || upper.contains("REAL")) {
            return "0";
        }
        // 日期时间类型
        if (upper.contains("TIMESTAMP") || upper.contains("DATETIME")) {
            return "CURRENT_TIMESTAMP";
        }
        if (upper.contains("DATE")) {
            return "CURRENT_DATE";
        }
        if (upper.contains("TIME")) {
            return "CURRENT_TIMESTAMP";
        }
        // 布尔类型
        if (upper.contains("BOOLEAN") || upper.contains("BIT")) {
            return "0";
        }
        // BLOB 等二进制类型无法给合理默认值
        return null;
    }

    /**
     * 为 ALTER TABLE 语句中的标识符加引号（通过 DamengIdentifier 统一策略）
     * 处理 ALTER TABLE name ADD/DROP/MODIFY [COLUMN] col_name ...
     */
    private String quoteAlterTableIdentifiers(String ddl) {
        // 为表名加引号: ALTER TABLE NAME → ALTER TABLE "NAME"
        Pattern tableNamePattern = Pattern.compile("(ALTER\\s+TABLE\\s+)(\\w+)");
        Matcher tableNameMatcher = tableNamePattern.matcher(ddl);
        if (tableNameMatcher.find()) {
            String tName = tableNameMatcher.group(2);
            ddl = tableNameMatcher.replaceFirst("$1" + Matcher.quoteReplacement(DamengIdentifier.quote(tName)));
        }

        // 为 ADD [COLUMN] 后的列名加引号（只在列名后跟数据类型时处理，避免误匹配 ADD INDEX/PRIMARY/UNIQUE 等）
        String typePattern = "(?=\\s+(?:VARCHAR|CHAR|INT|BIGINT|SMALLINT|TINYINT|DECIMAL|NUMERIC|FLOAT|DOUBLE|REAL|DATE|TIME|TIMESTAMP|CLOB|BLOB|BOOLEAN|BIT|IDENTITY))";
        Pattern addPattern = Pattern.compile("(ADD\\s+(?:COLUMN\\s+)?)(\\w+)(" + typePattern + ")");
        Matcher addMatcher = addPattern.matcher(ddl);
        if (addMatcher.find()) {
            String colName = addMatcher.group(2);
            ddl = addMatcher.replaceFirst("$1" + Matcher.quoteReplacement(DamengIdentifier.quote(colName)) + "$3");
        }

        // 为 MODIFY [COLUMN] 后的列名加引号
        Pattern modifyPattern = Pattern.compile("(MODIFY\\s+(?:COLUMN\\s+)?)(\\w+)(" + typePattern + ")");
        Matcher modifyMatcher = modifyPattern.matcher(ddl);
        if (modifyMatcher.find()) {
            String colName = modifyMatcher.group(2);
            ddl = modifyMatcher.replaceFirst("$1" + Matcher.quoteReplacement(DamengIdentifier.quote(colName)) + "$3");
        }

        // 为 DROP [COLUMN] 后的列名加引号
        Pattern dropPattern = Pattern.compile("(DROP\\s+(?:COLUMN\\s+)?)(\\w+)(?=\\s*;|\\s*$|\\s*,)");
        Matcher dropMatcher = dropPattern.matcher(ddl);
        if (dropMatcher.find()) {
            String colName = dropMatcher.group(2);
            ddl = dropMatcher.replaceFirst("$1" + Matcher.quoteReplacement(DamengIdentifier.quote(colName)));
        }

        return ddl;
    }

    /**
     * 为 DDL 中的所有列名加引号（避免保留字问题）
     */
    private String quoteColumnNamesInDDL(String ddl) {
        // 找到 CREATE TABLE ... ( 的位置
        Pattern tablePattern = Pattern.compile(
            "CREATE\\s+TABLE\\s+[^(]*\\(",
            Pattern.CASE_INSENSITIVE
        );
        Matcher tableMatcher = tablePattern.matcher(ddl);
        if (tableMatcher.find()) {
            int tableStart = tableMatcher.end();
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
            
            String tableContent = ddl.substring(tableStart, tableEnd);
            String beforeTable = ddl.substring(0, tableStart);
            String afterTable = ddl.substring(tableEnd);
            
            Pattern colDefPattern = Pattern.compile(
                "(^|,|\\s)(\"?)([A-Z_][A-Z0-9_]*)(\"?)\\s+([A-Z]+(?:\\s*\\([^)]+\\))?)",
                Pattern.CASE_INSENSITIVE | Pattern.MULTILINE
            );
            Matcher colDefMatcher = colDefPattern.matcher(tableContent);
            StringBuffer colDefBuffer = new StringBuffer();
            while (colDefMatcher.find()) {
                String prefix = colDefMatcher.group(1);
                String quoteBefore = colDefMatcher.group(2);
                String colName = colDefMatcher.group(3);
                String quoteAfter = colDefMatcher.group(4);
                String dataType = colDefMatcher.group(5);
                
                if (!quoteBefore.isEmpty() || !quoteAfter.isEmpty()) {
                    colDefMatcher.appendReplacement(colDefBuffer, colDefMatcher.group(0));
                    continue;
                }
                
                if (SQL_KEYWORDS.contains(colName.toUpperCase())) {
                    colDefMatcher.appendReplacement(colDefBuffer, colDefMatcher.group(0));
                    continue;
                }
                
                Set<String> dataTypes = Stream.of(
                    "VARCHAR", "CHAR", "TEXT", "CLOB", "BLOB", "INT", "INTEGER", "BIGINT", 
                    "SMALLINT", "TINYINT", "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL", 
                    "DATE", "TIME", "TIMESTAMP", "DATETIME", "BOOLEAN", "BIT"
                ).collect(Collectors.toSet());
                
                String dataTypeName = dataType.split("\\s*\\(")[0].trim().toUpperCase();
                if (!dataTypes.contains(dataTypeName)) {
                    colDefMatcher.appendReplacement(colDefBuffer, colDefMatcher.group(0));
                    continue;
                }
                
                String replacement = prefix + "\"" + colName + "\" " + dataType;
                colDefMatcher.appendReplacement(colDefBuffer, replacement);
            }
            colDefMatcher.appendTail(colDefBuffer);
            tableContent = colDefBuffer.toString();
            
            ddl = beforeTable + tableContent + afterTable;
        }
        
        // 为 PRIMARY KEY (列名) 中的列名加引号
        Pattern primaryKeyPattern = Pattern.compile(
            "PRIMARY\\s+KEY\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE
        );
        Matcher primaryKeyMatcher = primaryKeyPattern.matcher(ddl);
        StringBuffer primaryKeyBuffer = new StringBuffer();
        while (primaryKeyMatcher.find()) {
            String cols = primaryKeyMatcher.group(1);
            String[] colArray = cols.split(",");
            StringBuilder quotedCols = new StringBuilder();
            for (int i = 0; i < colArray.length; i++) {
                if (i > 0) quotedCols.append(", ");
                String col = colArray[i].trim();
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
        
        // 为 FOREIGN KEY (列名) REFERENCES 表名(列名) 中的列名加引号
        Pattern foreignKeyPattern = Pattern.compile(
            "FOREIGN\\s+KEY\\s*\\(([^)]+)\\)\\s+REFERENCES\\s+(\\w+)\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE
        );
        Matcher foreignKeyMatcher = foreignKeyPattern.matcher(ddl);
        StringBuffer foreignKeyBuffer = new StringBuffer();
        while (foreignKeyMatcher.find()) {
            String fkCols = foreignKeyMatcher.group(1);
            String refTable = foreignKeyMatcher.group(2);
            String refCols = foreignKeyMatcher.group(3);
            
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
        
        return ddl;
    }
}

