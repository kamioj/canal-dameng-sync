package com.tddq.sync.database.dameng;

import com.tddq.sync.config.SyncConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * 达梦数据库工具类
 * 提供批量插入等操作
 */
public class DamengUtil {
    private static final Logger logger = LoggerFactory.getLogger(DamengUtil.class);

    public static final class TableConstraintRef {
        private final String tableName;
        private final String constraintName;

        public TableConstraintRef(String tableName, String constraintName) {
            this.tableName = tableName;
            this.constraintName = constraintName;
        }

        public String getTableName() {
            return tableName;
        }

        public String getConstraintName() {
            return constraintName;
        }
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
        // 达梦数据库默认将未加引号的标识符转换为大写，所以使用大写表名
        String upperTableName = tableName.toUpperCase();
        // 为列名加引号（与创建表时保持一致，避免保留字问题）
        Function<String, String> quoteColumn = col -> "\"" + col.toUpperCase() + "\"";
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
    public static void batchMerge(Connection conn, String tableName, List<String> columns,
                                  List<List<Object>> rows, List<String> primaryKeys) throws SQLException {
        String upperTableName = tableName.toUpperCase();
        Function<String, String> quoteColumn = col -> "\"" + col.toUpperCase() + "\"";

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
            // 当前批次的行，用于批量失败时逐行重试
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
            int mergeBatchSize = SyncConfig.getInstance().getBatchSize();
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

                if (currentBatchRows.size() >= mergeBatchSize) {
                    try {
                        stmt.executeBatch();
                        conn.commit();
                        totalCount += currentBatchRows.size();
                        logger.debug("MERGE 已处理 {} 条记录", totalCount);
                    } catch (SQLException e) {
                        conn.rollback();
                        if (isReferentialConstraintError(e)) {
                            // 引用约束错误：逐行重试该批次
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
        return msg != null && (msg.contains("违反引用约束") || msg.contains("referential constraint") || msg.contains("refrential constraint"));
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
     * 临时禁用表的外键检查（达梦语法）
     */
    public static void disableTableForeignKeys(Connection conn, String tableName) throws SQLException {
        toggleTableForeignKeys(conn, tableName, false);
    }

    /**
     * 重新启用表的外键检查（达梦语法）
     */
    public static void enableTableForeignKeys(Connection conn, String tableName) throws SQLException {
        toggleTableForeignKeys(conn, tableName, true);
    }

    /**
     * 禁用所有引用当前表的外键约束（用于父表清空/回灌前）
     */
    public static List<TableConstraintRef> disableReferencingForeignKeys(Connection conn, String referencedTableName) throws SQLException {
        return toggleReferencingForeignKeys(conn, referencedTableName, false, null);
    }

    /**
     * 按照之前禁用记录恢复引用当前表的外键约束
     */
    public static void enableReferencingForeignKeys(Connection conn, List<TableConstraintRef> refs) throws SQLException {
        if (refs == null || refs.isEmpty()) {
            return;
        }
        toggleReferencingForeignKeys(conn, null, true, refs);
    }

    private static void toggleTableForeignKeys(Connection conn, String tableName, boolean enable) throws SQLException {
        List<String> fkNames = listForeignKeyConstraints(conn, tableName);
        if (fkNames.isEmpty()) {
            logger.info("表 {} 无外键约束，无需{}", tableName, enable ? "开启" : "关闭");
            return;
        }
        String upperTableName = tableName.toUpperCase();
        String action = enable ? "ENABLE" : "DISABLE";
        try (Statement stmt = conn.createStatement()) {
            for (String fk : fkNames) {
                String sql = "ALTER TABLE \"" + upperTableName + "\" " + action + " CONSTRAINT \"" + fk + "\"";
                logger.info("执行{}外键约束: {}", enable ? "开启" : "关闭", sql);
                stmt.execute(sql);
            }
            logger.info("表 {} 外键检查已{} ({} 个约束)", tableName, enable ? "开启" : "关闭", fkNames.size());
        } catch (SQLException e) {
            logger.error("切换表 {} 外键检查状态失败: {}", tableName, e.getMessage());
            throw e;
        }
    }

    private static List<TableConstraintRef> toggleReferencingForeignKeys(Connection conn,
                                                                         String referencedTableName,
                                                                         boolean enable,
                                                                         List<TableConstraintRef> refs) throws SQLException {
        List<TableConstraintRef> targets = refs;
        if (targets == null) {
            targets = listReferencingForeignKeyConstraints(conn, referencedTableName);
        }
        if (targets.isEmpty()) {
            if (!enable) {
                logger.info("表 {} 无被引用外键约束，无需关闭", referencedTableName);
            }
            return targets;
        }

        String action = enable ? "ENABLE" : "DISABLE";
        try (Statement stmt = conn.createStatement()) {
            for (TableConstraintRef ref : targets) {
                String sql = "ALTER TABLE \"" + ref.getTableName() + "\" " + action
                        + " CONSTRAINT \"" + ref.getConstraintName() + "\"";
                logger.info("执行{}引用外键约束: {}", enable ? "开启" : "关闭", sql);
                stmt.execute(sql);
            }
        } catch (SQLException e) {
            logger.error("{}引用外键约束失败: {}", enable ? "开启" : "关闭", e.getMessage());
            throw e;
        }

        if (!enable) {
            logger.info("表 {} 被引用外键已关闭 ({} 个约束)", referencedTableName, targets.size());
        } else {
            logger.info("被引用外键已开启 ({} 个约束)", targets.size());
        }
        return targets;
    }

    /**
     * 临时禁用表的所有触发器
     */
    public static void disableTableTriggers(Connection conn, String tableName) throws SQLException {
        toggleTableTriggers(conn, tableName, false);
    }

    /**
     * 重新启用表的所有触发器
     */
    public static void enableTableTriggers(Connection conn, String tableName) throws SQLException {
        toggleTableTriggers(conn, tableName, true);
    }

    private static void toggleTableTriggers(Connection conn, String tableName, boolean enable) throws SQLException {
        List<String> triggerNames = listTableTriggers(conn, tableName);
        if (triggerNames.isEmpty()) {
            logger.debug("表 {} 无触发器，无需{}", tableName, enable ? "开启" : "关闭");
            return;
        }
        String action = enable ? "ENABLE" : "DISABLE";
        try (Statement stmt = conn.createStatement()) {
            for (String trigName : triggerNames) {
                String sql = "ALTER TRIGGER \"" + trigName + "\" " + action;
                logger.info("{}触发器: {}", enable ? "启用" : "禁用", sql);
                stmt.execute(sql);
            }
            logger.info("表 {} 触发器已{} ({} 个)", tableName, enable ? "启用" : "禁用", triggerNames.size());
        } catch (SQLException e) {
            logger.error("切换表 {} 触发器状态失败: {}", tableName, e.getMessage());
            throw e;
        }
    }

    private static List<String> listTableTriggers(Connection conn, String tableName) throws SQLException {
        List<String> names = new ArrayList<>();
        String sql = "SELECT TRIGGER_NAME FROM ALL_TRIGGERS WHERE TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, tableName.toUpperCase());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    names.add(rs.getString("TRIGGER_NAME"));
                }
            }
        }
        return names;
    }

    private static List<String> listForeignKeyConstraints(Connection conn, String tableName) throws SQLException {
        List<String> names = new ArrayList<>();
        String owner = SyncConfig.getInstance().getDamengUsername();
        if (owner == null || owner.trim().isEmpty()) {
            owner = conn.getMetaData().getUserName();
        }
        String sql =
                "SELECT DISTINCT CONSTRAINT_NAME " +
                "FROM DBA_CONSTRAINTS " +
                "WHERE OWNER = ? " +
                "  AND TABLE_NAME = ? " +
                "  AND CONSTRAINT_TYPE = 'R' ";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, owner.toUpperCase());
            ps.setString(2, tableName.toUpperCase());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    names.add(rs.getString("CONSTRAINT_NAME"));
                }
            }
        }
        return names;
    }

    private static List<TableConstraintRef> listReferencingForeignKeyConstraints(Connection conn, String referencedTableName) throws SQLException {
        List<TableConstraintRef> refs = new ArrayList<>();
        String table = referencedTableName.toUpperCase();

        // 优先使用 USER_CONSTRAINTS，避免 OWNER 取值与会话用户名格式不一致导致查不到
        String userSql =
                "SELECT fk.TABLE_NAME, fk.CONSTRAINT_NAME " +
                "FROM USER_CONSTRAINTS fk " +
                "JOIN USER_CONSTRAINTS pk ON fk.R_CONSTRAINT_NAME = pk.CONSTRAINT_NAME " +
                "WHERE fk.CONSTRAINT_TYPE = 'R' " +
                "  AND pk.TABLE_NAME = ? ";
        try (PreparedStatement ps = conn.prepareStatement(userSql)) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String tableName = rs.getString("TABLE_NAME");
                    String constraintName = rs.getString("CONSTRAINT_NAME");
                    refs.add(new TableConstraintRef(tableName, constraintName));
                }
            }
        }

        if (!refs.isEmpty()) {
            return refs;
        }

        // 兜底尝试 DBA_CONSTRAINTS（跨 schema 场景）
        String owner = SyncConfig.getInstance().getDamengUsername();
        if (owner == null || owner.trim().isEmpty()) {
            owner = conn.getMetaData().getUserName();
        }

        String dbaSql =
                "SELECT fk.TABLE_NAME, fk.CONSTRAINT_NAME " +
                "FROM DBA_CONSTRAINTS fk " +
                "JOIN DBA_CONSTRAINTS pk " +
                "  ON fk.R_CONSTRAINT_NAME = pk.CONSTRAINT_NAME " +
                " AND fk.OWNER = pk.OWNER " +
                "WHERE fk.OWNER = ? " +
                "  AND fk.CONSTRAINT_TYPE = 'R' " +
                "  AND pk.TABLE_NAME = ? ";
        try (PreparedStatement ps = conn.prepareStatement(dbaSql)) {
            ps.setString(1, owner.toUpperCase());
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String tableName = rs.getString("TABLE_NAME");
                    String constraintName = rs.getString("CONSTRAINT_NAME");
                    refs.add(new TableConstraintRef(tableName, constraintName));
                }
            }
        }
        return refs;
    }
}
