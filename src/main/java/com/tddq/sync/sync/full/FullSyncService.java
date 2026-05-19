package com.tddq.sync.sync.full;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.database.dameng.DamengUtil;
import com.tddq.sync.ddl.strategy.DdlStrategy;
import com.tddq.sync.ddl.strategy.DefaultDdlStrategy;
import com.tddq.sync.ddl.strategy.SkipDdlStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 全量同步服务
 */
public class FullSyncService {
    private static final Logger logger = LoggerFactory.getLogger(FullSyncService.class);
    private final SyncConfig config;
    private final DdlStrategy ddlStrategy;
    private final Map<String, List<String>> tableColumnsCache = new ConcurrentHashMap<>();

    public FullSyncService() {
        this.config = SyncConfig.getInstance();
        // 根据配置选择DDL策略
        if (config.isSyncTableStructure()) {
            this.ddlStrategy = new DefaultDdlStrategy();
        } else {
            this.ddlStrategy = new SkipDdlStrategy();
        }
    }

    /**
     * 全量同步表
     */
    public void syncTable(String tableName) throws Exception {
        logger.info("开始全量同步表: {}", tableName);
        
        try (Connection mysqlConn = ConnectionManager.getMysqlConnection();
             Connection damengConn = ConnectionManager.getDamengConnection()) {

            // 1. 同步表结构（如果配置启用）
            ddlStrategy.syncTableStructure(mysqlConn, damengConn, tableName);
            
            // 如果未开启创建表，检查目标表是否存在
            if (!config.isSyncTableStructure() && !ddlStrategy.tableExists(damengConn, tableName)) {
                logger.warn("表 {} 在目标库中不存在，且未开启表结构同步，跳过该表同步", tableName);
                return;
            }

            boolean fkDisabled = false;
            List<DamengUtil.TableConstraintRef> referencingForeignKeys = Collections.emptyList();
            if (config.isFullSyncDisableForeignKeys()) {
                try {
                    referencingForeignKeys = DamengUtil.disableReferencingForeignKeys(damengConn, tableName);
                } catch (SQLException e) {
                    logger.warn("表 {} 关闭被引用外键失败，继续同步但清空表可能受引用约束影响", tableName, e);
                }
                try {
                    DamengUtil.disableTableForeignKeys(damengConn, tableName);
                    fkDisabled = true;
                } catch (SQLException e) {
                    logger.warn("表 {} 关闭外键检查失败，继续同步但可能受外键影响", tableName, e);
                }
            }

            // 全量同步时临时禁用触发器（避免触发器向审计表等写入失败）
            boolean triggersDisabled = false;
            try {
                DamengUtil.disableTableTriggers(damengConn, tableName);
                triggersDisabled = true;
            } catch (SQLException e) {
                logger.warn("表 {} 禁用触发器失败，继续同步但可能受触发器影响", tableName, e);
            }

            try {
                // 2. 同步表数据
                syncTableData(mysqlConn, damengConn, tableName);
            } finally {
                if (triggersDisabled) {
                    try {
                        DamengUtil.enableTableTriggers(damengConn, tableName);
                    } catch (SQLException e) {
                        logger.error("表 {} 重新启用触发器失败，请手动处理", tableName, e);
                    }
                }
                if (fkDisabled) {
                    try {
                        DamengUtil.enableTableForeignKeys(damengConn, tableName);
                    } catch (SQLException e) {
                        logger.error("表 {} 重新开启外键检查失败，请手动处理", tableName, e);
                    }
                }
                if (referencingForeignKeys != null && !referencingForeignKeys.isEmpty()) {
                    try {
                        DamengUtil.enableReferencingForeignKeys(damengConn, referencingForeignKeys);
                    } catch (SQLException e) {
                        logger.error("表 {} 重新开启被引用外键失败，请手动处理", tableName, e);
                    }
                }
            }

            logger.info("表 {} 全量同步完成", tableName);
        }
    }

    /**
     * 同步表数据
     */
    private void syncTableData(Connection mysqlConn, Connection damengConn, String tableName) throws Exception {
        // 1. 清空目标表（如果配置启用）
        if (config.isFullSyncClearTable()) {
            clearTargetTable(damengConn, tableName);
        }

        // 2. 装载数据
        loadTableData(mysqlConn, damengConn, tableName);
    }

    /**
     * 仅装载数据（不清空），供 syncTableData 和 loadTableOnly 复用
     */
    private void loadTableData(Connection mysqlConn, Connection damengConn, String tableName) throws Exception {
        // 获取表列信息（复用缓存，避免重复读取结构）
        List<String> mysqlColumns = getCachedTableColumns(mysqlConn, tableName);
        if (mysqlColumns.isEmpty()) {
            logger.warn("表 {} 没有列信息，跳过数据同步", tableName);
            return;
        }

        // 获取达梦目标表的列集合，计算交集，避免引用达梦中不存在的列
        Set<String> damengColumnSet = getDamengColumns(damengConn, tableName);
        List<String> columns;
        if (damengColumnSet.isEmpty()) {
            // 达梦表可能刚创建，列信息应与 MySQL 一致
            columns = mysqlColumns;
        } else {
            columns = new ArrayList<>();
            for (String col : mysqlColumns) {
                if (damengColumnSet.contains(col.toUpperCase())) {
                    columns.add(col);
                } else {
                    logger.warn("全量同步: 表 {} 的列 {} 在达梦目标表中不存在，已跳过", tableName, col);
                }
            }
            if (columns.isEmpty()) {
                logger.error("全量同步: 表 {} MySQL 与达梦列完全不匹配，跳过数据同步", tableName);
                return;
            }
        }

        // 3. 根据同步策略决定同步方式
        String strategy = config.getFullSyncStrategy(tableName);
        String orderedSingleInsertRule = config.getFullSyncOrderByColumn(tableName);
        
        // 如果配置了 strategy 为 SINGLE，使用单条插入模式
        if ("SINGLE".equals(strategy)) {
            if (orderedSingleInsertRule != null) {
                syncTableDataWithOrderedSingleInsert(mysqlConn, damengConn, tableName, columns, orderedSingleInsertRule);
                return;
            } else {
                logger.warn("表 {} 配置了 SINGLE 策略但未配置 order-by，将使用默认批量同步方式", tableName);
            }
        }
        
        // 如果配置了 strategy 为 ALL，或未配置 strategy 但配置了 order-by（向后兼容），使用批量同步
        // 向后兼容：如果配置了 order-by 但未配置 strategy，使用单条插入
        if (orderedSingleInsertRule != null && strategy == null) {
            // 向后兼容：原有逻辑，配置了 order-by 就使用单条插入
            syncTableDataWithOrderedSingleInsert(mysqlConn, damengConn, tableName, columns, orderedSingleInsertRule);
            return;
        }
        
        // 4. 使用批量同步（流式或非流式）
        if (config.isFullSyncStreamingEnabled()) {
            syncTableDataWithStreaming(mysqlConn, damengConn, tableName, columns);
        } else {
            syncTableDataWithoutStreaming(mysqlConn, damengConn, tableName, columns);
        }
    }

    /**
     * 仅清空目标表（两阶段模式使用）。
     * @param hasInboundFk 该表是否有入向 FK（被其他表引用）
     */
    public void clearTableOnly(String tableName, boolean hasInboundFk) throws Exception {
        logger.info("两阶段清空: {}, hasInboundFk={}", tableName, hasInboundFk);
        try (Connection damengConn = ConnectionManager.getDamengConnection()) {
            if (hasInboundFk) {
                // 有入向 FK，直接 DELETE（避免 TRUNCATE 元数据限制）
                deleteTargetTable(damengConn, tableName);
            } else {
                clearTargetTable(damengConn, tableName);
            }
        }
    }

    /**
     * 仅装载数据到目标表（两阶段模式使用，不清空）。
     */
    public void loadTableOnly(String tableName) throws Exception {
        logger.info("两阶段装载: {}", tableName);
        try (Connection mysqlConn = ConnectionManager.getMysqlConnection();
             Connection damengConn = ConnectionManager.getDamengConnection()) {

            ddlStrategy.syncTableStructure(mysqlConn, damengConn, tableName);

            if (!config.isSyncTableStructure() && !ddlStrategy.tableExists(damengConn, tableName)) {
                logger.warn("表 {} 在目标库中不存在，跳过装载", tableName);
                return;
            }

            // 禁用触发器
            boolean triggersDisabled = false;
            try {
                DamengUtil.disableTableTriggers(damengConn, tableName);
                triggersDisabled = true;
            } catch (SQLException e) {
                logger.warn("表 {} 禁用触发器失败，继续装载", tableName, e);
            }

            try {
                loadTableData(mysqlConn, damengConn, tableName);
            } finally {
                if (triggersDisabled) {
                    try {
                        DamengUtil.enableTableTriggers(damengConn, tableName);
                    } catch (SQLException e) {
                        logger.error("表 {} 重新启用触发器失败", tableName, e);
                    }
                }
            }
        }
        logger.info("两阶段装载完成: {}", tableName);
    }

    /**
     * 仅使用 DELETE 清空表
     */
    private void deleteTargetTable(Connection damengConn, String tableName) throws SQLException {
        String upperTableName = tableName.toUpperCase();
        String deleteSql = "DELETE FROM \"" + upperTableName + "\"";
        try (Statement stmt = damengConn.createStatement()) {
            int deletedRows = stmt.executeUpdate(deleteSql);
            logger.info("表 {} 已清空（DELETE），删除 {} 条记录", tableName, deletedRows);
        }
    }

    /**
     * 清空目标表
     * 先尝试 TRUNCATE（更快），如果失败（通常是因为外键约束）则使用 DELETE
     */
    private void clearTargetTable(Connection damengConn, String tableName) throws SQLException {
        String upperTableName = tableName.toUpperCase();
        
        // 先尝试 TRUNCATE（更快，但可能因为外键约束失败）
        String truncateSql = "TRUNCATE TABLE \"" + upperTableName + "\"";
        try (Statement stmt = damengConn.createStatement()) {
            stmt.execute(truncateSql);
            logger.info("表 {} 已清空（TRUNCATE）", tableName);
            return;
        } catch (SQLException e) {
            // TRUNCATE 失败，可能是外键约束导致的，改用 DELETE
            logger.debug("表 {} TRUNCATE 失败，改用 DELETE: {}", tableName, e.getMessage());
        }
        
        // 使用 DELETE 清空表（可以处理外键约束）
        String deleteSql = "DELETE FROM \"" + upperTableName + "\"";
        try (Statement stmt = damengConn.createStatement()) {
            int deletedRows = stmt.executeUpdate(deleteSql);
            logger.info("表 {} 已清空（DELETE），删除 {} 条记录", tableName, deletedRows);
        } catch (SQLException e) {
            logger.error("清空表 {} 失败", tableName, e);
            throw e;
        }
    }

    /**
     * 使用流式读取同步表数据（推荐方式）
     */
    private void syncTableDataWithStreaming(Connection mysqlConn, Connection damengConn, String tableName, List<String> columns) throws Exception {
        int batchSize = config.getBatchSize();
        String selectSql = buildSelectSql(tableName, columns);
        
        // 保存原始自动提交状态
        boolean originalAutoCommit = mysqlConn.getAutoCommit();
        int originalIsolationLevel = mysqlConn.getTransactionIsolation();
        
        try {
            // 显式开启事务，设置隔离级别为 REPEATABLE READ（确保一致性快照）
            mysqlConn.setAutoCommit(false);
            mysqlConn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            
            try (PreparedStatement selectStmt = mysqlConn.prepareStatement(selectSql, 
                    ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                selectStmt.setFetchSize(batchSize);
                
                try (ResultSet rs = selectStmt.executeQuery()) {
                    List<List<Object>> batch = new ArrayList<>();
                    long totalCount = 0;

                    while (rs.next()) {
                        List<Object> row = new ArrayList<>();
                        for (int i = 1; i <= columns.size(); i++) {
                            row.add(rs.getObject(i));
                        }
                        batch.add(row);

                        if (batch.size() >= batchSize) {
                            try {
                                DamengUtil.batchInsert(damengConn, tableName, columns, batch);
                                totalCount += batch.size();
                                logger.info("表 {} 已同步 {} 条数据", tableName, totalCount);
                            } catch (SQLException e) {
                                // 检查是否是唯一约束错误
                                String errorMsg = e.getMessage();
                                if (errorMsg != null && errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件")) {
                                    // 唯一约束错误，抛出异常，表示该表需要延后同步
                                    logger.warn("表 {} 遇到唯一约束冲突，批次大小={}，将延后同步", tableName, batch.size());
                                    throw new FullSyncUniqueConstraintException(tableName, 
                                        "表 " + tableName + " 在全量同步过程中遇到唯一约束冲突，需要延后同步", e);
                                } else {
                                    // 其他错误，抛出异常
                                    throw e;
                                }
                            }
                            batch.clear();
                        }
                    }

                    // 插入剩余数据
                    if (!batch.isEmpty()) {
                        try {
                            DamengUtil.batchInsert(damengConn, tableName, columns, batch);
                            totalCount += batch.size();
                        } catch (SQLException e) {
                            // 检查是否是唯一约束错误
                            String errorMsg = e.getMessage();
                            if (errorMsg != null && errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件")) {
                                // 唯一约束错误，抛出异常，表示该表需要延后同步
                                logger.warn("表 {} 遇到唯一约束冲突，批次大小={}，将延后同步", tableName, batch.size());
                                throw new FullSyncUniqueConstraintException(tableName, 
                                    "表 " + tableName + " 在全量同步过程中遇到唯一约束冲突，需要延后同步", e);
                            } else {
                                // 其他错误，抛出异常
                                throw e;
                            }
                        }
                    }

                    logger.info("表 {} 数据同步完成，共 {} 条", tableName, totalCount);
                }
            }
            
            // 提交事务
            mysqlConn.commit();
            
        } catch (SQLException e) {
            // 回滚事务
            mysqlConn.rollback();
            logger.error("表 {} 流式同步失败，已回滚", tableName, e);
            throw e;
        } finally {
            // 恢复原始状态
            mysqlConn.setAutoCommit(originalAutoCommit);
            mysqlConn.setTransactionIsolation(originalIsolationLevel);
        }
    }

    /**
     * 按指定排序逐条插入数据（针对自引用等特殊外键场景）
     */
    private void syncTableDataWithOrderedSingleInsert(Connection mysqlConn, Connection damengConn, String tableName,
                                                      List<String> columns, String orderByClause) throws Exception {
        logger.info("表 {} 启用顺序单条插入模式，ORDER BY {}", tableName, orderByClause);
        int fetchSize = Math.max(1, config.getBatchSize());
        StringBuilder selectSqlBuilder = new StringBuilder(buildSelectSql(tableName, columns));
        if (orderByClause != null && !orderByClause.isEmpty()) {
            selectSqlBuilder.append(" ORDER BY ").append(orderByClause);
        }
        String selectSql = selectSqlBuilder.toString();

        boolean originalAutoCommit = mysqlConn.getAutoCommit();
        int originalIsolationLevel = mysqlConn.getTransactionIsolation();

        try {
            mysqlConn.setAutoCommit(false);
            mysqlConn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);

            try (PreparedStatement selectStmt = mysqlConn.prepareStatement(selectSql,
                    ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                selectStmt.setFetchSize(fetchSize);

                try (ResultSet rs = selectStmt.executeQuery()) {
                    List<List<Object>> singleRowBatch = new ArrayList<>(1);
                    long totalCount = 0;

                    while (rs.next()) {
                        List<Object> row = new ArrayList<>(columns.size());
                        for (int i = 1; i <= columns.size(); i++) {
                            row.add(rs.getObject(i));
                        }
                        singleRowBatch.clear();
                        singleRowBatch.add(row);
                        try {
                            DamengUtil.batchInsert(damengConn, tableName, columns, singleRowBatch);
                            totalCount++;
                            if (totalCount % 1000 == 0) {
                                logger.info("表 {} 单条同步进度：{} 条", tableName, totalCount);
                            }
                        } catch (SQLException e) {
                            String errorMsg = e.getMessage();
                            if (errorMsg != null && errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件")) {
                                logger.warn("表 {} 单条插入遇到唯一约束冲突，记录位置：{}，将延后同步", tableName, totalCount);
                                throw new FullSyncUniqueConstraintException(tableName,
                                        "表 " + tableName + " 在单条同步过程中遇到唯一约束冲突，需要延后同步", e);
                            } else {
                                throw e;
                            }
                        }
                    }

                    logger.info("表 {} 顺序单条插入完成，共 {} 条", tableName, totalCount);
                }
            }

            mysqlConn.commit();
        } catch (SQLException e) {
            mysqlConn.rollback();
            logger.error("表 {} 顺序单条插入失败，已回滚", tableName, e);
            throw e;
        } finally {
            mysqlConn.setAutoCommit(originalAutoCommit);
            mysqlConn.setTransactionIsolation(originalIsolationLevel);
        }
    }

    /**
     * 不使用流式读取同步表数据（兼容模式）
     */
    private void syncTableDataWithoutStreaming(Connection mysqlConn, Connection damengConn, String tableName, List<String> columns) throws Exception {
        int batchSize = config.getBatchSize();
        String selectSql = buildSelectSql(tableName, columns);
        
        try (PreparedStatement selectStmt = mysqlConn.prepareStatement(selectSql, 
                ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            selectStmt.setFetchSize(batchSize);
            
            try (ResultSet rs = selectStmt.executeQuery()) {
                List<List<Object>> batch = new ArrayList<>();
                long totalCount = 0;

                while (rs.next()) {
                    List<Object> row = new ArrayList<>();
                    for (int i = 1; i <= columns.size(); i++) {
                        row.add(rs.getObject(i));
                    }
                    batch.add(row);

                    if (batch.size() >= batchSize) {
                        try {
                            DamengUtil.batchInsert(damengConn, tableName, columns, batch);
                            totalCount += batch.size();
                            logger.info("表 {} 已同步 {} 条数据", tableName, totalCount);
                        } catch (SQLException e) {
                            // 检查是否是唯一约束错误
                            String errorMsg = e.getMessage();
                            if (errorMsg != null && errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件")) {
                                // 唯一约束错误，抛出异常，表示该表需要延后同步
                                logger.warn("表 {} 遇到唯一约束冲突，批次大小={}，将延后同步", tableName, batch.size());
                                throw new FullSyncUniqueConstraintException(tableName, 
                                    "表 " + tableName + " 在全量同步过程中遇到唯一约束冲突，需要延后同步", e);
                            } else {
                                // 其他错误，抛出异常
                                throw e;
                            }
                        }
                        batch.clear();
                    }
                }

                // 插入剩余数据
                if (!batch.isEmpty()) {
                    try {
                        DamengUtil.batchInsert(damengConn, tableName, columns, batch);
                        totalCount += batch.size();
                    } catch (SQLException e) {
                        // 检查是否是唯一约束错误
                        String errorMsg = e.getMessage();
                        if (errorMsg != null && errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件")) {
                            // 唯一约束错误，抛出异常，表示该表需要延后同步
                            logger.warn("表 {} 遇到唯一约束冲突，批次大小={}，将延后同步", tableName, batch.size());
                            throw new FullSyncUniqueConstraintException(tableName, 
                                "表 " + tableName + " 在全量同步过程中遇到唯一约束冲突，需要延后同步", e);
                        } else {
                            // 其他错误，抛出异常
                            throw e;
                        }
                    }
                }

                logger.info("表 {} 数据同步完成，共 {} 条", tableName, totalCount);
            }
        }
    }

    /**
     * 获取表的列名列表（带缓存，避免全量阶段重复读取）
     */
    private List<String> getCachedTableColumns(Connection conn, String tableName) throws SQLException {
        String key = tableName.toLowerCase();
        List<String> cached = tableColumnsCache.get(key);
        if (cached != null) {
            return cached;
        }
        List<String> columns = fetchTableColumns(conn, tableName);
        List<String> unmodifiable = Collections.unmodifiableList(columns);
        tableColumnsCache.put(key, unmodifiable);
        return unmodifiable;
    }

    private List<String> fetchTableColumns(Connection conn, String tableName) throws SQLException {
        List<String> columns = new ArrayList<>();
        String sql = "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, tableName);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME"));
                }
            }
        }
        return columns;
    }

    /**
     * 构建显式列名的 SELECT SQL（避免 SELECT * 导致列位置不匹配）
     */
    private String buildSelectSql(String tableName, List<String> columns) {
        StringBuilder sb = new StringBuilder("SELECT ");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append("`").append(columns.get(i)).append("`");
        }
        sb.append(" FROM `").append(tableName).append("`");
        return sb.toString();
    }

    /**
     * 获取达梦表的列名集合（大写）
     */
    private Set<String> getDamengColumns(Connection conn, String tableName) throws SQLException {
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
}

