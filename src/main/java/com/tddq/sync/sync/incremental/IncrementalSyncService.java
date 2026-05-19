package com.tddq.sync.sync.incremental;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.handler.basic.HandlerContext;
import com.tddq.sync.handler.delete.DeleteHandler;
import com.tddq.sync.handler.insert.InsertHandler;
import com.tddq.sync.handler.update.UpdateHandler;
import com.tddq.sync.database.dameng.DamengTableOperator;
import com.tddq.sync.util.ErrorLogRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 增量同步服务
 * 基于 Canal 1.1.8 最佳实践实现
 * 使用共享 connector 模式，由 CanalMessageDispatcher 分发消息
 */
public class IncrementalSyncService {
    private static final Logger logger = LoggerFactory.getLogger(IncrementalSyncService.class);
    
    private final String tableName;
    private final SyncConfig config;
    private volatile boolean running = false;
    private ScheduledExecutorService retryExecutor;
    
    // 统计信息
    private long totalProcessedEntries = 0;
    
    // 外键约束错误重试队列
    private final BlockingQueue<RetryTask> retryQueue = new LinkedBlockingQueue<>();
    private final ConcurrentHashMap<String, Integer> retryCountMap = new ConcurrentHashMap<>();
    
    // 处理器
    private final InsertHandler insertHandler;
    private final UpdateHandler updateHandler;
    private final DeleteHandler deleteHandler;

    // 可复用连接（启动时预获取，运行期复用，失效自动重建）
    private volatile Connection reusableConnection;
    private final Object connectionLock = new Object();
    
    /**
     * 错误类型枚举
     */
    private enum ErrorType {
        FOREIGN_KEY,  // 外键约束错误
        UNIQUE_CONSTRAINT  // 唯一约束错误
    }
    
    /**
     * 重试任务
     */
    private static class RetryTask {
        final CanalEntry.Entry entry;
        final String entryKey; // entry 的唯一标识
        final long retryTime; // 重试时间戳
        final int retryCount; // 当前重试次数
        final ErrorType errorType; // 错误类型
        
        RetryTask(CanalEntry.Entry entry, String entryKey, long retryTime, int retryCount, ErrorType errorType) {
            this.entry = entry;
            this.entryKey = entryKey;
            this.retryTime = retryTime;
            this.retryCount = retryCount;
            this.errorType = errorType;
        }
    }
    
    /**
     * 生成 entry 的唯一标识
     */
    private String generateEntryKey(CanalEntry.Entry entry) {
        try {
            // 使用 entry 的序列化字节数组的哈希值作为唯一标识
            byte[] entryBytes = entry.toByteArray();
            int hashCode = java.util.Arrays.hashCode(entryBytes);
            // 加上表名和时间戳，确保唯一性
            String tableName = entry.getHeader().getTableName();
            long timestamp = entry.getHeader().getExecuteTime();
            return String.format("%s_%d_%d", tableName, timestamp, hashCode);
        } catch (Exception e) {
            // 如果序列化失败，使用备用方案
            String tableName = entry.getHeader().getTableName();
            long timestamp = entry.getHeader().getExecuteTime();
            long logPos = entry.getHeader().getLogfileOffset();
            return String.format("%s_%d_%d", tableName, timestamp, logPos);
        }
    }

    public IncrementalSyncService(String tableName) {
        this.tableName = tableName;
        this.config = SyncConfig.getInstance();
        
        // 初始化处理器
        this.insertHandler = new InsertHandler();
        this.updateHandler = new UpdateHandler();
        this.deleteHandler = new DeleteHandler();
    }

    /**
     * 启动增量同步
     * 注意：现在由 CanalMessageDispatcher 管理 connector，这里只启动重试处理器
     */
    public void start() {
        if (running) {
            logger.warn("增量同步服务已启动: {}", tableName);
            return;
        }

        running = true;

        // 启动重试线程池
        retryExecutor = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "FkRetry-" + tableName);
            t.setDaemon(true);
            return t;
        });
        startRetryProcessor();

        // 连接采用延迟获取策略：首次处理事件时才从连接池获取连接
        // 避免启动时预获取导致大量表场景下耗尽连接池（如876表 > pool.max=20）
        logger.info("增量同步服务启动: {}", tableName);
    }

    /**
     * 停止增量同步（优雅关闭）
     */
    public void stop() {
        if (!running) {
            return;
        }

        logger.info("开始停止增量同步服务: {}", tableName);
        running = false;

        // 停止重试线程池
        if (retryExecutor != null) {
            retryExecutor.shutdown();
            try {
                if (!retryExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                    retryExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                retryExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        synchronized (connectionLock) {
            closeConnectionQuietly(reusableConnection);
            reusableConnection = null;
        }

        logger.info("增量同步服务停止: {}", tableName);
    }
    
    /**
     * 处理一批消息（由 CanalMessageDispatcher 调用）
     */
    public void processBatch(long batchId, List<CanalEntry.Entry> entries) {
        if (!running) {
            logger.warn("增量同步服务未运行，忽略消息: batchId={}, 表={}", batchId, tableName);
            return;
        }
        
        int processedCount = 0;
        for (CanalEntry.Entry entry : entries) {
            if (entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
                String entryTableName = entry.getHeader().getTableName();
                String schemaName = entry.getHeader().getSchemaName();
                CanalEntry.EventType eventType = null;
                try {
                    CanalEntry.RowChange rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
                    eventType = rowChange.getEventType();
                } catch (Exception e) {
                    logger.debug("解析事件类型失败", e);
                }
                
                // 验证表名（应该已经由 dispatcher 过滤，但再次确认）
                if (!tableName.equalsIgnoreCase(entryTableName)) {
                    logger.warn("收到不匹配表的消息: batchId={}, 期望表={}, 实际表={}", 
                        batchId, tableName, entryTableName);
                    continue;
                }
                
                processedCount++;
                totalProcessedEntries++;
                logger.info("处理消息: batchId={}, schema={}, table={}, eventType={}, 累计处理={}", 
                    batchId, schemaName, entryTableName, eventType, totalProcessedEntries);
                
                // 实时处理单个 entry
                try {
                    processEntryRealtime(entry);
                    logger.debug("实时处理成功: batchId={}, table={}, eventType={}", batchId, entryTableName, eventType);
                } catch (Exception e) {
                    logger.error("实时处理失败: batchId={}, table={}, eventType={}", batchId, entryTableName, eventType, e);
                    
                    // 记录失败消息的详细信息
                    try {
                        ErrorLogRecorder.recordError(tableName, entry, e);
                    } catch (Exception logEx) {
                        logger.error("记录错误日志失败", logEx);
                    }
                }
            }
        }
        
        if (processedCount > 0) {
            logger.debug("批次处理完成: batchId={}, 处理数量={}, 表={}", batchId, processedCount, tableName);
        }
    }


    /**
     * 启动重试处理器
     * 使用较小的延迟时间作为基础间隔，实际重试时间由任务自身决定
     */
    private void startRetryProcessor() {
        long baseDelay = Math.min(config.getFkRetryDelay(), config.getUniqueRetryDelay());
        retryExecutor.scheduleWithFixedDelay(() -> {
            if (!running) {
                return;
            }
            
            try {
                processRetryQueue();
            } catch (Exception e) {
                logger.error("处理重试队列失败", e);
            }
        }, baseDelay, baseDelay, TimeUnit.MILLISECONDS);
    }
    
    /**
     * 处理重试队列
     */
    private void processRetryQueue() {
        long currentTime = System.currentTimeMillis();
        List<RetryTask> readyToRetry = new ArrayList<>();
        
        // 检查队列大小，避免内存溢出（使用两个队列的最大值）
        int maxQueueSize = Math.max(config.getFkRetryQueueMax(), config.getUniqueRetryQueueMax());
        if (retryQueue.size() > maxQueueSize) {
            logger.warn("约束错误重试队列已满 ({}), 丢弃最旧的任务", retryQueue.size());
            // 移除最旧的任务
            for (int i = 0; i < retryQueue.size() - maxQueueSize; i++) {
                RetryTask task = retryQueue.poll();
                if (task != null) {
                    logger.warn("丢弃重试任务: 表={}, 错误类型={}, 重试次数={}", 
                        tableName, task.errorType, task.retryCount);
                    retryCountMap.remove(task.entryKey);
                }
            }
        }
        
        // 收集可以重试的任务
        List<RetryTask> tempList = new ArrayList<>();
        retryQueue.drainTo(tempList);
        
        for (RetryTask task : tempList) {
            if (currentTime >= task.retryTime) {
                readyToRetry.add(task);
            } else {
                // 还没到重试时间，放回队列
                retryQueue.offer(task);
            }
        }
        
        // 执行重试
        for (RetryTask task : readyToRetry) {
            try {
                String errorTypeName = task.errorType == ErrorType.FOREIGN_KEY ? "外键约束" : "唯一约束";
                int maxRetry = task.errorType == ErrorType.FOREIGN_KEY ? 
                    config.getFkRetryMax() : config.getUniqueRetryMax();
                logger.info("重试处理{}错误: 表={}, 重试次数={}/{}", 
                    errorTypeName, tableName, task.retryCount, maxRetry);
                
                processEntryRealtime(task.entry);
                
                // 重试成功，移除重试计数
                retryCountMap.remove(task.entryKey);
                logger.info("{}错误重试成功: 表={}, 重试次数={}", errorTypeName, tableName, task.retryCount);
            } catch (Exception e) {
                // 检查是否仍然是约束错误（外键约束或唯一约束）
                boolean isForeignKeyError = false;
                boolean isUniqueConstraintError = false;
                if (e instanceof SQLException) {
                    SQLException sqlEx = (SQLException) e;
                    String errorMsg = sqlEx.getMessage();
                    if (errorMsg != null) {
                        if (errorMsg.contains("违反引用约束")) {
                            isForeignKeyError = true;
                        } else if (errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件")) {
                            isUniqueConstraintError = true;
                        }
                    }
                }
                
                // 确定错误类型（保持原错误类型，除非错误类型发生了变化）
                ErrorType currentErrorType = task.errorType;
                if (isForeignKeyError && task.errorType != ErrorType.FOREIGN_KEY) {
                    currentErrorType = ErrorType.FOREIGN_KEY;
                } else if (isUniqueConstraintError && task.errorType != ErrorType.UNIQUE_CONSTRAINT) {
                    currentErrorType = ErrorType.UNIQUE_CONSTRAINT;
                }
                
                // 根据错误类型获取相应的重试配置
                int maxRetry = currentErrorType == ErrorType.FOREIGN_KEY ? 
                    config.getFkRetryMax() : config.getUniqueRetryMax();
                long retryDelay = currentErrorType == ErrorType.FOREIGN_KEY ? 
                    config.getFkRetryDelay() : config.getUniqueRetryDelay();
                String errorTypeName = currentErrorType == ErrorType.FOREIGN_KEY ? "外键约束" : "唯一约束";
                
                boolean isConstraintError = isForeignKeyError || isUniqueConstraintError;
                
                if (isConstraintError && task.retryCount < maxRetry) {
                    // 仍然是约束错误，且未达到最大重试次数，继续重试
                    int nextRetryCount = task.retryCount + 1;
                    long nextRetryTime = currentTime + retryDelay;
                    RetryTask nextTask = new RetryTask(task.entry, task.entryKey, nextRetryTime, nextRetryCount, currentErrorType);
                    retryQueue.offer(nextTask);
                    retryCountMap.put(task.entryKey, nextRetryCount);
                    logger.warn("{}错误重试失败，将再次重试: 表={}, 重试次数={}/{}", 
                        errorTypeName, tableName, nextRetryCount, maxRetry);
                } else {
                    // 达到最大重试次数或非约束错误
                    retryCountMap.remove(task.entryKey);
                    
                    if (isUniqueConstraintError) {
                        // 唯一约束错误且重试失败，直接ack（不抛出异常），不影响其他表的插入
                        logger.error("唯一约束错误重试失败，已达到最大重试次数，直接ack: 表={}, 重试次数={}", 
                            tableName, task.retryCount);
                    } else {
                        logger.error("约束错误重试失败，已达到最大重试次数或非约束错误: 表={}, 重试次数={}", 
                            tableName, task.retryCount, e);
                    }
                    
                    // 记录错误日志
                    try {
                        List<CanalEntry.Entry> singleEntry = new ArrayList<>();
                        singleEntry.add(task.entry);
                        ErrorLogRecorder.recordError(tableName, task.entry, e);
                    } catch (Exception logEx) {
                        logger.error("记录错误日志失败", logEx);
                    }
                }
            }
        }
    }
    
    /**
     * 实时处理单个 Entry（每个 entry 使用独立事务）
     * 遇到外键约束错误或唯一约束错误时，会延迟重试
     * 对于唯一约束错误，如果多次重试无果后，直接丢弃此操作并ACK（不抛出异常），不影响其他表的插入
     */
    private void processEntryRealtime(CanalEntry.Entry entry) throws Exception {
        // 每次从连接池借用连接，用完归还（876表共享pool.max=20，不可永久持有）
        Connection conn = ConnectionManager.getDamengConnection();
        try {
            conn.setAutoCommit(false);
            processEntry(entry, conn);
            conn.commit();
        } catch (Exception e) {
            try {
                conn.rollback();
            } catch (Exception rollbackEx) {
                logger.warn("回滚事务时发生异常", rollbackEx);
            }

                // 检查是否是约束错误（外键约束或唯一约束）
                if (e instanceof SQLException) {
                    SQLException sqlEx = (SQLException) e;
                    String errorMsg = sqlEx.getMessage();

                    // 检查是否是外键约束错误
                    boolean isForeignKeyError = errorMsg != null && errorMsg.contains("违反引用约束");
                    // 检查是否是唯一约束错误
                    boolean isUniqueConstraintError = errorMsg != null && errorMsg.contains("违反表") && errorMsg.contains("唯一性约束条件");

                    // 检查是否是列不存在错误（Invalid column name）
                    boolean isInvalidColumnError = errorMsg != null && errorMsg.contains("Invalid column name");

                    if (isInvalidColumnError) {
                        // 列不存在错误：记录日志并跳过，不中断整表同步
                        logger.error("列不存在错误，跳过此条记录: 表={}, 错误={}", tableName, errorMsg);
                        try {
                            ErrorLogRecorder.recordError(tableName, entry, e);
                        } catch (Exception logEx) {
                            logger.error("记录错误日志失败", logEx);
                        }
                        // 不抛出异常，直接返回（相当于ack）
                        return;
                    }

                    if (isForeignKeyError || isUniqueConstraintError) {
                        // 约束错误，尝试延迟重试
                        String entryKey = generateEntryKey(entry);
                        int currentRetryCount = retryCountMap.getOrDefault(entryKey, 0);

                        // 根据错误类型获取相应的重试配置
                        ErrorType errorType = isForeignKeyError ? ErrorType.FOREIGN_KEY : ErrorType.UNIQUE_CONSTRAINT;
                        int maxRetry = errorType == ErrorType.FOREIGN_KEY ?
                            config.getFkRetryMax() : config.getUniqueRetryMax();
                        long retryDelay = errorType == ErrorType.FOREIGN_KEY ?
                            config.getFkRetryDelay() : config.getUniqueRetryDelay();
                        String errorTypeName = errorType == ErrorType.FOREIGN_KEY ? "外键约束" : "唯一约束";

                        if (currentRetryCount < maxRetry) {
                            // 未达到最大重试次数，放入重试队列
                            long retryTime = System.currentTimeMillis() + retryDelay;
                            int nextRetryCount = currentRetryCount + 1;
                            RetryTask retryTask = new RetryTask(entry, entryKey, retryTime, nextRetryCount, errorType);

                            // 检查队列大小限制
                            int queueMax = errorType == ErrorType.FOREIGN_KEY ?
                                config.getFkRetryQueueMax() : config.getUniqueRetryQueueMax();

                            if (retryQueue.size() < queueMax && retryQueue.offer(retryTask)) {
                                retryCountMap.put(entryKey, nextRetryCount);
                                logger.warn("{}错误，已加入重试队列: 表={}, 重试次数={}/{}, 延迟={}ms",
                                    errorTypeName, tableName, nextRetryCount, maxRetry, retryDelay);

                                // 不抛出异常，等待重试
                                return;
                            } else {
                                logger.error("重试队列已满，无法加入重试任务: 表={}, 错误类型={}, 队列大小={}/{}",
                                    tableName, errorTypeName, retryQueue.size(), queueMax);
                            }
                        } else {
                            // 已达到最大重试次数
                            if (isUniqueConstraintError) {
                                // 唯一约束错误且重试失败，直接ack（不抛出异常），不影响其他表的插入
                                logger.error("唯一约束错误，已达到最大重试次数，直接ack: 表={}, 重试次数={}",
                                    tableName, currentRetryCount);
                                retryCountMap.remove(entryKey);

                                // 记录错误日志
                                try {
                                    ErrorLogRecorder.recordError(tableName, entry, e);
                                } catch (Exception logEx) {
                                    logger.error("记录错误日志失败", logEx);
                                }

                                // 不抛出异常，直接返回（相当于ack）
                                return;
                            } else {
                                logger.error("外键约束错误，已达到最大重试次数: 表={}, 重试次数={}",
                                    tableName, currentRetryCount);
                            }
                        }
                    }
                }

                // 非约束错误，或已达到最大重试次数的外键约束错误，抛出异常
                logger.error("实时处理失败，已回滚事务", e);
                throw e;
            } finally {
                // 归还连接到连接池
                closeConnectionQuietly(conn);
            }
    }

    /**
     * 获取可复用连接，若连接失效则自动重建。
     */
    private Connection getOrCreateConnection() throws SQLException {
        synchronized (connectionLock) {
            Connection conn = reusableConnection;
            if (isConnectionValid(conn)) {
                return conn;
            }
            closeConnectionQuietly(conn);
            conn = ConnectionManager.getDamengConnection();
            reusableConnection = conn;
            return conn;
        }
    }

    private boolean isConnectionValid(Connection conn) {
        if (conn == null) {
            return false;
        }
        try {
            return !conn.isClosed() && conn.isValid(2);
        } catch (Exception e) {
            logger.debug("检查连接有效性失败，视为失效连接: {}", tableName, e);
            return false;
        }
    }

    private void invalidateReusableConnection(Connection conn, String reason, Throwable cause) {
        synchronized (connectionLock) {
            if (conn == null || reusableConnection != conn) {
                return;
            }
            logger.warn("连接失效，关闭并等待重建: table={}, reason={}", tableName, reason, cause);
            closeConnectionQuietly(conn);
            reusableConnection = null;
        }
    }

    private boolean isConnectionError(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SQLException) {
                SQLException sqlEx = (SQLException) current;
                String sqlState = sqlEx.getSQLState();
                if (sqlState != null && sqlState.startsWith("08")) {
                    return true;
                }
                String errorMsg = sqlEx.getMessage();
                if (errorMsg != null) {
                    String lowerMsg = errorMsg.toLowerCase(Locale.ROOT);
                    if (lowerMsg.contains("connection") && (lowerMsg.contains("closed")
                        || lowerMsg.contains("reset")
                        || lowerMsg.contains("broken")
                        || lowerMsg.contains("abort")
                        || lowerMsg.contains("refused")
                        || lowerMsg.contains("timeout")
                        || lowerMsg.contains("socket")
                        || lowerMsg.contains("io error")
                        || lowerMsg.contains("communication link failure"))) {
                        return true;
                    }
                    if (errorMsg.contains("连接已关闭")
                        || errorMsg.contains("连接失效")
                        || errorMsg.contains("网络通信异常")
                        || errorMsg.contains("通信链路失败")) {
                        return true;
                    }
                }
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * 处理单个 Entry
     */
    private void processEntry(CanalEntry.Entry entry, Connection conn) throws Exception {
        CanalEntry.RowChange rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
        CanalEntry.EventType eventType = rowChange.getEventType();

        HandlerContext context = new HandlerContext(conn, entry.getHeader().getTableName());
        
        if (eventType == CanalEntry.EventType.INSERT) {
            insertHandler.handle(entry, rowChange, context);
        } else if (eventType == CanalEntry.EventType.UPDATE) {
            updateHandler.handle(entry, rowChange, context);
        } else if (eventType == CanalEntry.EventType.DELETE) {
            deleteHandler.handle(entry, rowChange, context);
        }
    }

    /**
     * 分析外键约束错误，提供详细的错误信息
     */
    private void analyzeForeignKeyError(Connection conn, String errorMsg, List<CanalEntry.Entry> entries) {
        try {
            // 从错误信息中提取约束名称，格式：违反引用约束[CONS134222566]
            Pattern pattern = Pattern.compile("违反引用约束\\[(\\w+)\\]");
            Matcher matcher = pattern.matcher(errorMsg);
            
            if (matcher.find()) {
                String constraintName = matcher.group(1);
                DamengTableOperator.ForeignKeyInfo fkInfo = DamengTableOperator.getForeignKeyByConstraintName(conn, constraintName);
                
                if (fkInfo != null) {
                    logger.error("外键约束违反详情：");
                    logger.error("  约束名称: {}", fkInfo.getConstraintName());
                    logger.error("  表: {} -> 引用表: {}", fkInfo.getTableName(), fkInfo.getReferencedTableName());
                    logger.error("  外键列: {} -> 引用列: {}", 
                        String.join(", ", fkInfo.getColumnNames()),
                        String.join(", ", fkInfo.getReferencedColumnNames()));
                    logger.error("  可能的原因：");
                    logger.error("    1. 引用的父表 {} 中不存在对应的记录", fkInfo.getReferencedTableName());
                    logger.error("    2. 父表数据尚未同步到目标数据库");
                    logger.error("    3. 父表数据在另一个批次中，但还未处理");
                    logger.error("  建议：");
                    logger.error("    1. 检查父表 {} 中是否存在对应的记录", fkInfo.getReferencedTableName());
                    logger.error("    2. 确保父表数据已同步完成");
                    logger.error("    3. 查看错误日志文件获取失败记录的详细信息");
                    
                    // 尝试从 entries 中提取失败的数据信息
                    if (!entries.isEmpty()) {
                        logger.error("  失败的数据批次信息：");
                        for (CanalEntry.Entry entry : entries) {
                            if (entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
                                String entryTableName = entry.getHeader().getTableName();
                                if (entryTableName.equalsIgnoreCase(fkInfo.getTableName())) {
                                    try {
                                        CanalEntry.RowChange rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
                                        if (rowChange.getEventType() == CanalEntry.EventType.INSERT) {
                                            for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {
                                                StringBuilder rowInfo = new StringBuilder("    数据: ");
                                                for (CanalEntry.Column col : rowData.getAfterColumnsList()) {
                                                    if (fkInfo.getColumnNames().contains(col.getName())) {
                                                        rowInfo.append(col.getName()).append("=").append(col.getValue()).append(" ");
                                                    }
                                                }
                                                logger.error(rowInfo.toString());
                                            }
                                        }
                                    } catch (Exception ex) {
                                        logger.debug("解析 entry 失败", ex);
                                    }
                                }
                            }
                        }
                    }
                } else {
                    logger.warn("无法获取约束 {} 的详细信息", constraintName);
                }
            } else {
                logger.warn("无法从错误信息中提取约束名称: {}", errorMsg);
            }
        } catch (Exception ex) {
            logger.warn("分析外键约束错误失败", ex);
        }
    }



    /**
     * 静默关闭连接（归还到连接池），忽略任何异常
     */
    private void closeConnectionQuietly(Connection conn) {
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception e) {
                logger.debug("关闭连接时发生异常", e);
            }
        }
    }


}
