package com.tddq.sync.sync.incremental;

import com.alibaba.otter.canal.client.CanalConnector;
import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.Message;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.connector.CanalConnectorFactory;
import com.tddq.sync.sync.incremental.dlq.TableEpochManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Canal 消息分发器
 * 使用共享 connector 模式，避免多个 connector 竞争消费消息导致数据丢失
 */
public class CanalMessageDispatcher {
    private static final Logger logger = LoggerFactory.getLogger(CanalMessageDispatcher.class);
    
    private final CanalConnector connector;
    private final SyncConfig config;
    private volatile boolean running = false;
    private Thread dispatchThread;
    
    // 表名 -> 增量同步服务的映射
    private final Map<String, IncrementalSyncService> serviceMap = new ConcurrentHashMap<>();
    private final List<DdlEventListener> ddlListeners = new CopyOnWriteArrayList<>();
    
    // 全量同步状态跟踪：表名 -> 是否正在全量同步
    private final Map<String, Boolean> fullSyncStatusMap = new ConcurrentHashMap<>();
    private final TableEpochManager tableEpochManager = TableEpochManager.getInstance();
    
    // 延迟消息队列：表名 -> 延迟消息列表
    private final Map<String, List<DelayedMessage>> delayedMessageMap = new ConcurrentHashMap<>();
    
    // 正在处理延迟消息的表：表名 -> 是否正在处理
    private final Map<String, Boolean> processingDelayedMessagesMap = new ConcurrentHashMap<>();
    
    // 统计信息
    private long totalBatches = 0;
    private long totalEntries = 0;
    private long emptyMessageCount = 0;
    private long delayedBatches = 0;
    
    // 重连状态跟踪
    private volatile long lastReconnectAttemptTime = 0;
    private static final long RECONNECT_COOLDOWN_MS = 10000; // 重连冷却时间：10秒
    
    public CanalMessageDispatcher() {
        this.config = SyncConfig.getInstance();
        this.connector = CanalConnectorFactory.createConnector();
        // 注册 DDL 转发监听器（先执行 DDL，再清除缓存）
        addDdlEventListener(new DdlForwardingListener());
        // 注册 DDL 缓存清除监听器
        addDdlEventListener(new CacheInvalidationDdlListener());
    }
    
    /**
     * 注册表的增量同步服务
     */
    public void registerService(String tableName, IncrementalSyncService service) {
        serviceMap.put(tableName.toLowerCase(), service);
        tableEpochManager.ensureTable(tableName);
        logger.info("注册表增量同步服务: {}", tableName);
    }
    
    /**
     * 注销表的增量同步服务
     */
    public void unregisterService(String tableName) {
        serviceMap.remove(tableName.toLowerCase());
        logger.info("注销表增量同步服务: {}", tableName);
    }

    /**
     * 标记表开始全量同步
     */
    public void markTableFullSyncStarted(String tableName) {
        String tableKey = tableName.toLowerCase();
        fullSyncStatusMap.put(tableKey, true);
        long epoch = tableEpochManager.startNewFullEpoch(tableName);
        logger.info("标记表 {} 开始全量同步（epoch={}），后续消息将延迟处理", tableName, epoch);
    }

    /**
     * 标记表全量同步完成
     */
    public void markTableFullSyncCompleted(String tableName) {
        String tableKey = tableName.toLowerCase();
        fullSyncStatusMap.put(tableKey, false);
        logger.info("标记表 {} 全量同步完成，开始处理延迟消息", tableName);
        
        // 处理该表的延迟消息
        processDelayedMessages(tableKey);
    }

    /**
     * 检查表是否正在全量同步
     */
    private boolean isTableInFullSync(String tableName) {
        return fullSyncStatusMap.getOrDefault(tableName.toLowerCase(), false);
    }

    /**
     * 延迟消息封装类
     */
    private static class DelayedMessage {
        final long batchId;
        final List<CanalEntry.Entry> entries;
        
        DelayedMessage(long batchId, List<CanalEntry.Entry> entries) {
            this.batchId = batchId;
            this.entries = new ArrayList<>(entries);
        }
    }
    

    /**
     * 将消息添加到延迟队列
     */
    private void addToDelayedQueue(String tableName, long batchId, List<CanalEntry.Entry> entries) {
        String tableKey = tableName.toLowerCase();
        delayedMessageMap.computeIfAbsent(tableKey, k -> new ArrayList<>())
                .add(new DelayedMessage(batchId, entries));
        delayedBatches++;
        logger.debug("表 {} 的消息 batchId={} 已加入延迟队列，当前延迟批次={}", tableName, batchId, delayedBatches);
    }

    /**
     * 处理延迟消息
     */
    private void processDelayedMessages(String tableKey) {
        List<DelayedMessage> delayedMessages = delayedMessageMap.remove(tableKey);
        if (delayedMessages == null || delayedMessages.isEmpty()) {
            logger.debug("表 {} 没有延迟消息需要处理", tableKey);
            return;
        }

        // 标记开始处理延迟消息
        processingDelayedMessagesMap.put(tableKey, true);
        
        try {
            logger.info("开始处理表 {} 的延迟消息，共 {} 个批次", tableKey, delayedMessages.size());
            
            IncrementalSyncService service = serviceMap.get(tableKey);
            if (service == null) {
                logger.warn("表 {} 的增量同步服务未注册，跳过延迟消息处理", tableKey);
                return;
            }

            for (DelayedMessage delayedMsg : delayedMessages) {
                try {
                    // 按表名分组处理延迟消息
                    List<CanalEntry.Entry> tableEntries = new ArrayList<>();
                    for (CanalEntry.Entry entry : delayedMsg.entries) {
                        if (entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
                            String entryTableName = entry.getHeader().getTableName();
                            if (tableKey.equals(entryTableName.toLowerCase())) {
                                tableEntries.add(entry);
                            }
                        }
                    }

                    if (!tableEntries.isEmpty()) {
                        service.processBatch(delayedMsg.batchId, tableEntries);
                        logger.debug("已处理表 {} 的延迟消息 batchId={}，共 {} 条entry", 
                            tableKey, delayedMsg.batchId, tableEntries.size());
                    }
                } catch (Exception e) {
                    logger.error("处理表 {} 的延迟消息失败: batchId={}", tableKey, delayedMsg.batchId, e);
                }
            }

            logger.info("表 {} 的延迟消息处理完成，共处理 {} 个批次", tableKey, delayedMessages.size());
        } finally {
            // 标记处理完成
            processingDelayedMessagesMap.put(tableKey, false);
        }
    }
    
    /**
     * 检查是否正在处理延迟消息（全局）
     * @return 如果任何表正在处理延迟消息，返回true
     */
    public boolean isProcessingDelayedMessages() {
        return processingDelayedMessagesMap.values().stream()
                .anyMatch(processing -> Boolean.TRUE.equals(processing));
    }
    
    /**
     * 检查指定表是否正在处理延迟消息
     * @param tableName 表名
     * @return 如果该表正在处理延迟消息，返回true
     */
    public boolean isProcessingDelayedMessages(String tableName) {
        return processingDelayedMessagesMap.getOrDefault(tableName.toLowerCase(), false);
    }
    
    /**
     * 获取正在处理延迟消息的表列表
     * @return 正在处理延迟消息的表名列表
     */
    public List<String> getTablesProcessingDelayedMessages() {
        List<String> tables = new ArrayList<>();
        for (Map.Entry<String, Boolean> entry : processingDelayedMessagesMap.entrySet()) {
            if (Boolean.TRUE.equals(entry.getValue())) {
                tables.add(entry.getKey());
            }
        }
        return tables;
    }
    
    /**
     * 获取指定表的延迟消息数量
     * @param tableName 表名
     * @return 该表的延迟消息批次数量
     */
    public int getDelayedMessageCount(String tableName) {
        List<DelayedMessage> messages = delayedMessageMap.get(tableName.toLowerCase());
        return messages != null ? messages.size() : 0;
    }
    
    /**
     * 获取所有表的延迟消息总数
     * @return 所有表的延迟消息批次总数
     */
    public int getTotalDelayedMessageCount() {
        return delayedMessageMap.values().stream()
                .mapToInt(List::size)
                .sum();
    }
    
    /**
     * 获取有延迟消息的表列表
     * @return 有延迟消息的表名列表
     */
    public List<String> getTablesWithDelayedMessages() {
        List<String> tables = new ArrayList<>();
        for (Map.Entry<String, List<DelayedMessage>> entry : delayedMessageMap.entrySet()) {
            if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                tables.add(entry.getKey());
            }
        }
        return tables;
    }
    
    /**
     * 注册 DDL 事件监听器
     */
    public void addDdlEventListener(DdlEventListener listener) {
        if (listener != null) {
            ddlListeners.add(listener);
            logger.info("注册 DDL 事件监听器: {}", listener.getClass().getSimpleName());
        }
    }

    /**
     * 注销 DDL 事件监听器
     */
    public void removeDdlEventListener(DdlEventListener listener) {
        if (listener != null) {
            ddlListeners.remove(listener);
            logger.info("注销 DDL 事件监听器: {}", listener.getClass().getSimpleName());
        }
    }
    
    /**
     * 启动消息分发器
     */
    public void start() {
        if (running) {
            logger.warn("消息分发器已在运行");
            return;
        }
        
        running = true;
        
        // 连接 Canal
        connectWithRetry();
        
        // 启动分发线程
        dispatchThread = new Thread(this::dispatchMessages, "CanalDispatcher");
        dispatchThread.setDaemon(false);
        dispatchThread.start();
        
        logger.info("Canal 消息分发器已启动，已注册 {} 个表", serviceMap.size());
    }
    
    /**
     * 停止消息分发器
     */
    public void stop() {
        if (!running) {
            return;
        }
        
        logger.info("开始停止 Canal 消息分发器");
        running = false;
        
        // 等待分发线程结束
        if (dispatchThread != null) {
            try {
                dispatchThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        
        // 断开连接
        if (connector != null) {
            try {
                connector.disconnect();
            } catch (Exception e) {
                logger.error("断开 Canal 连接失败", e);
            }
        }
        
        logger.info("Canal 消息分发器已停止");
    }
    
    /**
     * 连接重试机制
     */
    private void connectWithRetry() {
        int maxRetries = config.getCanalRetryMax();
        int retryCount = 0;
        long baseDelay = config.getCanalRetryDelay();
        
        while (running && retryCount < maxRetries) {
            try {
                connector.connect();
                String subscribePattern = config.getCanalSubscribe();
                connector.subscribe(subscribePattern);
                
                // 如果配置了丢弃历史消息，则调用rollback()从当前位置开始读取
                if (config.isCanalRollbackOnConnect()) {
                    connector.rollback();
                    logger.info("已丢弃历史消息，将从当前位置开始读取");
                }
                
                logger.info("Canal 连接成功: 订阅规则={}, destination={}, host={}:{}, 丢弃历史消息={}", 
                    subscribePattern, config.getCanalDestination(), 
                    config.getCanalHost(), config.getCanalPort(),
                    config.isCanalRollbackOnConnect());
                return;
            } catch (Exception e) {
                retryCount++;
                long delay = baseDelay * (1L << Math.min(retryCount, 5)); // 指数退避，最大32秒
                logger.warn("Canal 连接失败，{} 秒后重试 ({}/{})", delay / 1000, retryCount, maxRetries, e);
                
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        
        if (retryCount >= maxRetries) {
            logger.error("Canal 连接失败，已达到最大重试次数");
            throw new RuntimeException("无法连接到 Canal 服务器");
        }
    }
    
    /**
     * 消息分发循环
     */
    private void dispatchMessages() {
        logger.info("开始 Canal 消息分发循环");
        
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                // 获取消息（带超时）
                Message message = connector.getWithoutAck(
                    config.getCanalBatchSize(),
                    (long) config.getCanalTimeout(),
                    TimeUnit.MILLISECONDS
                );
                
                long batchId = message.getId();
                List<CanalEntry.Entry> entries = message.getEntries();
                int size = entries.size();
                
                // 如果没有消息，继续下一次循环
                if (batchId == -1 || size == 0) {
                    emptyMessageCount++;
                    if (emptyMessageCount % 10 == 0) {
                        logger.debug("等待 Canal 消息中: 空消息次数={}, 已处理批次={}", 
                            emptyMessageCount, totalBatches);
                    }
                    continue;
                }
                
                totalBatches++;
                totalEntries += size;
                
                logger.info("收到 Canal 消息: batchId={}, entry数量={}, 已注册表={}", 
                    batchId, size, serviceMap.size());
                
                // 按表名分组分发消息
                Map<String, List<CanalEntry.Entry>> tableEntries = new HashMap<>();
                boolean hasDelayedMessages = false;
                
                for (CanalEntry.Entry entry : entries) {
                    if (entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
                        CanalEntry.RowChange rowChange;
                        try {
                            rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
                        } catch (Exception parseEx) {
                            logger.error("解析 Canal ROWDATA entry 失败: table={}, entryType={}",
                                entry.getHeader().getTableName(), entry.getEntryType(), parseEx);
                            continue;
                        }
                        
                        if (rowChange.getIsDdl()) {
                            notifyDdlListeners(entry, rowChange);
                            continue;
                        }

                        String entryTableName = entry.getHeader().getTableName();
                        String tableKey = entryTableName.toLowerCase();
                        
                        // 只处理已注册的表
                        if (serviceMap.containsKey(tableKey)) {
                            // 检查表是否正在全量同步
                            if (isTableInFullSync(tableKey)) {
                                // 表正在全量同步，延迟处理
                                hasDelayedMessages = true;
                                addToDelayedQueue(tableKey, batchId, java.util.Collections.singletonList(entry));
                                logger.debug("表 {} 正在全量同步，消息 batchId={} 已加入延迟队列", tableKey, batchId);
                            } else {
                                // 表未在全量同步，正常处理
                                tableEntries.computeIfAbsent(tableKey, k -> new java.util.ArrayList<>()).add(entry);
                            }
                        } else {
                            logger.debug("跳过未注册表的消息: batchId={}, table={}", batchId, entryTableName);
                        }
                    } else {
                        handleNonRowDataEntry(entry);
                    }
                }
                
                // 分发消息到对应的服务（只处理非延迟的消息）
                for (Map.Entry<String, List<CanalEntry.Entry>> entry : tableEntries.entrySet()) {
                    String tableName = entry.getKey();
                    List<CanalEntry.Entry> tableEntryList = entry.getValue();
                    IncrementalSyncService service = serviceMap.get(tableName);
                    
                    if (service != null) {
                        try {
                            service.processBatch(batchId, tableEntryList);
                        } catch (Exception e) {
                            logger.error("分发消息到表 {} 失败: batchId={}", tableName, batchId, e);
                        }
                    }
                }
                
                // ACK 确认消息（无论是否有延迟消息，都ACK，因为延迟消息已经保存）
                connector.ack(batchId);
                if (hasDelayedMessages) {
                    logger.debug("已确认消息: batchId={}（包含延迟消息）", batchId);
                } else {
                    logger.debug("已确认消息: batchId={}", batchId);
                }
                
            } catch (Exception e) {
                // 检查线程中断状态
                if (Thread.currentThread().isInterrupted()) {
                    logger.info("分发线程被中断，准备退出");
                    break;
                }
                
                // 检查是否是连接相关的异常，需要重连
                if (isConnectionException(e)) {
                    long currentTime = System.currentTimeMillis();
                    long timeSinceLastReconnect = currentTime - lastReconnectAttemptTime;
                    
                    // 如果距离上次重连尝试不足冷却时间，等待一段时间再重试
                    if (timeSinceLastReconnect < RECONNECT_COOLDOWN_MS) {
                        long waitTime = RECONNECT_COOLDOWN_MS - timeSinceLastReconnect;
                        logger.warn("距离上次重连尝试不足 {} 秒，等待 {} 秒后再重试", 
                            RECONNECT_COOLDOWN_MS / 1000, waitTime / 1000);
                        try {
                            Thread.sleep(waitTime);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                    
                    logger.error("检测到连接异常，尝试重连: {}", e.getClass().getSimpleName(), e);
                    lastReconnectAttemptTime = System.currentTimeMillis();
                    reconnect();
                } else {
                    logger.error("分发 Canal 消息失败", e);
                    // 其他异常，短暂等待后重试
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        
        if (Thread.currentThread().isInterrupted()) {
            logger.info("分发线程已中断，退出循环");
        }
        
        logger.info("Canal 消息分发循环结束: 总批次={}, 总消息={}", totalBatches, totalEntries);
    }
    
    /**
     * 判断是否是连接相关的异常
     */
    private boolean isConnectionException(Exception e) {
        // 网络IO异常
        if (e instanceof IOException || e instanceof SocketException || e instanceof SocketTimeoutException) {
            return true;
        }
        
        // Canal 客户端异常
        String exceptionClass = e.getClass().getName();
        if (exceptionClass.contains("Canal") || exceptionClass.contains("Client")) {
            return true;
        }
        
        // 检查异常消息中是否包含连接相关的关键词
        String message = e.getMessage();
        if (message != null) {
            String lowerMessage = message.toLowerCase();
            return lowerMessage.contains("connection") || 
                   lowerMessage.contains("reset") || 
                   lowerMessage.contains("broken") ||
                   lowerMessage.contains("closed") ||
                   lowerMessage.contains("timeout") ||
                   lowerMessage.contains("网络") ||
                   lowerMessage.contains("连接");
        }
        
        return false;
    }
    
    /**
     * 重连 Canal
     */
    private void reconnect() {
        int maxReconnectAttempts = 3;
        int attempt = 0;
        
        while (running && attempt < maxReconnectAttempts) {
            try {
                logger.info("尝试重连 Canal (第 {}/{} 次)", attempt + 1, maxReconnectAttempts);
                
                // 先断开旧连接
                try {
                    connector.disconnect();
                } catch (Exception disconnectEx) {
                    logger.warn("断开旧连接时出现异常（可忽略）", disconnectEx);
                }
                
                // 等待一段时间再重连
                Thread.sleep(2000);
                
                // 重新连接
                connectWithRetry();
                
                logger.info("Canal 重连成功");
                return;
            } catch (Exception e) {
                attempt++;
                logger.error("Canal 重连失败 (第 {}/{} 次)", attempt, maxReconnectAttempts, e);
                
                if (attempt < maxReconnectAttempts) {
                    try {
                        // 指数退避：2秒、4秒、8秒
                        long delay = 2000L * (1L << (attempt - 1));
                        logger.info("{} 秒后重试重连", delay / 1000);
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        
        if (attempt >= maxReconnectAttempts) {
            logger.error("Canal 重连失败，已达到最大重试次数 {}", maxReconnectAttempts);
            // 不抛出异常，让循环继续，等待下次重试机会
        }
    }

    private void handleNonRowDataEntry(CanalEntry.Entry entry) {
        if (ddlListeners.isEmpty()) {
            return;
        }
        try {
            CanalEntry.RowChange rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
            if (rowChange.getIsDdl()) {
                notifyDdlListeners(entry, rowChange);
            }
        } catch (Exception ex) {
            logger.debug("解析非 ROWDATA Entry 失败，entryType={}", entry.getEntryType(), ex);
        }
    }

    private void notifyDdlListeners(CanalEntry.Entry entry, CanalEntry.RowChange rowChange) {
        if (ddlListeners.isEmpty()) {
            return;
        }

        String schemaName = entry.getHeader().getSchemaName();
        String tableName = entry.getHeader().getTableName();
        CanalEntry.EventType eventType = rowChange.getEventType();
        String sql = rowChange.getSql();

        for (DdlEventListener listener : ddlListeners) {
            try {
                listener.onDdlEvent(schemaName, tableName, eventType, sql);
            } catch (Exception listenerEx) {
                logger.error("DDL 事件监听器处理失败", listenerEx);
            }
        }
    }
}
