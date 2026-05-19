# Canal 1.1.8 新特性应用建议

本文档基于 Canal 1.1.8 版本的示例代码，总结了可以应用到当前项目中的新特性和最佳实践。

## 1. 消息确认

### 当前问题
当前代码在 `fetchEntries()` 方法中，无论处理是否成功都会直接 `ack`，这可能导致：
- 处理失败的消息被确认，导致数据丢失
- 无法重试失败的消息

### 改进方案
参考 Canal 1.1.8 示例，应该：
1. **处理成功后才 ack**：只有在所有 entry 处理成功后才确认
2. **处理失败时 **：处理失败也使用 ACK确认, 并将这些记录详细日志, 便于人工修复


## 2. 超时控制

### 当前问题
`getWithoutAck()` 方法没有设置超时时间，可能导致长时间阻塞。

### 改进方案
Canal 1.1.8 支持超时参数：

```java
// 带超时的获取消息
Message message = connector.getWithoutAck(
    config.getCanalBatchSize(), 
    config.getCanalTimeout(),  // 超时时间（毫秒），建议 1000-5000
    null  // TimeUnit，null 表示毫秒
);
```

**配置建议**：
```properties
# Canal 获取消息超时时间（毫秒），建议 1000-5000
canal.timeout=3000
```

## 3. 批量处理优化

### 当前问题
当前代码是逐个处理 entry，效率较低。

### 改进方案
可以批量处理多个 entry，使用事务保证一致性：

```java
private void processBatch(List<CanalEntry.Entry> entries) throws Exception {
    try (Connection conn = ConnectionManager.getDamengConnection()) {
        conn.setAutoCommit(false);
        try {
            for (CanalEntry.Entry entry : entries) {
                if (entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
                    processEntry(entry, conn);
                }
            }
            conn.commit();
            logger.debug("批量处理成功: size={}", entries.size());
        } catch (Exception e) {
            conn.rollback();
            logger.error("批量处理失败，已回滚", e);
            throw e;
        } finally {
            conn.setAutoCommit(true);
        }
    }
}
```

## 4. 连接重试机制

### 当前问题
连接失败后只是简单 sleep，没有指数退避等重试策略。

### 改进方案
实现更智能的重试机制：

```java
private void connectWithRetry() {
    int maxRetries = 10;
    int retryCount = 0;
    long baseDelay = 1000; // 1秒
    
    while (running && retryCount < maxRetries) {
        try {
            connector.connect();
            connector.subscribe(config.getCanalSubscribe());
            logger.info("Canal 连接成功: {}", tableName);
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
        logger.error("Canal 连接失败，已达到最大重试次数: {}", tableName);
        throw new RuntimeException("无法连接到 Canal 服务器");
    }
}
```

## 5. 优雅关闭机制

### 当前问题
停止服务时可能丢失正在处理的消息。

### 改进方案
确保所有消息处理完成后再关闭：

```java
public void stop() {
    if (!running) {
        return;
    }

    running = false;
    
    // 等待处理线程完成
    if (processThread != null) {
        try {
            // 等待队列处理完成
            while (!entryQueue.isEmpty() && processThread.isAlive()) {
                Thread.sleep(100);
            }
            
            processThread.interrupt();
            processThread.join(10000); // 最多等待10秒
            
            if (processThread.isAlive()) {
                logger.warn("处理线程未在预期时间内结束");
            }
        } catch (InterruptedException e) {
            logger.warn("等待处理线程结束被中断", e);
            Thread.currentThread().interrupt();
        }
    }
    
    // 最后断开连接
    try {
        connector.disconnect();
    } catch (Exception e) {
        logger.error("断开 Canal 连接失败", e);
    }

    logger.info("增量同步服务停止: {}", tableName);
}
```



## 8. 异常处理和日志优化

### 改进方案
更详细的异常分类和处理：

```java
private void fetchEntries() {
    while (running) {
        try {
            Message message = connector.getWithoutAck(config.getCanalBatchSize());
            // ... 处理逻辑
        } catch (InterruptedException e) {
            logger.info("拉取线程被中断，准备退出");
            Thread.currentThread().interrupt();
            break;
        } catch (CanalClientException e) {
            // Canal 客户端异常，可能需要重连
            logger.error("Canal 客户端异常，尝试重连", e);
            reconnect();
        } catch (Exception e) {
            logger.error("拉取 Canal 数据失败: " + tableName, e);
            // 其他异常，短暂等待后重试
            sleepWithInterrupt(1000);
        }
    }
}

private void reconnect() {
    try {
        connector.disconnect();
        Thread.sleep(2000);
        connector.connect();
        connector.subscribe(config.getCanalSubscribe());
        logger.info("Canal 重连成功");
    } catch (Exception e) {
        logger.error("Canal 重连失败", e);
    }
}
```


## 10. 配置增强

### 新增配置项建议

```properties
# ============================================
# Canal 客户端增强配置
# ============================================
# Canal 获取消息超时时间（毫秒）
canal.timeout=3000

# 连接重试最大次数
canal.retry.max=10

# 连接重试基础延迟（毫秒）
canal.retry.delay=1000

# 检查点保存间隔（处理的消息数量）
canal.checkpoint.interval=100

# 批量处理大小（事务中处理的消息数量）
canal.batch.process.size=50
```


