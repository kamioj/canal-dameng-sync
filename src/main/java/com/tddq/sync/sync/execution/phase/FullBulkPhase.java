package com.tddq.sync.sync.execution.phase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

/**
 * 并发全量阶段：对剩余表使用线程池并行同步。
 */
public class FullBulkPhase implements ExecutionPhase {
    private static final Logger logger = LoggerFactory.getLogger(FullBulkPhase.class);

    @Override
    public void execute(PhaseContext context) {
        List<String> pendingTables = context.getUnfinishedTables();
        if (pendingTables.isEmpty()) {
            logger.info("阶段[全量并发] 无待处理表，跳过");
            return;
        }

        ExecutorService executor = context.getTableExecutor();
        if (executor == null) {
            throw new IllegalStateException("并发阶段缺少线程池");
        }

        logger.info("阶段[全量并发] 开始，目标 {} 张表", pendingTables.size());
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (String table : pendingTables) {
            CompletableFuture<Void> future = CompletableFuture.runAsync(() -> context.runFullSync(table), executor);
            futures.add(future);
        }
        for (CompletableFuture<Void> future : futures) {
            try {
                future.get();
            } catch (Exception e) {
                logger.error("等待并发全量任务完成失败", e);
            }
        }
        logger.info("阶段[全量并发] 结束");
    }
}


