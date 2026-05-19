package com.tddq.sync.sync.execution.phase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 检查阶段：串行重试未完成的表。
 */
public class CheckPhase implements ExecutionPhase {
    private static final Logger logger = LoggerFactory.getLogger(CheckPhase.class);

    @Override
    public void execute(PhaseContext context) {
        List<String> unfinished = context.getUnfinishedTables();
        if (unfinished.isEmpty()) {
            logger.info("阶段[检查] 所有表已完成全量同步");
            return;
        }

        int maxCycles = Math.max(1, context.getSyncConfig().getFkRetryMaxCycles());
        int retriesPerCycle = Math.max(1, context.getSyncConfig().getFkRetryMax());
        long delay = Math.max(0, context.getSyncConfig().getFkRetryDelay());

        Deque<String> queue = new ArrayDeque<>(unfinished);
        Map<String, Integer> cycles = new HashMap<>();

        logger.info("阶段[检查] 开始，对 {} 张未完成表进行串行重试", queue.size());

        while (!queue.isEmpty()) {
            String table = queue.poll();
            int currentCycle = cycles.getOrDefault(table, 0);
            if (currentCycle >= maxCycles) {
                logger.error("表 {} 已达到最大重试轮次 {}，放弃", table, maxCycles);
                continue;
            }

            boolean success = retryTable(context, table, retriesPerCycle, delay);
            if (!success) {
                cycles.put(table, currentCycle + 1);
                queue.offer(table);
            }
        }
    }

    private boolean retryTable(PhaseContext context, String table, int retries, long delay) {
        for (int attempt = 1; attempt <= retries; attempt++) {
            if (attempt > 1 && delay > 0) {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    logger.warn("重试表 {} 时线程被中断", table);
                    return false;
                }
            }

            logger.info("检查阶段重试表 {} (attempt={}/{})", table, attempt, retries);
            if (context.runFullSync(table)) {
                return true;
            }
        }
        logger.warn("表 {} 在检查阶段经过 {} 次重试仍失败，将进入下一轮", table, retries);
        return false;
    }
}


