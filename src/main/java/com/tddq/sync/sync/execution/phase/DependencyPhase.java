package com.tddq.sync.sync.execution.phase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 依赖链路阶段：按拓扑顺序串行执行同步。
 */
public class DependencyPhase implements ExecutionPhase {
    private static final Logger logger = LoggerFactory.getLogger(DependencyPhase.class);

    @Override
    public void execute(PhaseContext context) {
        List<String> dependencyTables = context.getDependencyPhaseTables();
        if (dependencyTables.isEmpty()) {
            logger.info("阶段[依赖] 无需执行（未配置依赖链）");
            return;
        }

        logger.info("阶段[依赖] 开始，需串行处理 {} 张表", dependencyTables.size());
        for (String table : dependencyTables) {
            if (context.isTableCompleted(table)) {
                continue;
            }
            logger.info("依赖阶段处理表 {}", table);
            boolean success = context.runFullSync(table);
            if (!success) {
                logger.warn("表 {} 在依赖阶段同步失败，将在后续阶段重试", table);
            }
        }
    }
}


