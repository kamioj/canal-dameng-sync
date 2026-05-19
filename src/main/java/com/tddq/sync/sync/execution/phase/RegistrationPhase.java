package com.tddq.sync.sync.execution.phase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 注册阶段：确保消息分发器与表清单准备就绪。
 */
public class RegistrationPhase implements ExecutionPhase {
    private static final Logger logger = LoggerFactory.getLogger(RegistrationPhase.class);

    @Override
    public void execute(PhaseContext context) {
        logger.info("阶段[注册] 开始，目标表数量 {}", context.getOrderedTables().size());
        if (context.isIncrementalEnabled()) {
            logger.info("增量同步已启用，将在检查阶段后初始化 Canal 连接以获取最新点位");
        } else {
            logger.info("未启用增量同步，注册阶段仅记录表清单");
        }
    }
}


