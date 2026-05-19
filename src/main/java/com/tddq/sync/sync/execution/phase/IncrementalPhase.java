package com.tddq.sync.sync.execution.phase;

import com.tddq.sync.sync.incremental.CanalMessageDispatcher;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;

/**
 * 增量阶段：在全量完成后串行注册增量服务并启动消息分发。
 */
public class IncrementalPhase implements ExecutionPhase {
    private static final Logger logger = LoggerFactory.getLogger(IncrementalPhase.class);

    @Override
    public void execute(PhaseContext context) {
        if (!context.isIncrementalEnabled()) {
            logger.info("阶段[增量] 未启用增量同步，跳过");
            return;
        }

        CanalMessageDispatcher dispatcher = context.ensureMessageDispatcher();
        if (dispatcher == null) {
            throw new IllegalStateException("增量阶段无法初始化消息分发器");
        }

        Set<String> incrementalSet = context.getIncrementalTableSet();
        List<IncrementalSyncService> services = context.getIncrementalServices();

        int started = 0;
        for (String table : context.getOrderedTables()) {
            if (!context.isTableCompleted(table)) {
                logger.warn("表 {} 尚未完成全量同步，增量监听跳过", table);
                continue;
            }
            String key = table.toLowerCase();
            if (!incrementalSet.add(key)) {
                continue;
            }
            try {
                IncrementalSyncService service = new IncrementalSyncService(table);
                service.start();
                services.add(service);
                dispatcher.registerService(table, service);
                started++;
                logger.info("表 {} 增量同步服务已注册", table);
            } catch (Exception ex) {
                incrementalSet.remove(key);
                logger.error("表 {} 增量同步服务启动失败", table, ex);
            }
        }

        dispatcher.start();
        logger.info("阶段[增量] 已启动消息分发器，{} 张表进入增量同步", started);
    }
}


