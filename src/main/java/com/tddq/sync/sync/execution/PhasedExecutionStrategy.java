package com.tddq.sync.sync.execution;

import com.tddq.sync.sync.execution.phase.CheckPhase;
import com.tddq.sync.sync.execution.phase.DependencyPhase;
import com.tddq.sync.sync.execution.phase.ExecutionPhase;
import com.tddq.sync.sync.execution.phase.FullBulkPhase;
import com.tddq.sync.sync.execution.phase.IncrementalPhase;
import com.tddq.sync.sync.execution.phase.PhaseContext;
import com.tddq.sync.sync.execution.phase.RegistrationPhase;
import com.tddq.sync.util.TableTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * 分阶段同步执行策略：注册→依赖→全量→检查→增量。
 */
public class PhasedExecutionStrategy implements TableSyncExecutionStrategy {
    private static final Logger logger = LoggerFactory.getLogger(PhasedExecutionStrategy.class);
    private final List<ExecutionPhase> phases = Arrays.asList(
            new RegistrationPhase(),
            new DependencyPhase(),
            new FullBulkPhase(),
            new CheckPhase(),
            new IncrementalPhase()
    );

    @Override
    public void execute(TableTopology topology, SyncContext context) {
        PhaseContext phaseContext = new PhaseContext(topology, context);
        for (ExecutionPhase phase : phases) {
            logger.info("== 阶段开始: {} ==", phase.name());
            phase.execute(phaseContext);
        }

        if (phaseContext.hasUnfinishedTables()) {
            logger.warn("分阶段同步结束，但仍有未完成的表: {}", phaseContext.getUnfinishedTables());
        } else {
            logger.info("分阶段同步完成，所有表全量同步成功");
        }
    }
}


