package com.tddq.sync.sync.execution;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.config.TableDependencyXmlParser;
import com.tddq.sync.sync.execution.phase.*;
import com.tddq.sync.sync.full.TwoPhaseFullExecutor;
import com.tddq.sync.sync.full.TwoPhaseReport;
import com.tddq.sync.util.TableDependencyResolver;
import com.tddq.sync.util.TableTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * 两阶段无外键全量执行策略。
 * 全量阶段使用 TwoPhaseFullExecutor（清空→装载），
 * 之后复用 CheckPhase 和 IncrementalPhase。
 */
public class TwoPhaseExecutionStrategy implements TableSyncExecutionStrategy {
    private static final Logger logger = LoggerFactory.getLogger(TwoPhaseExecutionStrategy.class);

    @Override
    public void execute(TableTopology topology, SyncContext context) {
        SyncConfig config = context.getSyncConfig();

        // 构建同步表集合（小写）
        Set<String> syncTableSet = new LinkedHashSet<>();
        for (String t : context.getTableOrder()) {
            if (t != null && !t.trim().isEmpty()) {
                syncTableSet.add(t.trim().toLowerCase());
            }
        }

        // 获取依赖解析器
        TableDependencyResolver resolver = null;
        TableDependencyXmlParser.TableConfigResult tableConfig = context.getTableConfig();
        if (tableConfig != null) {
            resolver = tableConfig.getDependencyResolver();
        }

        // 执行两阶段全量
        if (config.isEnableFullSync()) {
            logger.info("== 两阶段全量开始 (two_phase_no_fk) ==");
            TwoPhaseReport reporter = new TwoPhaseReport(
                    java.util.UUID.randomUUID().toString().substring(0, 8));
            TwoPhaseFullExecutor executor = new TwoPhaseFullExecutor(
                    context.getFullSyncService(), topology,
                    context.getTableExecutor(), syncTableSet, resolver, reporter);
            executor.execute();
            logger.info("== 两阶段全量结束 ==");
        }

        // 复用检查和增量阶段
        PhaseContext phaseContext = new PhaseContext(topology, context);
        // 标记所有表为已完成（全量已由 TwoPhaseFullExecutor 处理）
        for (String table : syncTableSet) {
            phaseContext.markTableCompleted(table);
        }

        if (config.isEnableIncrementalSync()) {
            logger.info("== 阶段: 增量 ==");
            new IncrementalPhase().execute(phaseContext);
        }
    }
}
