package com.tddq.sync.sync.execution;

import com.tddq.sync.config.SyncConfig;

/**
 * 表同步执行策略工厂（Factory 模式）
 * 负责创建不同的执行策略实例
 */
public class TableSyncExecutionStrategyFactory {

    /**
     * 创建分阶段执行策略（legacy）
     */
    public static TableSyncExecutionStrategy createLevelBasedStrategy() {
        return new PhasedExecutionStrategy();
    }

    /**
     * 创建两阶段无外键执行策略
     */
    public static TableSyncExecutionStrategy createTwoPhaseStrategy() {
        return new TwoPhaseExecutionStrategy();
    }

    /**
     * 根据配置创建默认执行策略
     */
    public static TableSyncExecutionStrategy createDefaultStrategy() {
        if (SyncConfig.getInstance().isTwoPhaseNoFkMode()) {
            return createTwoPhaseStrategy();
        }
        return createLevelBasedStrategy();
    }
}

