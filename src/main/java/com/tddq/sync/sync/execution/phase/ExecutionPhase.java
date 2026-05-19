package com.tddq.sync.sync.execution.phase;

/**
 * 单个阶段的执行接口。
 */
public interface ExecutionPhase {

    /**
     * 阶段名称，用于日志输出。
     */
    default String name() {
        return getClass().getSimpleName();
    }

    /**
     * 执行阶段逻辑。
     */
    void execute(PhaseContext context);
}


