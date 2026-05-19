package com.tddq.sync.sync.full;

/**
 * 降级事件上报接口。
 * 各组件通过此接口上报系统级异常（如 FK 查询降级、约束恢复失败等），
 * 由 TwoPhaseReport 统一收集并落盘。
 */
public interface SystemEventReporter {

    void addSystemViolation(String code, String message);

    SystemEventReporter NOOP = (code, msg) -> {};
}
