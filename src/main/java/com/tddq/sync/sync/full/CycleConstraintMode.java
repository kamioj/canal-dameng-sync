package com.tddq.sync.sync.full;

/**
 * 循环 FK 组约束处理模式。
 * AUTO: 自动探测达梦能力，按 DEFERRED → DISABLE_ENABLE → MANUAL_FAIL 顺序回退。
 */
public enum CycleConstraintMode {
    AUTO,
    DEFERRED,
    DISABLE_ENABLE,
    MANUAL_FAIL;

    public static CycleConstraintMode fromString(String value) {
        if (value == null || value.trim().isEmpty()) {
            return AUTO;
        }
        try {
            return valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return AUTO;
        }
    }
}
