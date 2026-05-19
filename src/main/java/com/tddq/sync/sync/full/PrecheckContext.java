package com.tddq.sync.sync.full;

import java.util.List;
import java.util.Set;

/**
 * 预检上下文 — 承载快照共享和观测指标。
 * 由 ForeignKeyPreChecker.checkAndBuildContext() 构建，
 * 传递给 TableTopologyBuilder 和 TwoPhaseReport。
 */
public class PrecheckContext {
    private final Set<String> scopeKeys;
    private final ForeignKeySnapshot snapshot;
    private final List<ForeignKeyPreChecker.Violation> violations;
    private final int snapshotBatchCount;
    private final int totalFkRows;
    private final long snapshotLoadMs;

    public PrecheckContext(Set<String> scopeKeys, ForeignKeySnapshot snapshot,
                           List<ForeignKeyPreChecker.Violation> violations,
                           int snapshotBatchCount, int totalFkRows, long snapshotLoadMs) {
        this.scopeKeys = scopeKeys;
        this.snapshot = snapshot;
        this.violations = violations;
        this.snapshotBatchCount = snapshotBatchCount;
        this.totalFkRows = totalFkRows;
        this.snapshotLoadMs = snapshotLoadMs;
    }

    public Set<String> getScopeKeys() { return scopeKeys; }
    public ForeignKeySnapshot getSnapshot() { return snapshot; }
    public List<ForeignKeyPreChecker.Violation> getViolations() { return violations; }
    public int getSnapshotBatchCount() { return snapshotBatchCount; }
    public int getTotalFkRows() { return totalFkRows; }
    public long getSnapshotLoadMs() { return snapshotLoadMs; }
}
