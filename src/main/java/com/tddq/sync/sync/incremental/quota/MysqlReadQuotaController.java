package com.tddq.sync.sync.incremental.quota;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Controls MySQL read quota used by DLQ replay source reads.
 */
public class MysqlReadQuotaController {
    private final int baseSourceReadQuota;
    private final int maxSourceReadQuota;
    private final boolean dynamicEnabled;
    private final AtomicInteger currentSourceReadQuota;

    public MysqlReadQuotaController(int baseSourceReadQuota, int maxSourceReadQuota, boolean dynamicEnabled) {
        if (baseSourceReadQuota <= 0) {
            throw new IllegalArgumentException("baseSourceReadQuota must be > 0");
        }
        if (maxSourceReadQuota < baseSourceReadQuota) {
            throw new IllegalArgumentException("maxSourceReadQuota must be >= baseSourceReadQuota");
        }
        this.baseSourceReadQuota = baseSourceReadQuota;
        this.maxSourceReadQuota = maxSourceReadQuota;
        this.dynamicEnabled = dynamicEnabled;
        this.currentSourceReadQuota = new AtomicInteger(baseSourceReadQuota);
    }

    public int currentSourceReadQuota() {
        return currentSourceReadQuota.get();
    }

    /**
     * Updates source read quota based on full-sync load and replay backlog.
     *
     * @param hasFullRunning whether there are ongoing full-sync tasks
     * @param backlogLevel rough replay backlog level
     */
    public void onFullLoadChanged(boolean hasFullRunning, int backlogLevel) {
        if (!dynamicEnabled) {
            currentSourceReadQuota.set(baseSourceReadQuota);
            return;
        }

        int nextQuota = baseSourceReadQuota;
        if (!hasFullRunning) {
            if (backlogLevel >= 1000) {
                nextQuota = maxSourceReadQuota;
            } else if (backlogLevel >= 100) {
                nextQuota = Math.min(maxSourceReadQuota, baseSourceReadQuota + 1);
            }
        }
        currentSourceReadQuota.set(nextQuota);
    }
}
