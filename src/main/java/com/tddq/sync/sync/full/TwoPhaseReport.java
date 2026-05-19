package com.tddq.sync.sync.full;

import com.alibaba.fastjson.JSON;
import com.tddq.sync.config.SyncConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;

/**
 * 两阶段全量同步统一报告。
 * 实现 SystemEventReporter 接口，收集系统级事件。
 * 支持日志表格（人读）+ JSON 文件（机读）+ retention 清理。
 */
public class TwoPhaseReport implements SystemEventReporter {
    private static final Logger logger = LoggerFactory.getLogger(TwoPhaseReport.class);

    private final String runId;
    private final List<TableResult> results = new ArrayList<>();
    private final List<SystemViolation> systemViolations = new ArrayList<>();
    private int snapshotBatchCount;
    private int totalFkRows;
    private long snapshotLoadMs;

    public TwoPhaseReport(String runId) {
        this.runId = runId;
    }

    @Override
    public void addSystemViolation(String code, String message) {
        systemViolations.add(new SystemViolation(code, message, System.currentTimeMillis()));
    }

    public void addResult(TableResult result) {
        results.add(result);
    }

    public void setSnapshotMetrics(int batchCount, int totalRows, long loadMs) {
        this.snapshotBatchCount = batchCount;
        this.totalFkRows = totalRows;
        this.snapshotLoadMs = loadMs;
    }

    public void generateAndFlush(Throwable fatal) {
        logSummaryTable(fatal);
        writeJsonReport(fatal);
    }

    private void logSummaryTable(Throwable fatal) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n========== 两阶段全量报告 runId=").append(runId).append(" ==========\n");
        sb.append(String.format("%-30s %-8s %-8s %s%n", "TABLE", "PHASE", "SUCCESS", "MESSAGE"));
        sb.append("--------------------------------------------------------------\n");
        for (TableResult r : results) {
            sb.append(String.format("%-30s %-8s %-8s %s%n",
                    r.tableName, r.phase, r.success, r.errorMessage != null ? r.errorMessage : ""));
        }
        if (!systemViolations.isEmpty()) {
            sb.append("\n--- System Violations ---\n");
            for (SystemViolation sv : systemViolations) {
                sb.append(String.format("[%s] %s%n", sv.code, sv.message));
            }
        }
        sb.append(String.format("\nSnapshot: %d batches, %d FK rows, %dms%n",
                snapshotBatchCount, totalFkRows, snapshotLoadMs));
        if (fatal != null) {
            sb.append("FATAL: ").append(fatal.getMessage()).append("\n");
        }
        sb.append("==========================================================");
        logger.info(sb.toString());
    }

    private void writeJsonReport(Throwable fatal) {
        try {
            Map<String, Object> report = new LinkedHashMap<>();
            report.put("runId", runId);
            report.put("timestamp", System.currentTimeMillis());
            report.put("snapshotBatchCount", snapshotBatchCount);
            report.put("totalFkRows", totalFkRows);
            report.put("snapshotLoadMs", snapshotLoadMs);
            report.put("results", results);
            report.put("systemViolations", systemViolations);
            if (fatal != null) {
                report.put("fatal", fatal.getMessage());
            }

            String json = JSON.toJSONString(report, true);
            SyncConfig config = SyncConfig.getInstance();
            File dir = new File(config.getCheckpointDir());
            if (!dir.exists()) { dir.mkdirs(); }

            String fileName = "two-phase-report-" + runId + ".json";
            Path target = new File(dir, fileName).toPath();
            Path tmp = target.resolveSibling(fileName + ".tmp");
            Files.write(tmp, json.getBytes(StandardCharsets.UTF_8));
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            logger.info("报告已写入: {}", target);
            cleanupOldReports(dir, config.getReportRetentionCount());
        } catch (IOException e) {
            logger.error("写入报告 JSON 失败", e);
        }
    }

    private void cleanupOldReports(File dir, int retention) {
        File[] files = dir.listFiles((d, name) -> name.startsWith("two-phase-report-")
                && name.endsWith(".json"));
        if (files == null || files.length <= retention) { return; }
        Arrays.sort(files, Comparator.comparingLong(File::lastModified));
        int toDelete = files.length - retention;
        for (int i = 0; i < toDelete; i++) {
            if (files[i].delete()) {
                logger.info("清理旧报告: {}", files[i].getName());
            }
        }
    }

    public static class TableResult {
        public String tableName;
        public String phase;
        public boolean success;
        public String errorMessage;
        public String constraintName;
        public String constraintOwner;
        public String referencedTable;
        public int retryCount;
        public String suggestion;
        public String cycleGroupId;
        public String cycleConstraintMode;

        public TableResult(String tableName, String phase, boolean success, String errorMessage) {
            this.tableName = tableName;
            this.phase = phase;
            this.success = success;
            this.errorMessage = errorMessage;
        }
    }

    public static class SystemViolation {
        public String code;
        public String message;
        public long timestampMs;

        public SystemViolation(String code, String message, long timestampMs) {
            this.code = code;
            this.message = message;
            this.timestampMs = timestampMs;
        }
    }
}