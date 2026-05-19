package com.tddq.sync.sync.incremental.reconcile;

import com.alibaba.fastjson.JSON;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.database.dameng.DamengIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Lightweight reconcile tool for source/target consistency checks.
 */
public class ReconcileTool {
    private static final Logger logger = LoggerFactory.getLogger(ReconcileTool.class);
    private static final int DEFAULT_SAMPLE_SIZE = 100;
    private static final int DEFAULT_MAX_DIFF_LINES = 200;

    private final SyncConfig config;

    public ReconcileTool() {
        this.config = SyncConfig.getInstance();
    }

    public static void main(String[] args) {
        CliOptions options = CliOptions.parse(args);
        if (options.help) {
            printUsage();
            return;
        }
        try {
            ReconcileReport report = new ReconcileTool().run(options);
            logger.info("Reconcile finished: tables={}, mismatchTables={}, report={}",
                    report.totalTables, report.mismatchTables, report.reportFile);
            if (report.mismatchTables > 0 || report.failedTables > 0) {
                System.exit(1);
            }
        } catch (Exception e) {
            logger.error("Reconcile failed", e);
            System.exit(2);
        } finally {
            ConnectionManager.closeDataSources();
        }
    }

    public ReconcileReport run(CliOptions options) throws Exception {
        if (options.delayMinutes > 0) {
            long delayMs = options.delayMinutes * 60L * 1000L;
            logger.info("Apply reconcile delay window: {} minute(s)", options.delayMinutes);
            Thread.sleep(delayMs);
        }

        ReconcileReport report = new ReconcileReport();
        report.generatedAt = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
        report.delayMinutes = options.delayMinutes;
        report.sampleSize = options.sampleSize;
        report.mysqlDatabase = config.getMysqlDatabase();
        report.damengDatabase = config.getDamengDatabase();

        try (Connection mysqlConn = ConnectionManager.getMysqlConnection();
             Connection damengConn = ConnectionManager.getDamengConnection();
             BufferedWriter diffWriter = Files.newBufferedWriter(options.diffFile.toPath(), StandardCharsets.UTF_8)) {
            List<String> tables = resolveTables(options, mysqlConn);
            report.totalTables = tables.size();

            for (String table : tables) {
                TableReport tableReport = reconcileTable(mysqlConn, damengConn, table, options, diffWriter);
                report.tables.add(tableReport);
                if (!"OK".equals(tableReport.status)) {
                    report.mismatchTables++;
                }
                if (tableReport.errorMessage != null && !tableReport.errorMessage.isEmpty()) {
                    report.failedTables++;
                }
            }
        }

        report.reportFile = options.reportFile.getAbsolutePath();
        report.diffFile = options.diffFile.getAbsolutePath();
        writeReport(report, options.reportFile);
        return report;
    }

    private TableReport reconcileTable(Connection mysqlConn,
                                       Connection damengConn,
                                       String tableName,
                                       CliOptions options,
                                       BufferedWriter diffWriter) {
        TableReport tableReport = new TableReport();
        tableReport.table = tableName;

        try {
            Map<String, String> sourceColumns = loadColumns(mysqlConn, tableName, true);
            Map<String, String> targetColumns = loadColumns(damengConn, tableName, false);
            List<String> sourcePrimaryKeys = loadPrimaryKeys(mysqlConn, tableName, sourceColumns);
            List<String> targetPrimaryKeys = mapToTargetColumns(sourcePrimaryKeys, targetColumns);

            tableReport.primaryKeys = new ArrayList<String>(sourcePrimaryKeys);
            tableReport.sourceCount = queryCount(mysqlConn, true, tableName);
            tableReport.targetCount = queryCount(damengConn, false, tableName);

            if (!sourcePrimaryKeys.isEmpty() && targetPrimaryKeys.size() == sourcePrimaryKeys.size()) {
                List<ColumnMapping> sampleColumns = buildSampleColumns(sourceColumns, targetColumns, sourcePrimaryKeys);
                tableReport.sampleChecked = compareSamples(
                        mysqlConn,
                        damengConn,
                        tableName,
                        sourcePrimaryKeys,
                        targetPrimaryKeys,
                        sampleColumns,
                        options.sampleSize,
                        options.maxDiffLines,
                        tableReport,
                        diffWriter);
            }

            tableReport.status = isTableHealthy(tableReport) ? "OK" : "DIFF";
            return tableReport;
        } catch (Exception e) {
            tableReport.status = "ERROR";
            tableReport.errorMessage = safe(e.getMessage());
            appendDiffLine(diffWriter, tableName, "ERROR", tableReport.errorMessage);
            logger.error("Reconcile failed for table={}", tableName, e);
            return tableReport;
        }
    }

    private boolean isTableHealthy(TableReport report) {
        if (report.errorMessage != null && !report.errorMessage.isEmpty()) {
            return false;
        }
        if (report.sourceCount != report.targetCount) {
            return false;
        }
        return report.sampleMissingInTarget == 0 && report.sampleValueMismatches == 0;
    }

    private int compareSamples(Connection mysqlConn,
                               Connection damengConn,
                               String tableName,
                               List<String> sourcePrimaryKeys,
                               List<String> targetPrimaryKeys,
                               List<ColumnMapping> sampleColumns,
                               int sampleSize,
                               int maxDiffLines,
                               TableReport tableReport,
                               BufferedWriter diffWriter) throws SQLException {
        if (sampleSize <= 0 || sampleColumns.isEmpty()) {
            return 0;
        }

        String sampleSql = buildSourceSampleSql(tableName, sampleColumns, sourcePrimaryKeys);
        String targetLookupSql = buildTargetLookupSql(tableName, sampleColumns, targetPrimaryKeys);
        int checked = 0;
        int remainingDiffQuota = Math.max(1, maxDiffLines);

        try (PreparedStatement samplePs = mysqlConn.prepareStatement(sampleSql);
             PreparedStatement targetPs = damengConn.prepareStatement(targetLookupSql)) {
            samplePs.setInt(1, sampleSize);
            try (ResultSet sourceRs = samplePs.executeQuery()) {
                while (sourceRs.next()) {
                    checked++;
                    Map<String, Object> sourceValues = readRow(sourceRs, sampleColumns);
                    bindPrimaryKeyParams(targetPs, sourceValues, targetPrimaryKeys);
                    try (ResultSet targetRs = targetPs.executeQuery()) {
                        if (!targetRs.next()) {
                            tableReport.sampleMissingInTarget++;
                            if (remainingDiffQuota > 0) {
                                appendDiffLine(diffWriter, tableName, "MISSING_TARGET", formatPrimaryKey(sourceValues, targetPrimaryKeys));
                                remainingDiffQuota--;
                            }
                            continue;
                        }
                        boolean matched = true;
                        for (ColumnMapping column : sampleColumns) {
                            String targetColumn = column.targetColumn;
                            Object sourceValue = sourceValues.get(targetColumn);
                            Object targetValue = targetRs.getObject(targetColumn);
                            if (!valueEquals(sourceValue, targetValue)) {
                                matched = false;
                                tableReport.sampleValueMismatches++;
                                if (remainingDiffQuota > 0) {
                                    appendDiffLine(diffWriter, tableName, "VALUE_MISMATCH",
                                            formatPrimaryKey(sourceValues, targetPrimaryKeys)
                                                    + ", column=" + targetColumn
                                                    + ", source=" + normalizeValue(sourceValue)
                                                    + ", target=" + normalizeValue(targetValue));
                                    remainingDiffQuota--;
                                }
                                break;
                            }
                        }
                        if (!matched) {
                            continue;
                        }
                    }
                }
            }
        }
        return checked;
    }

    private Map<String, Object> readRow(ResultSet sourceRs, List<ColumnMapping> sampleColumns) throws SQLException {
        Map<String, Object> row = new LinkedHashMap<String, Object>();
        for (int i = 0; i < sampleColumns.size(); i++) {
            ColumnMapping column = sampleColumns.get(i);
            row.put(column.targetColumn, sourceRs.getObject(i + 1));
        }
        return row;
    }

    private void bindPrimaryKeyParams(PreparedStatement ps,
                                      Map<String, Object> values,
                                      List<String> targetPrimaryKeys) throws SQLException {
        ps.clearParameters();
        int idx = 1;
        for (String pk : targetPrimaryKeys) {
            ps.setObject(idx++, values.get(pk));
        }
    }

    private String buildSourceSampleSql(String tableName,
                                        List<ColumnMapping> sampleColumns,
                                        List<String> sourcePrimaryKeys) {
        StringBuilder sql = new StringBuilder();
        sql.append("SELECT ");
        for (int i = 0; i < sampleColumns.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            ColumnMapping column = sampleColumns.get(i);
            sql.append(mysqlQuote(column.sourceColumn))
                    .append(" AS ")
                    .append(mysqlQuote(column.targetColumn));
        }
        sql.append(" FROM ").append(mysqlQuote(tableName));
        if (!sourcePrimaryKeys.isEmpty()) {
            sql.append(" ORDER BY ");
            for (int i = 0; i < sourcePrimaryKeys.size(); i++) {
                if (i > 0) {
                    sql.append(", ");
                }
                sql.append(mysqlQuote(sourcePrimaryKeys.get(i)));
            }
        }
        sql.append(" LIMIT ?");
        return sql.toString();
    }

    private String buildTargetLookupSql(String tableName,
                                        List<ColumnMapping> sampleColumns,
                                        List<String> targetPrimaryKeys) {
        StringBuilder sql = new StringBuilder();
        sql.append("SELECT ");
        for (int i = 0; i < sampleColumns.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append(DamengIdentifier.quote(sampleColumns.get(i).targetColumn));
        }
        sql.append(" FROM ").append(DamengIdentifier.quote(tableName));
        sql.append(" WHERE ");
        for (int i = 0; i < targetPrimaryKeys.size(); i++) {
            if (i > 0) {
                sql.append(" AND ");
            }
            sql.append(DamengIdentifier.quote(targetPrimaryKeys.get(i))).append(" = ?");
        }
        return sql.toString();
    }

    private List<ColumnMapping> buildSampleColumns(Map<String, String> sourceColumns,
                                                   Map<String, String> targetColumns,
                                                   List<String> sourcePrimaryKeys) {
        LinkedHashSet<String> order = new LinkedHashSet<String>();
        for (String sourcePrimaryKey : sourcePrimaryKeys) {
            order.add(normalize(sourcePrimaryKey));
        }
        for (Map.Entry<String, String> sourceColumn : sourceColumns.entrySet()) {
            if (targetColumns.containsKey(sourceColumn.getKey())) {
                order.add(sourceColumn.getKey());
            }
        }

        List<ColumnMapping> mappings = new ArrayList<ColumnMapping>();
        for (String normalized : order) {
            String sourceName = sourceColumns.get(normalized);
            String targetName = targetColumns.get(normalized);
            if (sourceName != null && targetName != null) {
                mappings.add(new ColumnMapping(sourceName, targetName));
            }
        }
        return mappings;
    }

    private List<String> mapToTargetColumns(List<String> sourceColumns, Map<String, String> targetColumns) {
        List<String> mapped = new ArrayList<String>();
        for (String sourceColumn : sourceColumns) {
            String target = targetColumns.get(normalize(sourceColumn));
            if (target != null) {
                mapped.add(target);
            }
        }
        return mapped;
    }

    private List<String> resolveTables(CliOptions options, Connection mysqlConn) throws SQLException {
        LinkedHashSet<String> tableSet = new LinkedHashSet<String>();
        if (!options.tables.isEmpty()) {
            tableSet.addAll(options.tables);
        } else if (!isBlank(config.getTables())) {
            String[] configured = config.getTables().split(",");
            for (String table : configured) {
                if (!isBlank(table)) {
                    tableSet.add(table.trim());
                }
            }
        } else {
            DatabaseMetaData metaData = mysqlConn.getMetaData();
            try (ResultSet rs = metaData.getTables(config.getMysqlDatabase(), null, "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    String table = rs.getString("TABLE_NAME");
                    if (!isBlank(table)) {
                        tableSet.add(table);
                    }
                }
            }
        }
        List<String> tables = new ArrayList<String>(tableSet);
        Collections.sort(tables);
        return tables;
    }

    private long queryCount(Connection connection, boolean mysql, String tableName) throws SQLException {
        String sql = mysql
                ? "SELECT COUNT(*) FROM " + mysqlQuote(tableName)
                : "SELECT COUNT(*) FROM " + DamengIdentifier.quote(tableName);
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            if (rs.next()) {
                return rs.getLong(1);
            }
        }
        return 0L;
    }

    private Map<String, String> loadColumns(Connection connection, String tableName, boolean mysql) throws SQLException {
        Map<String, String> columns = new LinkedHashMap<String, String>();
        DatabaseMetaData metaData = connection.getMetaData();
        List<String> tableCandidates = uniqueCandidates(tableName);
        List<String> catalogCandidates = mysql
                ? uniqueCandidatesWithNull(config.getMysqlDatabase())
                : uniqueCandidatesWithNull(config.getDamengDatabase());
        List<String> schemaCandidates = mysql
                ? Collections.singletonList((String) null)
                : uniqueCandidatesWithNull(config.getDamengUsername());

        for (String catalog : catalogCandidates) {
            for (String schemaPattern : schemaCandidates) {
                for (String candidate : tableCandidates) {
                    try (ResultSet rs = metaData.getColumns(catalog, schemaPattern, candidate, null)) {
                        while (rs.next()) {
                            String columnName = rs.getString("COLUMN_NAME");
                            if (!isBlank(columnName)) {
                                columns.put(normalize(columnName), cleanIdentifier(columnName));
                            }
                        }
                    }
                    if (!columns.isEmpty()) {
                        return columns;
                    }
                }
            }
        }

        if (!mysql) {
            columns.putAll(loadDamengColumnsByDictionary(connection, tableCandidates, schemaCandidates));
        }
        return columns;
    }

    private Map<String, String> loadDamengColumnsByDictionary(Connection connection,
                                                               List<String> tableCandidates,
                                                               List<String> schemaCandidates) {
        Map<String, String> columns = new LinkedHashMap<String, String>();
        LinkedHashSet<String> tables = new LinkedHashSet<String>(tableCandidates);
        LinkedHashSet<String> schemas = new LinkedHashSet<String>(schemaCandidates);
        schemas.remove(null);

        if (!schemas.isEmpty()) {
            String sql = "SELECT COLUMN_NAME FROM ALL_TAB_COLUMNS WHERE OWNER = ? AND TABLE_NAME = ? ORDER BY COLUMN_ID";
            for (String schema : schemas) {
                for (String table : tables) {
                    try (PreparedStatement ps = connection.prepareStatement(sql)) {
                        ps.setString(1, schema);
                        ps.setString(2, table);
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                String columnName = rs.getString(1);
                                if (!isBlank(columnName)) {
                                    columns.put(normalize(columnName), cleanIdentifier(columnName));
                                }
                            }
                        }
                    } catch (SQLException e) {
                        logger.debug("Load Dameng columns from ALL_TAB_COLUMNS failed: schema={}, table={}", schema, table, e);
                    }
                    if (!columns.isEmpty()) {
                        return columns;
                    }
                }
            }
        }

        String userSql = "SELECT COLUMN_NAME FROM USER_TAB_COLUMNS WHERE TABLE_NAME = ? ORDER BY COLUMN_ID";
        for (String table : tables) {
            try (PreparedStatement ps = connection.prepareStatement(userSql)) {
                ps.setString(1, table);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String columnName = rs.getString(1);
                        if (!isBlank(columnName)) {
                            columns.put(normalize(columnName), cleanIdentifier(columnName));
                        }
                    }
                }
            } catch (SQLException e) {
                logger.debug("Load Dameng columns from USER_TAB_COLUMNS failed: table={}", table, e);
            }
            if (!columns.isEmpty()) {
                return columns;
            }
        }
        return columns;
    }

    private List<String> uniqueCandidates(String text) {
        LinkedHashSet<String> unique = new LinkedHashSet<String>();
        if (!isBlank(text)) {
            String clean = cleanIdentifier(text);
            if (!isBlank(clean)) {
                unique.add(clean);
                unique.add(clean.toUpperCase());
                unique.add(clean.toLowerCase());
            }
        }
        return new ArrayList<String>(unique);
    }

    private List<String> uniqueCandidatesWithNull(String text) {
        List<String> candidates = uniqueCandidates(text);
        candidates.add(null);
        return candidates;
    }

    private List<String> loadPrimaryKeys(Connection mysqlConn, String tableName, Map<String, String> sourceColumns) throws SQLException {
        List<String> primaryKeys = new ArrayList<String>();
        DatabaseMetaData metaData = mysqlConn.getMetaData();
        List<String> candidates = Arrays.asList(tableName, tableName.toUpperCase(), tableName.toLowerCase());
        for (String candidate : candidates) {
            if (isBlank(candidate)) {
                continue;
            }
            try (ResultSet rs = metaData.getPrimaryKeys(config.getMysqlDatabase(), null, candidate)) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    if (isBlank(columnName)) {
                        continue;
                    }
                    String mapped = sourceColumns.get(normalize(columnName));
                    if (mapped != null && !primaryKeys.contains(mapped)) {
                        primaryKeys.add(mapped);
                    }
                }
            }
            if (!primaryKeys.isEmpty()) {
                return primaryKeys;
            }
        }
        return primaryKeys;
    }

    private void appendDiffLine(BufferedWriter writer, String table, String type, String detail) {
        try {
            Map<String, Object> payload = new LinkedHashMap<String, Object>();
            payload.put("time", System.currentTimeMillis());
            payload.put("table", table);
            payload.put("type", type);
            payload.put("detail", detail);
            writer.write(JSON.toJSONString(payload));
            writer.newLine();
            writer.flush();
        } catch (IOException e) {
            logger.warn("Write diff line failed", e);
        }
    }

    private void writeReport(ReconcileReport report, File reportFile) throws IOException {
        File parent = reportFile.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        Files.write(reportFile.toPath(),
                JSON.toJSONString(report, true).getBytes(StandardCharsets.UTF_8));
    }

    private String formatPrimaryKey(Map<String, Object> row, List<String> targetPrimaryKeys) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < targetPrimaryKeys.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            String pk = targetPrimaryKeys.get(i);
            sb.append(pk).append("=").append(normalizeValue(row.get(pk)));
        }
        return sb.toString();
    }

    private boolean valueEquals(Object sourceValue, Object targetValue) {
        return normalizeValue(sourceValue).equals(normalizeValue(targetValue));
    }

    private String normalizeValue(Object value) {
        if (value == null) {
            return "<NULL>";
        }
        if (value instanceof BigDecimal) {
            return ((BigDecimal) value).stripTrailingZeros().toPlainString();
        }
        return String.valueOf(value);
    }

    private String mysqlQuote(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    private String normalize(String text) {
        return cleanIdentifier(text).toUpperCase();
    }

    private String cleanIdentifier(String identifier) {
        if (identifier == null) {
            return "";
        }
        String value = identifier.trim();
        if (value.length() >= 2) {
            if ((value.startsWith("\"") && value.endsWith("\""))
                    || (value.startsWith("`") && value.endsWith("`"))
                    || (value.startsWith("[") && value.endsWith("]"))) {
                value = value.substring(1, value.length() - 1);
            }
        }
        return value.trim();
    }

    private String safe(String text) {
        if (text == null) {
            return "";
        }
        return text.length() > 500 ? text.substring(0, 500) : text;
    }

    private boolean isBlank(String text) {
        return text == null || text.trim().isEmpty();
    }

    private static void printUsage() {
        System.out.println("Usage: ReconcileTool [options]");
        System.out.println("  --tables=t1,t2              Optional table list");
        System.out.println("  --sample-size=100           Row sample size per table");
        System.out.println("  --delay-minutes=0           Delay window before checking");
        System.out.println("  --report-file=path          Reconcile report json file");
        System.out.println("  --diff-file=path            Diff jsonl file");
        System.out.println("  --max-diff-lines=200        Max diff lines per table");
        System.out.println("  --help                      Show help");
    }

    private static class ColumnMapping {
        private final String sourceColumn;
        private final String targetColumn;

        ColumnMapping(String sourceColumn, String targetColumn) {
            this.sourceColumn = sourceColumn;
            this.targetColumn = targetColumn;
        }
    }

    private static class CliOptions {
        private List<String> tables = new ArrayList<String>();
        private int sampleSize = DEFAULT_SAMPLE_SIZE;
        private int delayMinutes = 0;
        private int maxDiffLines = DEFAULT_MAX_DIFF_LINES;
        private File reportFile;
        private File diffFile;
        private boolean help;

        private static CliOptions parse(String[] args) {
            CliOptions options = new CliOptions();
            File checkpoint = new File(SyncConfig.getInstance().getCheckpointDir());
            options.reportFile = new File(checkpoint, "reconcile-report.json");
            options.diffFile = new File(checkpoint, "reconcile-diff.jsonl");
            if (args == null) {
                return options;
            }
            for (String arg : args) {
                if (arg == null) {
                    continue;
                }
                if ("--help".equalsIgnoreCase(arg) || "-h".equalsIgnoreCase(arg)) {
                    options.help = true;
                    continue;
                }
                if (arg.startsWith("--tables=")) {
                    String raw = arg.substring("--tables=".length());
                    if (!raw.trim().isEmpty()) {
                        String[] parts = raw.split(",");
                        options.tables = new ArrayList<String>();
                        for (String part : parts) {
                            if (part != null && !part.trim().isEmpty()) {
                                options.tables.add(part.trim());
                            }
                        }
                    }
                    continue;
                }
                if (arg.startsWith("--sample-size=")) {
                    options.sampleSize = Math.max(0, parseInt(arg.substring("--sample-size=".length()), DEFAULT_SAMPLE_SIZE));
                    continue;
                }
                if (arg.startsWith("--delay-minutes=")) {
                    options.delayMinutes = Math.max(0, parseInt(arg.substring("--delay-minutes=".length()), 0));
                    continue;
                }
                if (arg.startsWith("--report-file=")) {
                    options.reportFile = new File(arg.substring("--report-file=".length()));
                    continue;
                }
                if (arg.startsWith("--diff-file=")) {
                    options.diffFile = new File(arg.substring("--diff-file=".length()));
                    continue;
                }
                if (arg.startsWith("--max-diff-lines=")) {
                    options.maxDiffLines = Math.max(1, parseInt(arg.substring("--max-diff-lines=".length()), DEFAULT_MAX_DIFF_LINES));
                }
            }
            return options;
        }

        private static int parseInt(String value, int defaultValue) {
            try {
                return Integer.parseInt(value.trim());
            } catch (Exception e) {
                return defaultValue;
            }
        }
    }

    public static class ReconcileReport {
        public String generatedAt;
        public String mysqlDatabase;
        public String damengDatabase;
        public int delayMinutes;
        public int sampleSize;
        public int totalTables;
        public int mismatchTables;
        public int failedTables;
        public String reportFile;
        public String diffFile;
        public List<TableReport> tables = new ArrayList<TableReport>();
    }

    public static class TableReport {
        public String table;
        public String status;
        public long sourceCount;
        public long targetCount;
        public int sampleChecked;
        public int sampleMissingInTarget;
        public int sampleValueMismatches;
        public List<String> primaryKeys = new ArrayList<String>();
        public String errorMessage;
    }
}
