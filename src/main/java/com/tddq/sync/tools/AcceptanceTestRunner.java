package com.tddq.sync.tools;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.database.dameng.DamengIdentifier;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import com.tddq.sync.sync.incremental.dlq.DlqRecord;
import com.tddq.sync.sync.incremental.dlq.DlqRecordFactory;
import com.tddq.sync.sync.incremental.dlq.DlqReplayService;
import com.tddq.sync.sync.incremental.dlq.DlqWriter;
import com.tddq.sync.sync.incremental.dlq.TableEpochManager;
import com.tddq.sync.sync.manager.SyncManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * End-to-end acceptance runner for key project capabilities.
 */
public class AcceptanceTestRunner {
    private static final Logger logger = LoggerFactory.getLogger(AcceptanceTestRunner.class);

    private static final String PARENT_TABLE = "cds_acc_parent";
    private static final String CHILD_TABLE = "cds_acc_child";
    private static final String UNIQUE_TABLE = "cds_acc_unique";

    private final SyncConfig config;

    public AcceptanceTestRunner() {
        this.config = SyncConfig.getInstance();
    }

    public static void main(String[] args) {
        AcceptanceTestRunner runner = new AcceptanceTestRunner();
        int exitCode = 0;
        try {
            runner.runAll();
            logger.info("ACCEPTANCE RESULT: PASS");
        } catch (Throwable t) {
            logger.error("ACCEPTANCE RESULT: FAIL", t);
            exitCode = 2;
        } finally {
            try {
                DlqWriter.shutdown();
            } catch (Exception ignore) {
            }
            try {
                ConnectionManager.closeDataSources();
            } catch (Exception ignore) {
            }
        }
        System.exit(exitCode);
    }

    private void runAll() throws Exception {
        logger.info("Acceptance start. mysqlDb={}, damengDb={}, checkpoint={}",
                config.getMysqlDatabase(), config.getDamengDatabase(), config.getCheckpointDir());
        cleanupCheckpoint();
        prepareTables();
        seedSourceData();

        runFullSyncViaManager();
        verifyFullSync();

        runIncrementalInsertUpdateDelete();
        runForeignKeyRetry();
        runDlqReplayAndEpochGuard();
    }

    private void runFullSyncViaManager() {
        logger.info("Phase 1: start SyncManager full-only flow");
        SyncManager manager = new SyncManager();
        manager.start();
    }

    private void verifyFullSync() throws Exception {
        logger.info("Phase 2: verify full-sync target consistency");
        for (String table : Arrays.asList(PARENT_TABLE, CHILD_TABLE, UNIQUE_TABLE)) {
            long sourceCount = mysqlCount(table);
            long targetCount = damengCount(table);
            assertTrue(sourceCount == targetCount,
                    "full-sync count mismatch table=" + table + ", source=" + sourceCount + ", target=" + targetCount);
        }
        String uniqueName = damengQueryString("SELECT \"NAME\" FROM " + dmTable(UNIQUE_TABLE) + " WHERE \"ID\" = ?", 100L);
        assertTrue("source-100".equals(uniqueName), "full-sync row mismatch for unique id=100");
    }

    private void runIncrementalInsertUpdateDelete() throws Exception {
        logger.info("Phase 3: incremental insert/update/delete");
        IncrementalSyncService service = new IncrementalSyncService(PARENT_TABLE);
        service.start();
        try {
            service.processBatch(1001L, Collections.singletonList(buildInsertEntry(
                    PARENT_TABLE,
                    new ColumnDef[]{new ColumnDef("id", "20", true), new ColumnDef("name", "inc-insert", false)}
            )));
            assertTrue("inc-insert".equals(damengQueryString(
                    "SELECT \"NAME\" FROM " + dmTable(PARENT_TABLE) + " WHERE \"ID\" = ?", 20L)),
                    "incremental insert failed");

            service.processBatch(1002L, Collections.singletonList(buildUpdateEntry(
                    PARENT_TABLE,
                    new ColumnDef[]{new ColumnDef("id", "20", true), new ColumnDef("name", "inc-insert", false)},
                    new ColumnDef[]{new ColumnDef("id", "20", true), new ColumnDef("name", "inc-update", false)}
            )));
            assertTrue("inc-update".equals(damengQueryString(
                    "SELECT \"NAME\" FROM " + dmTable(PARENT_TABLE) + " WHERE \"ID\" = ?", 20L)),
                    "incremental update failed");

            service.processBatch(1003L, Collections.singletonList(buildDeleteEntry(
                    PARENT_TABLE,
                    new ColumnDef[]{new ColumnDef("id", "20", true), new ColumnDef("name", "inc-update", false)}
            )));
            assertTrue(damengCountById(PARENT_TABLE, 20L) == 0, "incremental delete failed");
        } finally {
            service.stop();
        }
    }

    private void runForeignKeyRetry() throws Exception {
        logger.info("Phase 4: FK retry queue");
        deleteDamengById(CHILD_TABLE, 900100L);
        deleteDamengById(PARENT_TABLE, 9001L);

        IncrementalSyncService service = new IncrementalSyncService(CHILD_TABLE);
        service.start();
        try {
            service.processBatch(2001L, Collections.singletonList(buildInsertEntry(
                    CHILD_TABLE,
                    new ColumnDef[]{
                            new ColumnDef("id", "900100", true),
                            new ColumnDef("parent_id", "9001", false),
                            new ColumnDef("name", "retry-child", false)
                    }
            )));

            Thread.sleep(Math.max(200L, config.getFkRetryDelay() / 2));
            assertTrue(damengCountById(CHILD_TABLE, 900100L) == 0,
                    "fk-retry precondition failed (child should not be inserted before parent)");

            insertDamengParent(9001L, "retry-parent");
            boolean appeared = waitUntil(new Condition() {
                @Override
                public boolean test() throws Exception {
                    return damengCountById(CHILD_TABLE, 900100L) == 1;
                }
            }, 15000L, 300L);
            assertTrue(appeared, "fk-retry did not recover child row within timeout");

            deleteDamengById(CHILD_TABLE, 900100L);
            deleteDamengById(PARENT_TABLE, 9001L);
        } finally {
            service.stop();
        }
    }

    private void runDlqReplayAndEpochGuard() throws Exception {
        logger.info("Phase 5: DLQ replay and epoch guard");
        updateMysqlUniqueName(300L, "source-dlq-v1");
        updateDamengUniqueName(300L, "target-stale");
        cleanupDlqFiles();

        TableEpochManager epochManager = TableEpochManager.getInstance();
        epochManager.ensureTable(UNIQUE_TABLE);
        long epoch = epochManager.startNewFullEpoch(UNIQUE_TABLE);

        DlqRecordFactory recordFactory = new DlqRecordFactory();
        DlqWriter writer = DlqWriter.getInstance();
        List<DlqRecord> records = recordFactory.createRecords(
                buildInsertEntry(UNIQUE_TABLE, new ColumnDef[]{
                        new ColumnDef("id", "300", true),
                        new ColumnDef("code", "U300", false),
                        new ColumnDef("name", "ignored", false)
                }),
                new RuntimeException("acceptance-dlq"),
                "ACCEPTANCE_REPLAY",
                epoch
        );
        writer.write(records);
        DlqWriter.shutdown();

        DlqReplayService.ReplaySummary summary = new DlqReplayService().replayAll();
        logger.info("DLQ replay summary: {}", summary.toHumanReadable());
        assertTrue("source-dlq-v1".equals(damengQueryString(
                "SELECT \"NAME\" FROM " + dmTable(UNIQUE_TABLE) + " WHERE \"ID\" = ?", 300L)),
                "dlq replay upsert failed");

        updateMysqlUniqueName(300L, "source-dlq-v2");
        DlqWriter writer2 = DlqWriter.getInstance();
        List<DlqRecord> mismatch = recordFactory.createRecords(
                buildInsertEntry(UNIQUE_TABLE, new ColumnDef[]{
                        new ColumnDef("id", "300", true),
                        new ColumnDef("code", "U300", false),
                        new ColumnDef("name", "ignored-2", false)
                }),
                new RuntimeException("acceptance-dlq-mismatch"),
                "ACCEPTANCE_EPOCH_MISMATCH",
                epoch + 100
        );
        writer2.write(mismatch);
        DlqWriter.shutdown();

        new DlqReplayService().replayAll();
        assertTrue("source-dlq-v1".equals(damengQueryString(
                "SELECT \"NAME\" FROM " + dmTable(UNIQUE_TABLE) + " WHERE \"ID\" = ?", 300L)),
                "epoch mismatch guard failed");

        updateMysqlUniqueName(300L, "source-dlq-v1");
    }

    private void prepareTables() throws Exception {
        try (Connection mysqlConn = mysqlConn();
             Statement mysqlStmt = mysqlConn.createStatement();
             Connection dmConn = damengConn();
             Statement dmStmt = dmConn.createStatement()) {

            mysqlStmt.execute("DROP TABLE IF EXISTS `" + CHILD_TABLE + "`");
            mysqlStmt.execute("DROP TABLE IF EXISTS `" + UNIQUE_TABLE + "`");
            mysqlStmt.execute("DROP TABLE IF EXISTS `" + PARENT_TABLE + "`");

            mysqlStmt.execute("CREATE TABLE `" + PARENT_TABLE + "` (" +
                    "`id` BIGINT PRIMARY KEY," +
                    "`name` VARCHAR(64)" +
                    ")");
            mysqlStmt.execute("CREATE TABLE `" + CHILD_TABLE + "` (" +
                    "`id` BIGINT PRIMARY KEY," +
                    "`parent_id` BIGINT," +
                    "`name` VARCHAR(64)," +
                    "CONSTRAINT `fk_cds_acc_child_parent` FOREIGN KEY (`parent_id`) REFERENCES `" + PARENT_TABLE + "`(`id`)" +
                    ")");
            mysqlStmt.execute("CREATE TABLE `" + UNIQUE_TABLE + "` (" +
                    "`id` BIGINT PRIMARY KEY," +
                    "`code` VARCHAR(64) UNIQUE," +
                    "`name` VARCHAR(64)" +
                    ")");

            safeDmDrop(dmStmt, CHILD_TABLE);
            safeDmDrop(dmStmt, UNIQUE_TABLE);
            safeDmDrop(dmStmt, PARENT_TABLE);

            dmStmt.execute("CREATE TABLE " + dmTable(PARENT_TABLE) + " (" +
                    "\"ID\" BIGINT PRIMARY KEY," +
                    "\"NAME\" VARCHAR(64)" +
                    ")");
            dmStmt.execute("CREATE TABLE " + dmTable(CHILD_TABLE) + " (" +
                    "\"ID\" BIGINT PRIMARY KEY," +
                    "\"PARENT_ID\" BIGINT," +
                    "\"NAME\" VARCHAR(64)" +
                    ")");
            dmStmt.execute("ALTER TABLE " + dmTable(CHILD_TABLE) +
                    " ADD CONSTRAINT \"FK_CDS_ACC_CHILD_PARENT\" FOREIGN KEY (\"PARENT_ID\") REFERENCES " +
                    dmTable(PARENT_TABLE) + "(\"ID\")");
            dmStmt.execute("CREATE TABLE " + dmTable(UNIQUE_TABLE) + " (" +
                    "\"ID\" BIGINT PRIMARY KEY," +
                    "\"CODE\" VARCHAR(64)," +
                    "\"NAME\" VARCHAR(64)" +
                    ")");
            dmStmt.execute("ALTER TABLE " + dmTable(UNIQUE_TABLE) +
                    " ADD CONSTRAINT \"UK_CDS_ACC_UNIQUE_CODE\" UNIQUE(\"CODE\")");
        }
    }

    private void seedSourceData() throws Exception {
        try (Connection mysqlConn = mysqlConn()) {
            mysqlConn.setAutoCommit(false);
            try (PreparedStatement p1 = mysqlConn.prepareStatement(
                    "INSERT INTO `" + PARENT_TABLE + "` (`id`,`name`) VALUES (?,?)");
                 PreparedStatement p2 = mysqlConn.prepareStatement(
                         "INSERT INTO `" + CHILD_TABLE + "` (`id`,`parent_id`,`name`) VALUES (?,?,?)");
                 PreparedStatement p3 = mysqlConn.prepareStatement(
                         "INSERT INTO `" + UNIQUE_TABLE + "` (`id`,`code`,`name`) VALUES (?,?,?)")) {

                p1.setLong(1, 1L);
                p1.setString(2, "parent-1");
                p1.addBatch();
                p1.setLong(1, 2L);
                p1.setString(2, "parent-2");
                p1.addBatch();
                p1.executeBatch();

                p2.setLong(1, 11L);
                p2.setLong(2, 1L);
                p2.setString(3, "child-11");
                p2.addBatch();
                p2.setLong(1, 12L);
                p2.setLong(2, 2L);
                p2.setString(3, "child-12");
                p2.addBatch();
                p2.executeBatch();

                p3.setLong(1, 100L);
                p3.setString(2, "U100");
                p3.setString(3, "source-100");
                p3.addBatch();
                p3.setLong(1, 300L);
                p3.setString(2, "U300");
                p3.setString(3, "source-300");
                p3.addBatch();
                p3.executeBatch();
            }
            mysqlConn.commit();
        }

        try (Connection dmConn = damengConn();
             PreparedStatement cleanChild = dmConn.prepareStatement("DELETE FROM " + dmTable(CHILD_TABLE));
             PreparedStatement cleanUnique = dmConn.prepareStatement("DELETE FROM " + dmTable(UNIQUE_TABLE));
             PreparedStatement cleanParent = dmConn.prepareStatement("DELETE FROM " + dmTable(PARENT_TABLE))) {
            cleanChild.executeUpdate();
            cleanUnique.executeUpdate();
            cleanParent.executeUpdate();
        }
    }

    private void cleanupCheckpoint() {
        File checkpoint = new File(config.getCheckpointDir());
        deleteRecursively(checkpoint);
        checkpoint.mkdirs();
    }

    private void cleanupDlqFiles() {
        File dlqDir = new File(config.getCheckpointDir(), "dlq");
        deleteRecursively(dlqDir);
    }

    private void safeDmDrop(Statement stmt, String tableName) {
        try {
            stmt.execute("DROP TABLE " + dmTable(tableName));
        } catch (Exception ignore) {
        }
    }

    private Connection mysqlConn() throws SQLException {
        String url = String.format(
                "jdbc:mysql://%s:%d/%s?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai",
                config.getMysqlHost(), config.getMysqlPort(), config.getMysqlDatabase());
        return DriverManager.getConnection(url, config.getMysqlUsername(), config.getMysqlPassword());
    }

    private Connection damengConn() throws SQLException {
        String url = String.format("jdbc:dm://%s:%d/%s",
                config.getDamengHost(), config.getDamengPort(), config.getDamengDatabase());
        return DriverManager.getConnection(url, config.getDamengUsername(), config.getDamengPassword());
    }

    private long mysqlCount(String table) throws Exception {
        try (Connection conn = mysqlConn();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM `" + table + "`")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private long damengCount(String table) throws Exception {
        try (Connection conn = damengConn();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + dmTable(table))) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private long damengCountById(String table, long id) throws Exception {
        try (Connection conn = damengConn();
             PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM " + dmTable(table) + " WHERE \"ID\" = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private String damengQueryString(String sql, Object... params) throws Exception {
        try (Connection conn = damengConn();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return rs.getString(1);
            }
        }
    }

    private void insertDamengParent(long id, String name) throws Exception {
        try (Connection conn = damengConn();
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO " + dmTable(PARENT_TABLE) + " (\"ID\",\"NAME\") VALUES (?,?)")) {
            ps.setLong(1, id);
            ps.setString(2, name);
            ps.executeUpdate();
        }
    }

    private void deleteDamengById(String table, long id) throws Exception {
        try (Connection conn = damengConn();
             PreparedStatement ps = conn.prepareStatement("DELETE FROM " + dmTable(table) + " WHERE \"ID\" = ?")) {
            ps.setLong(1, id);
            ps.executeUpdate();
        }
    }

    private void updateMysqlUniqueName(long id, String name) throws Exception {
        try (Connection conn = mysqlConn();
             PreparedStatement ps = conn.prepareStatement("UPDATE `" + UNIQUE_TABLE + "` SET `name`=? WHERE `id`=?")) {
            ps.setString(1, name);
            ps.setLong(2, id);
            ps.executeUpdate();
        }
    }

    private void updateDamengUniqueName(long id, String name) throws Exception {
        try (Connection conn = damengConn();
             PreparedStatement ps = conn.prepareStatement("UPDATE " + dmTable(UNIQUE_TABLE) + " SET \"NAME\"=? WHERE \"ID\"=?")) {
            ps.setString(1, name);
            ps.setLong(2, id);
            ps.executeUpdate();
        }
    }

    private CanalEntry.Entry buildInsertEntry(String tableName, ColumnDef[] afterColumns) {
        CanalEntry.RowData.Builder rowData = CanalEntry.RowData.newBuilder();
        for (ColumnDef column : afterColumns) {
            rowData.addAfterColumns(toColumn(column));
        }
        CanalEntry.RowChange rowChange = CanalEntry.RowChange.newBuilder()
                .setEventType(CanalEntry.EventType.INSERT)
                .addRowDatas(rowData.build())
                .build();
        return buildEntry(tableName, rowChange);
    }

    private CanalEntry.Entry buildUpdateEntry(String tableName, ColumnDef[] beforeColumns, ColumnDef[] afterColumns) {
        CanalEntry.RowData.Builder rowData = CanalEntry.RowData.newBuilder();
        for (ColumnDef column : beforeColumns) {
            rowData.addBeforeColumns(toColumn(column));
        }
        for (ColumnDef column : afterColumns) {
            rowData.addAfterColumns(toColumn(column));
        }
        CanalEntry.RowChange rowChange = CanalEntry.RowChange.newBuilder()
                .setEventType(CanalEntry.EventType.UPDATE)
                .addRowDatas(rowData.build())
                .build();
        return buildEntry(tableName, rowChange);
    }

    private CanalEntry.Entry buildDeleteEntry(String tableName, ColumnDef[] beforeColumns) {
        CanalEntry.RowData.Builder rowData = CanalEntry.RowData.newBuilder();
        for (ColumnDef column : beforeColumns) {
            rowData.addBeforeColumns(toColumn(column));
        }
        CanalEntry.RowChange rowChange = CanalEntry.RowChange.newBuilder()
                .setEventType(CanalEntry.EventType.DELETE)
                .addRowDatas(rowData.build())
                .build();
        return buildEntry(tableName, rowChange);
    }

    private CanalEntry.Entry buildEntry(String tableName, CanalEntry.RowChange rowChange) {
        CanalEntry.Header header = CanalEntry.Header.newBuilder()
                .setSchemaName(config.getMysqlDatabase())
                .setTableName(tableName)
                .setLogfileName("mysql-bin.999999")
                .setLogfileOffset(System.nanoTime())
                .setExecuteTime(System.currentTimeMillis())
                .setEventType(rowChange.getEventType())
                .build();
        return CanalEntry.Entry.newBuilder()
                .setEntryType(CanalEntry.EntryType.ROWDATA)
                .setHeader(header)
                .setStoreValue(rowChange.toByteString())
                .build();
    }

    private CanalEntry.Column toColumn(ColumnDef col) {
        return CanalEntry.Column.newBuilder()
                .setName(col.name)
                .setValue(col.value)
                .setIsKey(col.isKey)
                .setUpdated(true)
                .build();
    }

    private String dmTable(String tableName) {
        return DamengIdentifier.quote(tableName);
    }

    private boolean waitUntil(Condition condition, long timeoutMs, long intervalMs) throws Exception {
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() - start < timeoutMs) {
            if (condition.test()) {
                return true;
            }
            Thread.sleep(intervalMs);
        }
        return false;
    }

    private void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private void deleteRecursively(File file) {
        if (file == null || !file.exists()) {
            return;
        }
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursively(child);
                }
            }
        }
        file.delete();
    }

    private static class ColumnDef {
        private final String name;
        private final String value;
        private final boolean isKey;

        private ColumnDef(String name, String value, boolean isKey) {
            this.name = name;
            this.value = value;
            this.isKey = isKey;
        }
    }

    private interface Condition {
        boolean test() throws Exception;
    }
}
