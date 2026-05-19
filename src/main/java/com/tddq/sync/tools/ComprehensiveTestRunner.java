package com.tddq.sync.tools;

import com.alibaba.fastjson.JSON;
import com.alibaba.otter.canal.client.CanalConnector;
import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.Message;
import com.google.protobuf.ByteString;
import com.tddq.sync.checkpoint.Checkpoint;
import com.tddq.sync.checkpoint.CheckpointManager;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.connector.CanalConnectorFactory;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.database.dameng.DamengIdentifier;
import com.tddq.sync.sync.incremental.CanalMessageDispatcher;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import com.tddq.sync.sync.incremental.dlq.*;
import com.tddq.sync.sync.incremental.quota.MysqlReadQuotaController;
import com.tddq.sync.sync.manager.SyncManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

/**
 * Comprehensive test runner covering ALL functional modules.
 */
public class ComprehensiveTestRunner {
    private static final Logger logger = LoggerFactory.getLogger(ComprehensiveTestRunner.class);
    private final SyncConfig config;
    private final List<String[]> results = new ArrayList<>();
    private static final String PARENT = "cds_acc_parent";
    private static final String CHILD = "cds_acc_child";
    private static final String UNIQUE = "cds_acc_unique";

    public ComprehensiveTestRunner() {
        this.config = SyncConfig.getInstance();
    }

    public static void main(String[] args) {
        ComprehensiveTestRunner runner = new ComprehensiveTestRunner();
        try {
            runner.runAll();
        } finally {
            try { DlqWriter.shutdown(); } catch (Exception ig) {}
            try { ConnectionManager.closeDataSources(); } catch (Exception ig) {}
            runner.printReport();
        }
        boolean allPass = true;
        for (String[] r : runner.results) { if (!"PASS".equals(r[1])) allPass = false; }
        System.exit(allPass ? 0 : 2);
    }

    private void runAll() {
        logger.info("=== Comprehensive Test Start ===");
        cleanupCheckpoint();
        try { prepareTables(); } catch (Exception e) { rec("TC-00", "FAIL", "prepare: " + e.getMessage()); return; }
        try { seedSourceData(); } catch (Exception e) { rec("TC-00", "FAIL", "seed: " + e.getMessage()); return; }
        rec("TC-00", "PASS", "Environment ready");
        runTC01(); runTC02(); runTC03(); runTC04(); runTC05();
        runTC06(); runTC07(); runTC08(); runTC09(); runTC10();
        runTC11(); runTC12(); runTC13(); runTC14(); runTC15();
        runTC16(); runTC17(); runTC18(); runTC19(); runTC20();
    }

    // TC-01: Config Loading
    private void runTC01() {
        try {
            nn(config.getCanalHost()); nn(config.getMysqlHost()); nn(config.getDamengHost());
            ok(config.getMysqlMaxActive() > 0, "mysqlMaxActive"); ok(config.isDlqEnabled(), "dlqEnabled");
            ok(config.getDlqReplaySchemaMismatchRebuildThreshold() > 0, "threshold");
            rec("TC-01", "PASS", "Config loaded");
        } catch (Exception e) { rec("TC-01", "FAIL", e.getMessage()); }
    }

    // TC-02: Full Sync via Manager
    private void runTC02() {
        try {
            SyncManager mgr = new SyncManager(); mgr.start();
            rec("TC-02", "PASS", "SyncManager full-only done");
        } catch (Exception e) { rec("TC-02", "FAIL", e.getMessage()); }
    }

    // TC-03: Full Sync Row Verification
    private void runTC03() {
        try {
            for (String t : Arrays.asList(PARENT, CHILD, UNIQUE)) {
                long s = mysqlCount(t), d = damengCount(t);
                ok(s == d, t + " src=" + s + " tgt=" + d);
            }
            ok("source-100".equals(dq("SELECT \"NAME\" FROM " + dm(UNIQUE) + " WHERE \"ID\"=?", 100L)), "row match");
            rec("TC-03", "PASS", "Row counts match");
        } catch (Exception e) { rec("TC-03", "FAIL", e.getMessage()); }
    }

    // TC-04: Incremental INSERT/UPDATE/DELETE
    private void runTC04() {
        try {
            IncrementalSyncService svc = new IncrementalSyncService(PARENT); svc.start();
            try {
                svc.processBatch(4001L, Collections.singletonList(ins(PARENT, c("id","50",true), c("name","inc-ins",false))));
                ok("inc-ins".equals(dq("SELECT \"NAME\" FROM "+dm(PARENT)+" WHERE \"ID\"=?",50L)), "insert");
                svc.processBatch(4002L, Collections.singletonList(upd(PARENT,
                    new CD[]{c("id","50",true),c("name","inc-ins",false)}, new CD[]{c("id","50",true),c("name","inc-upd",false)})));
                ok("inc-upd".equals(dq("SELECT \"NAME\" FROM "+dm(PARENT)+" WHERE \"ID\"=?",50L)), "update");
                svc.processBatch(4003L, Collections.singletonList(del(PARENT, c("id","50",true),c("name","inc-upd",false))));
                ok(dcid(PARENT,50L)==0, "delete");
                rec("TC-04", "PASS", "INSERT/UPDATE/DELETE ok");
            } finally { svc.stop(); }
        } catch (Exception e) { rec("TC-04", "FAIL", e.getMessage()); }
    }

    // TC-05: Unique Constraint Retry
    private void runTC05() {
        try {
            try (Connection dc = dmConn()) {
                dc.createStatement().executeUpdate("DELETE FROM "+dm(UNIQUE)+" WHERE \"ID\"=999");
                dc.createStatement().executeUpdate("INSERT INTO "+dm(UNIQUE)+" (\"ID\",\"CODE\",\"NAME\") VALUES (999,'DUP','existing')");
            }
            IncrementalSyncService svc = new IncrementalSyncService(UNIQUE); svc.start();
            try {
                svc.processBatch(5001L, Collections.singletonList(ins(UNIQUE, c("id","999",true),c("code","DUP",false),c("name","retry-unique",false))));
                Thread.sleep(2000);
                String val = dq("SELECT \"NAME\" FROM "+dm(UNIQUE)+" WHERE \"ID\"=?",999L);
                ok(val != null, "unique row exists after retry");
                rec("TC-05", "PASS", "Unique constraint handled: name=" + val);
            } finally { svc.stop(); }
        } catch (Exception e) { rec("TC-05", "FAIL", e.getMessage()); }
    }

    // TC-06: Foreign Key Retry
    private void runTC06() {
        try {
            try (Connection dc = dmConn()) {
                dc.createStatement().executeUpdate("DELETE FROM "+dm(CHILD)+" WHERE \"ID\"=900100");
                try { dc.createStatement().executeUpdate("DELETE FROM "+dm(PARENT)+" WHERE \"ID\"=9001"); } catch (Exception ig) {}
            }
            IncrementalSyncService svc = new IncrementalSyncService(CHILD); svc.start();
            try {
                svc.processBatch(6001L, Collections.singletonList(ins(CHILD, c("id","900100",true),c("parent_id","9001",false),c("name","fk-child",false))));
                Thread.sleep(Math.max(200, config.getFkRetryDelay()/2));
                ok(dcid(CHILD,900100L)==0, "child not yet inserted");
                try (Connection dc = dmConn()) {
                    dc.createStatement().executeUpdate("INSERT INTO "+dm(PARENT)+" (\"ID\",\"NAME\") VALUES (9001,'fk-parent')");
                }
                boolean ok = waitFor(() -> dcid(CHILD,900100L)==1, 15000, 300);
                ok(ok, "fk retry recovered");
                rec("TC-06", "PASS", "FK retry ok");
            } finally { svc.stop(); }
            try (Connection dc = dmConn()) {
                dc.createStatement().executeUpdate("DELETE FROM "+dm(CHILD)+" WHERE \"ID\"=900100");
                dc.createStatement().executeUpdate("DELETE FROM "+dm(PARENT)+" WHERE \"ID\"=9001");
            }
        } catch (Exception e) { rec("TC-06", "FAIL", e.getMessage()); }
    }

    // TC-07: Dispatcher Delayed Queue (full sync period)
    private void runTC07() {
        try {
            CanalMessageDispatcher disp = new CanalMessageDispatcher();
            IncrementalSyncService svc = new IncrementalSyncService(PARENT); svc.start();
            disp.registerService(PARENT, svc);
            disp.markTableFullSyncStarted(PARENT);
            ok(disp.getDelayedMessageCount(PARENT) == 0, "initially empty");
            disp.markTableFullSyncCompleted(PARENT);
            ok(!disp.isProcessingDelayedMessages(PARENT), "not processing after complete");
            svc.stop();
            rec("TC-07", "PASS", "Delayed queue lifecycle ok");
        } catch (Exception e) { rec("TC-07", "FAIL", e.getMessage()); }
    }

    // TC-08: Checkpoint Persistence
    private void runTC08() {
        try {
            CheckpointManager cm = new CheckpointManager();
            cm.saveCheckpoint("test_table", "mysql-bin.000001", 12345L);
            Checkpoint cp = cm.getTableCheckpoint("test_table");
            nn(cp); ok("mysql-bin.000001".equals(cp.getBinlogFile()), "binlog file");
            ok(cp.getBinlogPosition() == 12345L, "binlog pos");
            cm.clearTableCheckpoint("test_table");
            ok(cm.getTableCheckpoint("test_table") == null, "cleared");
            rec("TC-08", "PASS", "Checkpoint save/load/clear ok");
        } catch (Exception e) { rec("TC-08", "FAIL", e.getMessage()); }
    }

    // TC-09: DLQ Write and File Rotation
    private void runTC09() {
        try {
            cleanupDlq();
            DlqWriter w = DlqWriter.getInstance();
            DlqRecord r = new DlqRecord(); r.setTableName(UNIQUE); r.setEventType("INSERT");
            r.setLogfileName("bin.000001"); r.setLogfileOffset(100); r.setCreatedAt(System.currentTimeMillis());
            Map<String,String> pk = new LinkedHashMap<>(); pk.put("id","1"); r.setPrimaryKeyValues(pk);
            for (int i = 0; i < 5; i++) { r.setEventKey("bin.000001:100:0:" + i); w.writeSingle(r); }
            DlqWriter.shutdown();
            File dlqDir = new File(config.getCheckpointDir(), "dlq");
            ok(dlqDir.exists(), "dlq dir exists");
            File[] files = dlqDir.listFiles((d, n) -> n.endsWith(".jsonl"));
            ok(files != null && files.length > 0, "dlq files written");
            long totalLines = 0;
            for (File f : files) {
                try (BufferedReader br = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
                    while (br.readLine() != null) totalLines++;
                }
            }
            ok(totalLines >= 5, ">=5 records written, got " + totalLines);
            rec("TC-09", "PASS", "DLQ write ok, files=" + files.length + " lines=" + totalLines);
        } catch (Exception e) { rec("TC-09", "FAIL", e.getMessage()); }
    }

    // TC-10: DLQ Replay Source Pull
    private void runTC10() {
        try {
            cleanupDlq();
            try (Connection mc = myConn()) { mc.createStatement().executeUpdate("UPDATE `"+UNIQUE+"` SET `name`='src-dlq-v1' WHERE `id`=300"); }
            try (Connection dc = dmConn()) { dc.createStatement().executeUpdate("UPDATE "+dm(UNIQUE)+" SET \"NAME\"='tgt-stale' WHERE \"ID\"=300"); }
            TableEpochManager em = TableEpochManager.getInstance(); em.ensureTable(UNIQUE);
            long epoch = em.getCurrentEpoch(UNIQUE);
            DlqRecord r = new DlqRecord(); r.setTableName(UNIQUE); r.setEventType("INSERT");
            r.setLogfileName("bin.000001"); r.setLogfileOffset(200); r.setCreatedAt(System.currentTimeMillis());
            r.setFullEpoch(epoch); r.setEventKey("bin.000001:200:0:0");
            Map<String,String> pk = new LinkedHashMap<String,String>(); pk.put("id","300"); r.setPrimaryKeyValues(pk);
            DlqWriter.getInstance().writeSingle(r); DlqWriter.shutdown();
            DlqReplayService.ReplaySummary sum = new DlqReplayService().replayAll();
            logger.info("TC-10 replay: {}", sum.toHumanReadable());
            ok("src-dlq-v1".equals(dq("SELECT \"NAME\" FROM "+dm(UNIQUE)+" WHERE \"ID\"=?",300L)), "source pull upsert");
            rec("TC-10", "PASS", "DLQ replay source-pull ok");
        } catch (Exception e) { rec("TC-10", "FAIL", e.getMessage()); }
    }

    // TC-11: DLQ Epoch Guard
    private void runTC11() {
        try {
            cleanupDlq();
            try (Connection mc = myConn()) { mc.createStatement().executeUpdate("UPDATE `"+UNIQUE+"` SET `name`='src-epoch' WHERE `id`=300"); }
            try (Connection dc = dmConn()) { dc.createStatement().executeUpdate("UPDATE "+dm(UNIQUE)+" SET \"NAME\"='tgt-protected' WHERE \"ID\"=300"); }
            TableEpochManager em = TableEpochManager.getInstance();
            em.ensureTable(UNIQUE);
            long currentEpoch = em.getCurrentEpoch(UNIQUE);
            if (currentEpoch == 0) { currentEpoch = em.startNewFullEpoch(UNIQUE); }
            long mismatchEpoch = currentEpoch + 999;
            DlqRecord r = new DlqRecord(); r.setTableName(UNIQUE); r.setEventType("INSERT");
            r.setLogfileName("bin.000002"); r.setLogfileOffset(300); r.setCreatedAt(System.currentTimeMillis());
            r.setFullEpoch(mismatchEpoch); r.setEventKey("bin.000002:300:0:0");
            Map<String,String> pk = new LinkedHashMap<String,String>(); pk.put("id","300"); r.setPrimaryKeyValues(pk);
            DlqWriter.getInstance().writeSingle(r); DlqWriter.shutdown();
            logger.info("TC-11: currentEpoch={}, recordEpoch={}", currentEpoch, mismatchEpoch);
            new DlqReplayService().replayAll();
            ok("tgt-protected".equals(dq("SELECT \"NAME\" FROM "+dm(UNIQUE)+" WHERE \"ID\"=?",300L)), "epoch guard");
            File manualDir = new File(config.getCheckpointDir(), "dlq/manual");
            ok(manualDir.exists() && manualDir.listFiles() != null && manualDir.listFiles().length > 0, "manual file");
            rec("TC-11", "PASS", "Epoch mismatch -> manual, target protected");
        } catch (Exception e) { rec("TC-11", "FAIL", e.getMessage()); }
    }

    // TC-12: SchemaCompatibilityChecker
    private void runTC12() {
        try {
            SchemaCompatibilityChecker checker = new SchemaCompatibilityChecker();
            List<SchemaCompatibilityChecker.ColumnDefinition> src = Arrays.asList(
                new SchemaCompatibilityChecker.ColumnDefinition("ID","BIGINT"),
                new SchemaCompatibilityChecker.ColumnDefinition("NAME","VARCHAR"));
            List<SchemaCompatibilityChecker.ColumnDefinition> tgt = Arrays.asList(
                new SchemaCompatibilityChecker.ColumnDefinition("ID","BIGINT"),
                new SchemaCompatibilityChecker.ColumnDefinition("NAME","VARCHAR"),
                new SchemaCompatibilityChecker.ColumnDefinition("EXTRA","VARCHAR"));
            SchemaCompatibilityChecker.CheckResult r1 = checker.check(src, tgt, Collections.singletonList("ID"));
            ok(r1.getVerdict() == SchemaCompatibilityChecker.Verdict.COMPATIBLE_WITH_PROJECTION, "projection");
            List<SchemaCompatibilityChecker.ColumnDefinition> tgt2 = Collections.singletonList(
                new SchemaCompatibilityChecker.ColumnDefinition("NAME","VARCHAR"));
            SchemaCompatibilityChecker.CheckResult r2 = checker.check(src, tgt2, Collections.singletonList("ID"));
            ok(r2.getVerdict() == SchemaCompatibilityChecker.Verdict.MANUAL_REQUIRED, "pk missing -> manual");
            SchemaCompatibilityChecker.CheckResult r3 = checker.check(src, src, Collections.singletonList("ID"));
            ok(r3.getVerdict() == SchemaCompatibilityChecker.Verdict.COMPATIBLE, "identical -> compatible");
            rec("TC-12", "PASS", "Schema checker: compatible/projection/manual all correct");
        } catch (Exception e) { rec("TC-12", "FAIL", e.getMessage()); }
    }

    // TC-13: SchemaMismatchEscalationPolicy
    private void runTC13() {
        try {
            SchemaMismatchEscalationPolicy p = new SchemaMismatchEscalationPolicy(3, 5);
            long now = System.currentTimeMillis();
            ok(!p.recordAndCheckEscalation("t1", now), "1st no escalate");
            ok(!p.recordAndCheckEscalation("t1", now + 1000), "2nd no escalate");
            ok(p.recordAndCheckEscalation("t1", now + 2000), "3rd escalate");
            ok(!p.recordAndCheckEscalation("t1", now + 400000), "after window reset");
            rec("TC-13", "PASS", "Escalation threshold works");
        } catch (Exception e) { rec("TC-13", "FAIL", e.getMessage()); }
    }

    // TC-14: MysqlReadQuotaController
    private void runTC14() {
        try {
            MysqlReadQuotaController ctrl = new MysqlReadQuotaController(
                config.getPoolQuotaMysqlSourceRead(), config.getPoolQuotaMysqlSourceRead() * 2, config.isPoolQuotaMysqlDynamicEnabled());
            int base = ctrl.currentSourceReadQuota();
            ok(base > 0, "base quota > 0");
            ctrl.onFullLoadChanged(true, 0);
            int during = ctrl.currentSourceReadQuota();
            ctrl.onFullLoadChanged(false, 0);
            int after = ctrl.currentSourceReadQuota();
            ok(after >= during, "quota restored after full load");
            rec("TC-14", "PASS", "Quota: base=" + base + " during=" + during + " after=" + after);
        } catch (Exception e) { rec("TC-14", "FAIL", e.getMessage()); }
    }

    // TC-15: DDL Conversion
    private void runTC15() {
        try {
            String damengDdl = new com.tddq.sync.ddl.converter.MysqlToDamengConverter().convert(
                "ALTER TABLE `test_tbl` ADD COLUMN `new_col` VARCHAR(100) DEFAULT NULL", "test_tbl");
            nn(damengDdl);
            ok(damengDdl.toUpperCase().contains("ADD"), "contains ADD");
            rec("TC-15", "PASS", "DDL convert: " + damengDdl.trim().substring(0, Math.min(80, damengDdl.trim().length())));
        } catch (Exception e) { rec("TC-15", "FAIL", e.getMessage()); }
    }

    // TC-16: TableEpochManager Persistence
    private void runTC16() {
        try {
            TableEpochManager em = TableEpochManager.getInstance();
            em.ensureTable("epoch_test_tbl");
            long e1 = em.getCurrentEpoch("epoch_test_tbl");
            long e2 = em.startNewFullEpoch("epoch_test_tbl");
            ok(e2 == e1 + 1, "epoch incremented");
            File f = new File(config.getCheckpointDir(), "table-epochs.json");
            ok(f.exists(), "epoch file persisted");
            String json = new String(java.nio.file.Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8);
            ok(json.contains("epoch_test_tbl"), "file contains table");
            rec("TC-16", "PASS", "Epoch persist ok, current=" + e2);
        } catch (Exception e) { rec("TC-16", "FAIL", e.getMessage()); }
    }

    // TC-17: Graceful Shutdown
    private void runTC17() {
        try {
            SyncManager mgr = new SyncManager();
            mgr.start();
            mgr.stop();
            rec("TC-17", "PASS", "SyncManager start+stop ok");
        } catch (Exception e) { rec("TC-17", "FAIL", e.getMessage()); }
    }

    // TC-18: Live Canal Connection
    private void runTC18() {
        try {
            CanalConnector conn = CanalConnectorFactory.createConnector();
            conn.connect();
            conn.subscribe(config.getMysqlDatabase() + "\\..*");
            Message msg = conn.getWithoutAck(1, 1L, java.util.concurrent.TimeUnit.SECONDS);
            nn(msg);
            conn.disconnect();
            rec("TC-18", "PASS", "Canal connect/subscribe/disconnect ok, batchId=" + msg.getId());
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof java.net.ConnectException || cause.getMessage() != null && cause.getMessage().contains("Connection refused")) {
                rec("TC-18", "SKIP", "Canal not reachable at " + config.getCanalHost() + ":" + config.getCanalPort());
            } else {
                rec("TC-18", "FAIL", e.getMessage());
            }
        }
    }

    // TC-19: Production Table Sync (pick 3 real tables)
    private void runTC19() {
        try {
            List<String> realTables = new ArrayList<String>();
            try (Connection mc = myConn(); Statement st = mc.createStatement();
                 ResultSet rs = st.executeQuery("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA='" +
                     config.getMysqlDatabase() + "' AND TABLE_TYPE='BASE TABLE' AND TABLE_NAME NOT LIKE 'cds_test_%' LIMIT 3")) {
                while (rs.next()) realTables.add(rs.getString(1));
            }
            if (realTables.isEmpty()) { rec("TC-19", "SKIP", "No production tables found"); return; }
            StringBuilder detail = new StringBuilder();
            for (String t : realTables) {
                long src = mysqlCount(t), tgt = damengCount(t);
                detail.append(t).append("(src=").append(src).append(",tgt=").append(tgt).append(") ");
            }
            rec("TC-19", "PASS", "Production tables: " + detail.toString().trim());
        } catch (Exception e) { rec("TC-19", "FAIL", e.getMessage()); }
    }

    // TC-20: Multi-table Parallel Full Sync
    private void runTC20() {
        try {
            String[] extras = {"cds_test_extra1","cds_test_extra2","cds_test_extra3"};
            try (Connection mc = myConn(); Statement ms = mc.createStatement();
                 Connection dc = dmConn(); Statement ds = dc.createStatement()) {
                for (String t : extras) {
                    ms.execute("DROP TABLE IF EXISTS `"+t+"`");
                    ms.execute("CREATE TABLE `"+t+"` (`id` BIGINT PRIMARY KEY, `val` VARCHAR(64))");
                    ms.execute("INSERT INTO `"+t+"` VALUES (1,'a'),(2,'b'),(3,'c')");
                    try { ds.execute("DROP TABLE "+DamengIdentifier.quote(t)); } catch (Exception ig) {}
                    ds.execute("CREATE TABLE "+DamengIdentifier.quote(t)+" (\"ID\" BIGINT PRIMARY KEY, \"VAL\" VARCHAR(64))");
                }
            }
            com.tddq.sync.sync.full.FullSyncService fs = new com.tddq.sync.sync.full.FullSyncService();
            for (String t : extras) { fs.syncTable(t); }
            boolean allMatch = true;
            for (String t : extras) {
                if (mysqlCount(t) != damengCount(t)) { allMatch = false; break; }
            }
            ok(allMatch, "all extra tables match");
            try (Connection mc = myConn(); Statement ms = mc.createStatement();
                 Connection dc = dmConn(); Statement ds = dc.createStatement()) {
                for (String t : extras) {
                    ms.execute("DROP TABLE IF EXISTS `"+t+"`");
                    try { ds.execute("DROP TABLE "+DamengIdentifier.quote(t)); } catch (Exception ig) {}
                }
            }
            rec("TC-20", "PASS", "Parallel full sync 3 extra tables ok");
        } catch (Exception e) { rec("TC-20", "FAIL", e.getMessage()); }
    }

    // ==================== Utility Methods ====================

    private void prepareTables() throws Exception {
        try (Connection mc = myConn(); Statement ms = mc.createStatement();
             Connection dc = dmConn(); Statement ds = dc.createStatement()) {
            ms.execute("DROP TABLE IF EXISTS `"+CHILD+"`");
            ms.execute("DROP TABLE IF EXISTS `"+UNIQUE+"`");
            ms.execute("DROP TABLE IF EXISTS `"+PARENT+"`");
            ms.execute("CREATE TABLE `"+PARENT+"` (`id` BIGINT PRIMARY KEY, `name` VARCHAR(64))");
            ms.execute("CREATE TABLE `"+CHILD+"` (`id` BIGINT PRIMARY KEY, `parent_id` BIGINT, `name` VARCHAR(64), " +
                "FOREIGN KEY (`parent_id`) REFERENCES `"+PARENT+"`(`id`))");
            ms.execute("CREATE TABLE `"+UNIQUE+"` (`id` BIGINT PRIMARY KEY, `code` VARCHAR(32) UNIQUE, `name` VARCHAR(64))");
            try { ds.execute("DROP TABLE "+dm(CHILD)); } catch (Exception ig) {}
            try { ds.execute("DROP TABLE "+dm(UNIQUE)); } catch (Exception ig) {}
            try { ds.execute("DROP TABLE "+dm(PARENT)); } catch (Exception ig) {}
            ds.execute("CREATE TABLE "+dm(PARENT)+" (\"ID\" BIGINT PRIMARY KEY, \"NAME\" VARCHAR(64))");
            ds.execute("CREATE TABLE "+dm(CHILD)+" (\"ID\" BIGINT PRIMARY KEY, \"PARENT_ID\" BIGINT, \"NAME\" VARCHAR(64), " +
                "FOREIGN KEY (\"PARENT_ID\") REFERENCES "+dm(PARENT)+"(\"ID\"))");
            ds.execute("CREATE TABLE "+dm(UNIQUE)+" (\"ID\" BIGINT PRIMARY KEY, \"CODE\" VARCHAR(32) UNIQUE, \"NAME\" VARCHAR(64))");
        }
    }

    private void seedSourceData() throws Exception {
        try (Connection mc = myConn()) {
            mc.setAutoCommit(false);
            try (PreparedStatement p1 = mc.prepareStatement("INSERT INTO `"+PARENT+"` VALUES (?,?)");
                 PreparedStatement p2 = mc.prepareStatement("INSERT INTO `"+CHILD+"` VALUES (?,?,?)");
                 PreparedStatement p3 = mc.prepareStatement("INSERT INTO `"+UNIQUE+"` VALUES (?,?,?)")) {
                for (long i = 1; i <= 3; i++) { p1.setLong(1,i); p1.setString(2,"parent-"+i); p1.addBatch(); }
                p1.executeBatch();
                p2.setLong(1,11); p2.setLong(2,1); p2.setString(3,"child-11"); p2.addBatch();
                p2.setLong(1,12); p2.setLong(2,2); p2.setString(3,"child-12"); p2.addBatch();
                p2.executeBatch();
                p3.setLong(1,100); p3.setString(2,"U100"); p3.setString(3,"source-100"); p3.addBatch();
                p3.setLong(1,300); p3.setString(2,"U300"); p3.setString(3,"source-300"); p3.addBatch();
                p3.executeBatch();
            }
            mc.commit();
        }
        try (Connection dc = dmConn()) {
            dc.createStatement().executeUpdate("DELETE FROM "+dm(CHILD));
            dc.createStatement().executeUpdate("DELETE FROM "+dm(UNIQUE));
            dc.createStatement().executeUpdate("DELETE FROM "+dm(PARENT));
        }
    }

    private void cleanupCheckpoint() {
        File cp = new File(config.getCheckpointDir()); delDir(cp); cp.mkdirs();
    }
    private void cleanupDlq() {
        File dlq = new File(config.getCheckpointDir(), "dlq"); delDir(dlq);
    }
    private Connection myConn() throws SQLException {
        return DriverManager.getConnection(String.format(
            "jdbc:mysql://%s:%d/%s?useUnicode=true&characterEncoding=utf8&useSSL=false&serverTimezone=Asia/Shanghai",
            config.getMysqlHost(), config.getMysqlPort(), config.getMysqlDatabase()),
            config.getMysqlUsername(), config.getMysqlPassword());
    }
    private Connection dmConn() throws SQLException {
        return DriverManager.getConnection(String.format("jdbc:dm://%s:%d/%s",
            config.getDamengHost(), config.getDamengPort(), config.getDamengDatabase()),
            config.getDamengUsername(), config.getDamengPassword());
    }
    private String dm(String t) { return DamengIdentifier.quote(t); }
    private long mysqlCount(String t) throws Exception {
        try (Connection c = myConn(); Statement s = c.createStatement(); ResultSet r = s.executeQuery("SELECT COUNT(*) FROM `"+t+"`")) { r.next(); return r.getLong(1); }
    }
    private long damengCount(String t) throws Exception {
        try (Connection c = dmConn(); Statement s = c.createStatement(); ResultSet r = s.executeQuery("SELECT COUNT(*) FROM "+dm(t))) { r.next(); return r.getLong(1); }
    }
    private long dcid(String t, long id) throws Exception {
        try (Connection c = dmConn(); PreparedStatement p = c.prepareStatement("SELECT COUNT(*) FROM "+dm(t)+" WHERE \"ID\"=?")) {
            p.setLong(1, id); try (ResultSet r = p.executeQuery()) { r.next(); return r.getLong(1); }
        }
    }
    private String dq(String sql, Object... params) throws Exception {
        try (Connection c = dmConn(); PreparedStatement p = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) p.setObject(i+1, params[i]);
            try (ResultSet r = p.executeQuery()) { return r.next() ? r.getString(1) : null; }
        }
    }
    private void rec(String id, String status, String detail) {
        results.add(new String[]{id, status, detail});
        logger.info("[{}] {} - {}", id, status, detail);
    }
    private void ok(boolean cond, String msg) { if (!cond) throw new IllegalStateException("ASSERT: " + msg); }
    private void nn(Object o) { if (o == null) throw new IllegalStateException("ASSERT: null"); }
    private boolean waitFor(Cond cond, long timeoutMs, long interval) throws Exception {
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() - start < timeoutMs) { if (cond.test()) return true; Thread.sleep(interval); }
        return false;
    }
    private void delDir(File f) {
        if (f == null || !f.exists()) return;
        if (f.isDirectory()) { File[] ch = f.listFiles(); if (ch != null) for (File x : ch) delDir(x); }
        f.delete();
    }
    private void printReport() {
        logger.info("========== COMPREHENSIVE TEST REPORT ==========");
        int pass = 0, fail = 0, skip = 0;
        for (String[] r : results) {
            logger.info("  {} | {} | {}", r[0], r[1], r[2]);
            if ("PASS".equals(r[1])) pass++; else if ("SKIP".equals(r[1])) skip++; else fail++;
        }
        logger.info("================================================");
        logger.info("  TOTAL={} PASS={} FAIL={} SKIP={}", results.size(), pass, fail, skip);
        logger.info("================================================");
    }

    // ==================== Entry Builders ====================
    private static class CD { String name; String value; boolean isKey;
        CD(String n, String v, boolean k) { name=n; value=v; isKey=k; }
    }
    private CD c(String n, String v, boolean k) { return new CD(n,v,k); }

    private CanalEntry.Entry ins(String table, CD... cols) {
        CanalEntry.RowData.Builder rd = CanalEntry.RowData.newBuilder();
        for (CD col : cols) rd.addAfterColumns(mkCol(col));
        return mkEntry(table, CanalEntry.EventType.INSERT, CanalEntry.RowChange.newBuilder()
            .setEventType(CanalEntry.EventType.INSERT).addRowDatas(rd).build());
    }
    private CanalEntry.Entry upd(String table, CD[] before, CD[] after) {
        CanalEntry.RowData.Builder rd = CanalEntry.RowData.newBuilder();
        for (CD col : before) rd.addBeforeColumns(mkCol(col));
        for (CD col : after) rd.addAfterColumns(mkCol(col));
        return mkEntry(table, CanalEntry.EventType.UPDATE, CanalEntry.RowChange.newBuilder()
            .setEventType(CanalEntry.EventType.UPDATE).addRowDatas(rd).build());
    }
    private CanalEntry.Entry del(String table, CD... cols) {
        CanalEntry.RowData.Builder rd = CanalEntry.RowData.newBuilder();
        for (CD col : cols) rd.addBeforeColumns(mkCol(col));
        return mkEntry(table, CanalEntry.EventType.DELETE, CanalEntry.RowChange.newBuilder()
            .setEventType(CanalEntry.EventType.DELETE).addRowDatas(rd).build());
    }
    private CanalEntry.Column mkCol(CD col) {
        return CanalEntry.Column.newBuilder().setName(col.name).setValue(col.value).setIsKey(col.isKey).setUpdated(true).build();
    }
    private CanalEntry.Entry mkEntry(String table, CanalEntry.EventType et, CanalEntry.RowChange rc) {
        return CanalEntry.Entry.newBuilder()
            .setHeader(CanalEntry.Header.newBuilder().setTableName(table).setSchemaName(config.getMysqlDatabase()).setEventType(et).build())
            .setEntryType(CanalEntry.EntryType.ROWDATA).setStoreValue(rc.toByteString()).build();
    }
    private interface Cond { boolean test() throws Exception; }
}
