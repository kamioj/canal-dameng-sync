package com.tddq.sync.sync.full;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.sync.incremental.dlq.TableEpochManager;
import com.tddq.sync.util.TableDependencyResolver;
import com.tddq.sync.util.TableTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

/**
 * 两阶段全量执行器。
 * 流程: 预检查 → epoch初始化 → 清空(子→父,层级并行) → 装载(父→子,层级并行) → 完成
 * 支持崩溃恢复：重启后从 checkpoint 断点继续。
 */
public class TwoPhaseFullExecutor {
    private static final Logger logger = LoggerFactory.getLogger(TwoPhaseFullExecutor.class);

    private final FullSyncService fullSyncService;
    private final TableTopology topology;
    private final ExecutorService executor;
    private final Set<String> syncTableSet;
    private final TableDependencyResolver dependencyResolver;
    private final TwoPhaseCheckpoint checkpoint;
    private final ForeignKeyPreChecker preChecker;
    private final SystemEventReporter reporter;
    private final CycleConstraintHandler cycleHandler;

    public TwoPhaseFullExecutor(FullSyncService fullSyncService, TableTopology topology,
                                ExecutorService executor, Set<String> syncTableSet,
                                TableDependencyResolver dependencyResolver) {
        this(fullSyncService, topology, executor, syncTableSet, dependencyResolver, null);
    }

    public TwoPhaseFullExecutor(FullSyncService fullSyncService, TableTopology topology,
                                ExecutorService executor, Set<String> syncTableSet,
                                TableDependencyResolver dependencyResolver,
                                SystemEventReporter reporter) {
        this.fullSyncService = fullSyncService;
        this.topology = topology;
        this.executor = executor;
        this.syncTableSet = syncTableSet;
        this.dependencyResolver = dependencyResolver;
        this.reporter = reporter != null ? reporter : SystemEventReporter.NOOP;
        this.checkpoint = new TwoPhaseCheckpoint();
        this.preChecker = new ForeignKeyPreChecker(this.reporter);
        this.cycleHandler = new CycleConstraintHandler(this.reporter);
    }

    /**
     * 执行两阶段全量同步（含崩溃恢复）
     */
    public void execute() {
        // 1. 崩溃恢复检测
        if (checkpoint.loadFromDisk()) {
            logger.info("检测到未完成的两阶段全量 runId={}, phase={}", checkpoint.getRunId(), checkpoint.getPhase());
            resumeFromCheckpoint();
            return;
        }

        // 2. 预检查 + 构建上下文（snapshot 复用）
        PrecheckContext precheckCtx = null;
        if (SyncConfig.getInstance().isFullSyncPrecheckStrict()) {
            logger.info("== 两阶段预检查 ==");
            precheckCtx = preChecker.checkAndBuildContext(syncTableSet, dependencyResolver);
            if (!precheckCtx.getViolations().isEmpty()) {
                for (ForeignKeyPreChecker.Violation v : precheckCtx.getViolations()) {
                    logger.error("预检查阻断: {}", v);
                }
                throw new IllegalStateException("两阶段全量预检查失败，存在 "
                        + precheckCtx.getViolations().size() + " 项违规，阻断启动");
            }
            logger.info("预检查通过 (snapshot: {} 批次, {} FK行, {}ms)",
                    precheckCtx.getSnapshotBatchCount(),
                    precheckCtx.getTotalFkRows(),
                    precheckCtx.getSnapshotLoadMs());
        }

        // 3. Epoch 一次性 bump
        String runId = UUID.randomUUID().toString().substring(0, 8);
        TwoPhaseReport report = new TwoPhaseReport(runId);
        if (precheckCtx != null) {
            report.setSnapshotMetrics(precheckCtx.getSnapshotBatchCount(),
                    precheckCtx.getTotalFkRows(), precheckCtx.getSnapshotLoadMs());
        }

        Throwable fatal = null;
        try {
            Map<String, Long> epochMap = new HashMap<>();
            TableEpochManager em = TableEpochManager.getInstance();
            for (String table : syncTableSet) {
                long epoch = em.startNewFullEpoch(table);
                epochMap.put(table.toLowerCase(), epoch);
            }
            logger.info("两阶段 epoch bump 完成: runId={}, epochs={}", runId, epochMap);

            // 4. 初始化 checkpoint
            checkpoint.initNewRun(runId, epochMap);

            // 5. 构建 SCC 收缩 DAG（如果有 snapshot）
            CondensedTopology condensed = null;
            if (precheckCtx != null && precheckCtx.getSnapshot() != null) {
                Map<String, Set<String>> allDeps = extractInScopeDependencies(precheckCtx);
                if (!allDeps.isEmpty()) {
                    condensed = CondensedTopology.build(allDeps);
                    logger.info("SCC 收缩 DAG: {} 层, {} 个循环组",
                            condensed.getDagLevels().size(), condensed.getCycleGroups().size());
                }
            }

            // 6. 清空阶段 (子→父, 层级并行)
            executeClearPhase(condensed);

            // 7. 装载阶段 (父→子, 层级并行)
            executeLoadPhase(condensed);

            // 8. 完成
            checkpoint.markDone();
            logger.info("两阶段全量完成: runId={}", runId);
        } catch (Throwable t) {
            fatal = t;
            throw t instanceof RuntimeException ? (RuntimeException) t : new RuntimeException(t);
        } finally {
            report.generateAndFlush(fatal);
        }
    }

    private Map<String, Set<String>> extractInScopeDependencies(PrecheckContext ctx) {
        Map<String, Set<String>> deps = new HashMap<>();
        ForeignKeySnapshot snap = ctx.getSnapshot();
        for (String childKey : ctx.getScopeKeys()) {
            for (ForeignKeySnapshot.Edge edge : snap.getParentsOf(childKey)) {
                String parentKey = edge.parentKey();
                if (ctx.getScopeKeys().contains(parentKey)) {
                    deps.computeIfAbsent(childKey, k -> new HashSet<>()).add(parentKey);
                }
            }
        }
        return deps;
    }

    /** 崩溃恢复：从 checkpoint 断点继续（无 SCC 信息，使用拓扑层级） */
    private void resumeFromCheckpoint() {
        logger.info("恢复两阶段全量: runId={}, phase={}", checkpoint.getRunId(), checkpoint.getPhase());
        TwoPhaseCheckpoint.Phase phase = checkpoint.getPhase();
        if (phase == TwoPhaseCheckpoint.Phase.CLEARING) {
            executeClearPhase(null);
            executeLoadPhase(null);
        } else if (phase == TwoPhaseCheckpoint.Phase.LOADING) {
            executeLoadPhase(null);
        }
        checkpoint.markDone();
        logger.info("恢复完成: runId={}", checkpoint.getRunId());
    }

    /** 清空阶段：按反向拓扑层级执行，同层并行 */
    private void executeClearPhase(CondensedTopology condensed) {
        logger.info("== Phase C: clear tables (child -> parent) ==");
        List<List<String>> reverseLevels;
        if (condensed != null) {
            List<List<String>> dagLevels = condensed.getDagLevels();
            reverseLevels = new ArrayList<>();
            for (int i = dagLevels.size() - 1; i >= 0; i--) {
                List<String> expanded = expandLevel(dagLevels.get(i), condensed);
                reverseLevels.add(expanded);
            }
        } else {
            reverseLevels = topology.getReverseLevels();
        }
        Map<String, Boolean> inboundFkMap = buildInboundFkMap();
        Set<String> failedTables = new LinkedHashSet<>();
        Map<String, Throwable> lastErrors = new LinkedHashMap<>();

        for (int i = 0; i < reverseLevels.size(); i++) {
            List<String> level = reverseLevels.get(i);
            List<String> pending = new ArrayList<>();
            for (String table : level) {
                if (!syncTableSet.contains(table.toLowerCase())) {
                    continue;
                }
                if (checkpoint.isClearDone(table)) {
                    continue;
                }
                pending.add(table);
            }
            if (pending.isEmpty()) {
                continue;
            }

            logger.info("clear level {}/{}: {} tables {}", i + 1, reverseLevels.size(), pending.size(), pending);
            List<CompletableFuture<Map.Entry<String, Throwable>>> futures = new ArrayList<>();
            List<String> clearedInLevel = Collections.synchronizedList(new ArrayList<>());
            for (String table : pending) {
                boolean hasInbound = Boolean.TRUE.equals(inboundFkMap.get(table.toLowerCase()));
                futures.add(CompletableFuture.supplyAsync(() -> {
                    try {
                        fullSyncService.clearTableOnly(table, hasInbound);
                        clearedInLevel.add(table);
                        return null;
                    } catch (Exception e) {
                        return new AbstractMap.SimpleEntry<>(table, e);
                    }
                }, executor));
            }

            for (CompletableFuture<Map.Entry<String, Throwable>> future : futures) {
                try {
                    Map.Entry<String, Throwable> failure = future.get();
                    if (failure == null) {
                        continue;
                    }
                    String table = failure.getKey();
                    failedTables.add(table);
                    lastErrors.put(table, failure.getValue());
                    logger.warn("clear table failed, will retry later: table={}, reason={}",
                            table, failure.getValue().getMessage());
                } catch (Exception e) {
                    throw new RuntimeException("clear phase failed", e);
                }
            }
            // 批量持久化本层已清空的表
            checkpoint.markClearDoneBatch(clearedInLevel);
        }

        retryFailedClears(failedTables, inboundFkMap, lastErrors);
        if (!failedTables.isEmpty()) {
            String failed = String.join(", ", failedTables);
            RuntimeException ex = new RuntimeException("clear phase still has failed tables: " + failed);
            Throwable cause = lastErrors.get(failedTables.iterator().next());
            if (cause != null) {
                ex.initCause(cause);
            }
            throw ex;
        }

        checkpoint.transitionToLoading();
        logger.info("clear phase finished");
    }

    /** 装载阶段：按正向拓扑层级执行，同层并行 */
    private void executeLoadPhase(CondensedTopology condensed) {
        logger.info("== 阶段D: 装载 (父→子) ==");
        List<List<String>> levels;
        if (condensed != null) {
            levels = new ArrayList<>();
            for (List<String> dagLevel : condensed.getDagLevels()) {
                levels.add(expandLevel(dagLevel, condensed));
            }
        } else {
            levels = topology.getLevels();
        }

        for (int i = 0; i < levels.size(); i++) {
            List<String> level = levels.get(i);
            List<String> pending = new ArrayList<>();
            for (String table : level) {
                if (!syncTableSet.contains(table.toLowerCase())) continue;
                if (!checkpoint.isClearDone(table)) {
                    logger.warn("表 {} 未完成清空，跳过装载", table);
                    continue;
                }
                if (checkpoint.isLoadDone(table)) continue;
                pending.add(table);
            }
            if (pending.isEmpty()) continue;

            logger.info("装载层级 {}/{}: {} 张表 {}", i + 1, levels.size(), pending.size(), pending);
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (String table : pending) {
                futures.add(CompletableFuture.runAsync(() -> {
                    try {
                        fullSyncService.loadTableOnly(table);
                        checkpoint.markLoadDone(table);
                    } catch (Exception e) {
                        throw new RuntimeException("装载表 " + table + " 失败", e);
                    }
                }, executor));
            }
            waitAll(futures, "装载");
        }
        logger.info("装载阶段完成");
    }

    /** 构建入向 FK 映射 */
    private Map<String, Boolean> buildInboundFkMap() {
        Map<String, Boolean> map = new HashMap<>();
        try (Connection conn = ConnectionManager.getDamengConnection()) {
            for (String table : syncTableSet) {
                map.put(table.toLowerCase(), preChecker.hasInboundForeignKeys(conn, table));
            }
        } catch (Exception e) {
            logger.warn("查询入向 FK 失败，将对所有表使用 DELETE 清空", e);
            for (String table : syncTableSet) {
                map.put(table.toLowerCase(), true);
            }
        }
        return map;
    }

    private void retryFailedClears(Set<String> failedTables, Map<String, Boolean> inboundFkMap,
                                   Map<String, Throwable> lastErrors) {
        int round = 1;
        while (!failedTables.isEmpty()) {
            Set<String> snapshot = new LinkedHashSet<>(failedTables);
            int before = snapshot.size();
            logger.warn("retry clear round {}, pending {} tables: {}", round, before, snapshot);

            for (String table : snapshot) {
                boolean hasInbound = Boolean.TRUE.equals(inboundFkMap.get(table.toLowerCase()));
                try {
                    fullSyncService.clearTableOnly(table, hasInbound);
                    checkpoint.markClearDone(table);
                    failedTables.remove(table);
                    lastErrors.remove(table);
                    logger.info("retry clear succeeded: {}", table);
                } catch (Exception e) {
                    lastErrors.put(table, e);
                    logger.warn("retry clear still failed: table={}, reason={}", table, e.getMessage());
                }
            }

            if (failedTables.size() == before) {
                break;
            }
            round++;
        }
    }

    private void waitAll(List<CompletableFuture<Void>> futures, String phaseName) {
        for (CompletableFuture<Void> f : futures) {
            try {
                f.get();
            } catch (Exception e) {
                logger.error("{}阶段任务失败", phaseName, e);
                throw new RuntimeException(phaseName + "阶段失败", e);
            }
        }
    }

    /**
     * 将 condensed DAG 层级中的 nodeId 展开为实际表名列表。
     * 循环组展开为组内所有表，非循环节点直接返回。
     */
    private List<String> expandLevel(List<String> dagLevel, CondensedTopology condensed) {
        List<String> expanded = new ArrayList<>();
        for (String nodeId : dagLevel) {
            expanded.addAll(condensed.getGroupTables(nodeId));
        }
        return expanded;
    }
}
