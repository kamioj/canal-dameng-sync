package com.tddq.sync.sync.execution.phase;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.config.TableDependencyXmlParser;
import com.tddq.sync.sync.execution.TableSyncExecutionStrategy;
import com.tddq.sync.sync.full.FullSyncService;
import com.tddq.sync.sync.incremental.CanalMessageDispatcher;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import com.tddq.sync.sync.manager.NewTableHandler;
import com.tddq.sync.util.TableDependencyResolver;
import com.tddq.sync.util.TableNode;
import com.tddq.sync.util.TableTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

/**
 * 阶段执行上下文，封装跨阶段需要共享的数据。
 */
public class PhaseContext {
    private static final Logger logger = LoggerFactory.getLogger(PhaseContext.class);

    private final TableTopology topology;
    private final FullSyncService fullSyncService;
    private final ExecutorService tableExecutor;
    private volatile CanalMessageDispatcher messageDispatcher;
    private final Supplier<CanalMessageDispatcher> dispatcherSupplier;
    private final List<IncrementalSyncService> incrementalServices;
    private final Set<String> incrementalTableSet;
    private final NewTableHandler newTableHandler;
    private final boolean incrementalEnabled;
    private final List<String> tableOrder;
    private final TableDependencyXmlParser.TableConfigResult tableConfig;
    private final SyncConfig syncConfig;
    private final List<String> dependencyPhaseTables;

    private final Set<String> completedTables = ConcurrentHashMap.newKeySet();
    private final Set<String> failedTables = ConcurrentHashMap.newKeySet();

    public PhaseContext(TableTopology topology, TableSyncExecutionStrategy.SyncContext context) {
        this.topology = topology;
        this.fullSyncService = context.getFullSyncService();
        this.tableExecutor = context.getTableExecutor();
        this.messageDispatcher = context.getMessageDispatcher();
        this.dispatcherSupplier = context.getMessageDispatcherSupplier();
        this.incrementalServices = context.getIncrementalServices();
        this.incrementalTableSet = context.getIncrementalTableSet();
        this.newTableHandler = context.getNewTableHandler();
        this.incrementalEnabled = context.isEnableIncrementalSync();
        this.tableOrder = buildTableOrder(topology, context.getTableOrder());
        this.tableConfig = context.getTableConfig();
        this.syncConfig = context.getSyncConfig();
        this.dependencyPhaseTables = Collections.unmodifiableList(computeDependencyPhaseTables());
        markDisabledTablesCompleted();
    }

    private List<String> buildTableOrder(TableTopology topology, List<String> providedOrder) {
        LinkedHashSet<String> ordered = new LinkedHashSet<>();
        if (providedOrder != null) {
            for (String table : providedOrder) {
                if (table != null && !table.trim().isEmpty()) {
                    ordered.add(table.trim());
                }
            }
        }
        for (TableNode node : topology.getAllNodes()) {
            if (node != null && node.getTableName() != null) {
                ordered.add(node.getTableName());
            }
        }
        return new ArrayList<>(ordered);
    }

    private List<String> computeDependencyPhaseTables() {
        if (tableConfig == null || tableConfig.getDependencyResolver() == null) {
            return Collections.emptyList();
        }
        TableDependencyResolver resolver = tableConfig.getDependencyResolver();
        Map<String, Set<String>> dependencyMap = resolver.getDependencies();
        if (dependencyMap.isEmpty()) {
            return Collections.emptyList();
        }
        Set<String> priority = new HashSet<>();
        for (Map.Entry<String, Set<String>> entry : dependencyMap.entrySet()) {
            if (entry.getKey() != null) {
                priority.add(entry.getKey().toLowerCase());
            }
            for (String dep : entry.getValue()) {
                if (dep != null) {
                    priority.add(dep.toLowerCase());
                }
            }
        }

        List<String> sourceOrder = tableOrder.isEmpty()
                ? new ArrayList<>(priority)
                : new ArrayList<>(tableOrder);
        List<String> sorted;
        try {
            sorted = resolver.topologicalSort(sourceOrder);
        } catch (IllegalStateException ex) {
            logger.warn("依赖排序失败，将跳过依赖阶段: {}", ex.getMessage());
            return Collections.emptyList();
        }

        List<String> result = new ArrayList<>();
        for (String table : sorted) {
            if (table == null) {
                continue;
            }
            if (priority.contains(table.toLowerCase())) {
                result.add(table);
            }
        }
        return result;
    }

    private void markDisabledTablesCompleted() {
        for (TableNode node : topology.getAllNodes()) {
            if (node != null && !node.isEnable()) {
                completedTables.add(normalize(node.getTableName()));
            }
        }
    }

    private String normalize(String table) {
        return table == null ? "" : table.toLowerCase();
    }

    public TableTopology getTopology() {
        return topology;
    }

    public ExecutorService getTableExecutor() {
        return tableExecutor;
    }

    public boolean isIncrementalEnabled() {
        return incrementalEnabled;
    }

    public CanalMessageDispatcher getMessageDispatcher() {
        return messageDispatcher;
    }

    public CanalMessageDispatcher ensureMessageDispatcher() {
        if (messageDispatcher == null && dispatcherSupplier != null) {
            synchronized (this) {
                if (messageDispatcher == null) {
                    messageDispatcher = dispatcherSupplier.get();
                }
            }
        }
        return messageDispatcher;
    }

    public List<IncrementalSyncService> getIncrementalServices() {
        return incrementalServices;
    }

    public Set<String> getIncrementalTableSet() {
        return incrementalTableSet;
    }

    public NewTableHandler getNewTableHandler() {
        return newTableHandler;
    }

    public SyncConfig getSyncConfig() {
        return syncConfig;
    }

    public List<String> getOrderedTables() {
        return Collections.unmodifiableList(tableOrder);
    }

    public List<String> getDependencyPhaseTables() {
        return dependencyPhaseTables;
    }

    public boolean isTableCompleted(String tableName) {
        return completedTables.contains(normalize(tableName));
    }

    public void markTableCompleted(String tableName) {
        completedTables.add(normalize(tableName));
        failedTables.remove(normalize(tableName));
    }

    public boolean runFullSync(String tableName) {
        String normalized = normalize(tableName);
        TableNode node = topology.getNode(tableName);
        if (node == null) {
            logger.warn("拓扑中未找到表 {}，跳过", tableName);
            completedTables.add(normalized);
            failedTables.remove(normalized);
            return true;
        }
        if (!node.isEnable()) {
            logger.info("表 {} 在配置中被禁用，跳过全量同步", tableName);
            completedTables.add(normalized);
            failedTables.remove(normalized);
            return true;
        }
        try {
            if (messageDispatcher != null) {
                messageDispatcher.markTableFullSyncStarted(tableName);
            }
            fullSyncService.syncTable(tableName);
            completedTables.add(normalized);
            failedTables.remove(normalized);
            logger.info("表 {} 全量同步完成", tableName);
            return true;
        } catch (Exception ex) {
            failedTables.add(normalized);
            logger.error("表 {} 全量同步失败", tableName, ex);
            return false;
        } finally {
            if (messageDispatcher != null) {
                try {
                    messageDispatcher.markTableFullSyncCompleted(tableName);
                } catch (Exception markEx) {
                    logger.warn("标记表 {} 全量同步完成状态失败", tableName, markEx);
                }
            }
        }
    }

    public List<String> getUnfinishedTables() {
        List<String> remaining = new ArrayList<>();
        for (String table : tableOrder) {
            if (!isTableCompleted(table)) {
                remaining.add(table);
            }
        }
        return remaining;
    }

    public boolean hasUnfinishedTables() {
        return !getUnfinishedTables().isEmpty();
    }

    public List<String> getFailedTablesSnapshot() {
        List<String> failed = new ArrayList<>();
        for (String table : tableOrder) {
            if (failedTables.contains(normalize(table))) {
                failed.add(table);
            }
        }
        return failed;
    }
}


