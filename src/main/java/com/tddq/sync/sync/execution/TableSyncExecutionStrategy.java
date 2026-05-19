package com.tddq.sync.sync.execution;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.config.TableDependencyXmlParser;
import com.tddq.sync.sync.full.FullSyncService;
import com.tddq.sync.sync.incremental.CanalMessageDispatcher;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import com.tddq.sync.sync.manager.NewTableHandler;
import com.tddq.sync.util.TableTopology;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

/**
 * 表同步执行策略接口（Strategy 模式）
 * 定义不同的同步执行策略
 */
public interface TableSyncExecutionStrategy {
    
    /**
     * 执行同步
     * @param topology 表拓扑图
     * @param context 同步上下文
     */
    void execute(TableTopology topology, SyncContext context);

    /**
     * 同步上下文
     * 包含执行同步所需的所有上下文信息
     */
    class SyncContext {
        private final FullSyncService fullSyncService;
        private final ExecutorService tableExecutor;
        private final CanalMessageDispatcher messageDispatcher;
        private final Supplier<CanalMessageDispatcher> messageDispatcherSupplier;
        private final List<IncrementalSyncService> incrementalServices;
        private final Set<String> incrementalTableSet;
        private final NewTableHandler newTableHandler;
        private final boolean enableIncrementalSync;
        private final List<String> tableOrder;
        private final TableDependencyXmlParser.TableConfigResult tableConfig;
        private final SyncConfig syncConfig;

        public SyncContext(FullSyncService fullSyncService,
                          ExecutorService tableExecutor,
                          CanalMessageDispatcher messageDispatcher,
                          List<IncrementalSyncService> incrementalServices,
                          Set<String> incrementalTableSet,
                          NewTableHandler newTableHandler,
                          boolean enableIncrementalSync,
                          List<String> tableOrder,
                          TableDependencyXmlParser.TableConfigResult tableConfig,
                          SyncConfig syncConfig,
                          Supplier<CanalMessageDispatcher> messageDispatcherSupplier) {
            this.fullSyncService = fullSyncService;
            this.tableExecutor = tableExecutor;
            this.messageDispatcher = messageDispatcher;
            this.incrementalServices = incrementalServices;
            this.incrementalTableSet = incrementalTableSet;
            this.newTableHandler = newTableHandler;
            this.enableIncrementalSync = enableIncrementalSync;
            this.tableOrder = tableOrder;
            this.tableConfig = tableConfig;
            this.syncConfig = syncConfig;
            this.messageDispatcherSupplier = messageDispatcherSupplier;
        }

        public FullSyncService getFullSyncService() {
            return fullSyncService;
        }

        public ExecutorService getTableExecutor() {
            return tableExecutor;
        }

        public CanalMessageDispatcher getMessageDispatcher() {
            return messageDispatcher;
        }

        public Supplier<CanalMessageDispatcher> getMessageDispatcherSupplier() {
            return messageDispatcherSupplier;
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

        public boolean isEnableIncrementalSync() {
            return enableIncrementalSync;
        }

        public List<String> getTableOrder() {
            return tableOrder;
        }

        public TableDependencyXmlParser.TableConfigResult getTableConfig() {
            return tableConfig;
        }

        public SyncConfig getSyncConfig() {
            return syncConfig;
        }
    }
}

