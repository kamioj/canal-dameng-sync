package com.tddq.sync.sync.manager;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.util.TableTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * 根据配置选择同步模式策略
 */
public class SyncModeStrategyFactory {

    private static final Logger logger = LoggerFactory.getLogger(SyncModeStrategyFactory.class);

    private SyncModeStrategyFactory() {}

    public static SyncModeStrategy create(SyncConfig config, SyncManager manager) {
        boolean enableFull = config.isEnableFullSync();
        boolean enableIncremental = config.isEnableIncrementalSync() && config.isCanalEnabled();

        if (!config.isCanalEnabled()) {
            logger.info("Canal 已禁用 (canal.enabled=false)，增量同步将跳过");
            if (config.isEnableIncrementalSync()) {
                logger.warn("注意: sync.incremental.enabled=true 但 canal.enabled=false，增量同步实际不会执行");
            }
        }

        if (enableFull && enableIncremental) {
            return new FullAndIncrementalStrategy(manager);
        }
        if (enableFull) {
            return new FullOnlyStrategy(manager);
        }
        if (enableIncremental) {
            return new IncrementalOnlyStrategy(manager);
        }

        return new NoopStrategy();
    }

    private static class FullAndIncrementalStrategy implements SyncModeStrategy {
        private final SyncManager manager;

        private FullAndIncrementalStrategy(SyncManager manager) {
            this.manager = manager;
        }

        @Override
        public boolean execute(TableTopology topology) {
            manager.executeFullSyncWithIncremental(topology);
            return true;
        }
    }

    private static class FullOnlyStrategy implements SyncModeStrategy {
        private final SyncManager manager;

        private FullOnlyStrategy(SyncManager manager) {
            this.manager = manager;
        }

        @Override
        public boolean execute(TableTopology topology) {
            manager.executeFullSyncOnly(topology);
            return false;
        }
    }

    private static class IncrementalOnlyStrategy implements SyncModeStrategy {
        private final SyncManager manager;

        private IncrementalOnlyStrategy(SyncManager manager) {
            this.manager = manager;
        }

        @Override
        public boolean execute(TableTopology topology) {
            // 使用完整的配置表列表，而非仅拓扑节点
            // 拓扑图只包含有FK依赖关系的表，独立表会被遗漏
            List<String> tableNames = manager.getCurrentTableOrder();
            if (tableNames == null || tableNames.isEmpty()) {
                // 回退到拓扑节点（理论上不应发生）
                tableNames = new ArrayList<>();
                for (com.tddq.sync.util.TableNode node : topology.getAllNodes()) {
                    tableNames.add(node.getTableName());
                }
            }
            manager.startIncrementalSync(tableNames);
            return true;
        }
    }

    private static class NoopStrategy implements SyncModeStrategy {
        @Override
        public boolean execute(TableTopology topology) {
            logger.warn("No sync strategy available, skipping sync execution");
            return false;
        }
    }
}


