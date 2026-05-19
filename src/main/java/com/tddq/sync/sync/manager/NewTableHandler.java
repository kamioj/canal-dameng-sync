package com.tddq.sync.sync.manager;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.ddl.strategy.DdlStrategy;
import com.tddq.sync.sync.incremental.CanalMessageDispatcher;
import com.tddq.sync.sync.incremental.DdlEventListener;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 新建表 DDL 事件处理器
 * 负责监听 Canal DDL 事件并对新建表执行结构/数据同步和增量注册
 */
public class NewTableHandler implements DdlEventListener {

    private static final Logger logger = LoggerFactory.getLogger(NewTableHandler.class);

    private static final Pattern CREATE_TABLE_PATTERN = Pattern.compile(
            "(?i)create\\s+table\\s+(?:if\\s+not\\s+exists\\s+)?(?:([\\w$]+)\\.)?([\\w$]+)"
    );

    private final SyncConfig config;
    private final ExecutorService tableExecutor;
    private final List<IncrementalSyncService> incrementalServices;
    private final Set<String> knownTables;
    private final Set<String> incrementalTableSet;
    private final DdlStrategy ddlStrategy;
    private final Supplier<CanalMessageDispatcher> dispatcherSupplier;

    public NewTableHandler(SyncConfig config,
                           ExecutorService tableExecutor,
                           List<IncrementalSyncService> incrementalServices,
                           Set<String> incrementalTableSet,
                           DdlStrategy ddlStrategy,
                           Supplier<CanalMessageDispatcher> dispatcherSupplier) {
        this.config = config;
        this.tableExecutor = tableExecutor;
        this.incrementalServices = incrementalServices != null
                ? incrementalServices
                : new CopyOnWriteArrayList<>();
        this.incrementalTableSet = incrementalTableSet != null
                ? incrementalTableSet
                : ConcurrentHashMap.newKeySet();
        this.ddlStrategy = ddlStrategy;
        this.dispatcherSupplier = dispatcherSupplier;
        this.knownTables = ConcurrentHashMap.newKeySet();
    }

    /**
     * 记录已知表，避免对已有表重复触发新建逻辑
     */
    public void trackKnownTables(List<String> tables) {
        if (tables == null) {
            return;
        }
        for (String table : tables) {
            if (table != null) {
                knownTables.add(table.toLowerCase());
            }
        }
    }

    /**
     * 清理内部状态（用于 SyncManager stop 后重置）
     */
    public void reset() {
        knownTables.clear();
    }

    @Override
    public void onDdlEvent(String schemaName, String tableName, CanalEntry.EventType eventType, String sql) {
        if (sql == null || sql.trim().isEmpty()) {
            return;
        }

        String ddlSql = sql.trim();
        String candidate = extractCreatedTableName(ddlSql);
        if (candidate == null) {
            if (ddlSql.toLowerCase().startsWith("create table") && tableName != null && !tableName.isEmpty()) {
                candidate = tableName;
            } else {
                return;
            }
        }

        final String createdTable = candidate;
        String normalized = createdTable.toLowerCase();

        if (knownTables.contains(normalized)) {
            logger.debug("DDL 事件表 {} 已存在于管理列表，忽略", createdTable);
            return;
        }

        knownTables.add(normalized);
        logger.info("检测到新建表 {} (schema={}): 触发结构/数据同步", createdTable, schemaName);
        tableExecutor.submit(() -> handleNewTableCreation(createdTable));
    }

    private void handleNewTableCreation(String tableName) {
        try {
            // 新建表无论 sync.ddl 配置如何，都需要先同步表结构到目标库
            // 否则后续的全量同步和增量同步都无法工作
            logger.info("新建表 {} 同步表结构", tableName);
            syncSingleTableStructure(tableName);

            if (config.isEnableFullSync()) {
                logger.info("新建表 {} 执行全量同步", tableName);
                com.tddq.sync.sync.full.FullSyncService fullSyncService =
                        new com.tddq.sync.sync.full.FullSyncService();
                fullSyncService.syncTable(tableName);
            }

            if (config.isEnableIncrementalSync()) {
                logger.info("为新建表 {} 注册增量同步服务", tableName);
                startIncrementalForTable(tableName);
            } else {
                logger.info("未启用增量同步，新建表 {} 暂不注册增量监听", tableName);
            }

            logger.info("新建表 {} 处理完成", tableName);
        } catch (Exception e) {
            logger.error("处理新建表 {} 失败", tableName, e);
        }
    }

    private void startIncrementalForTable(String tableName) throws Exception {
        CanalMessageDispatcher dispatcher = dispatcherSupplier != null ? dispatcherSupplier.get() : null;
        if (dispatcher == null) {
            logger.warn("消息分发器未启动，无法为表 {} 注册增量同步服务", tableName);
            return;
        }

        String key = tableName.toLowerCase();
        if (!incrementalTableSet.add(key)) {
            logger.info("表 {} 的增量同步服务已存在，跳过", tableName);
            return;
        }

        IncrementalSyncService service = new IncrementalSyncService(tableName);
        incrementalServices.add(service);
        service.start();
        dispatcher.registerService(tableName, service);
        logger.info("表 {} 增量同步服务已注册并启动", tableName);
    }

    private void syncSingleTableStructure(String table) throws Exception {
        try (Connection mysqlConn = ConnectionManager.getMysqlConnection();
             Connection damengConn = ConnectionManager.getDamengConnection()) {
            ddlStrategy.syncTableStructure(mysqlConn, damengConn, table);
        }
    }

    private String extractCreatedTableName(String sql) {
        String normalizedSql = sql.replace("`", "").replace("\"", "");
        Matcher matcher = CREATE_TABLE_PATTERN.matcher(normalizedSql);
        if (matcher.find()) {
            return matcher.group(2);
        }
        return null;
    }
}


