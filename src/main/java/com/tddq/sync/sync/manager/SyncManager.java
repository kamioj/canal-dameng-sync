package com.tddq.sync.sync.manager;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.config.TableDependencyXmlParser;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.ddl.strategy.DdlStrategy;
import com.tddq.sync.ddl.strategy.DefaultDdlStrategy;
import com.tddq.sync.sync.execution.TableSyncExecutionStrategy;
import com.tddq.sync.sync.execution.TableSyncExecutionStrategyFactory;
import com.tddq.sync.sync.full.FullSyncService;
import com.tddq.sync.sync.incremental.CanalMessageDispatcher;
import com.tddq.sync.sync.incremental.IncrementalSyncService;
import com.tddq.sync.sync.incremental.dlq.DlqWriter;
import com.tddq.sync.util.TableDependencyResolver;
import com.tddq.sync.util.TableTopology;
import com.tddq.sync.util.TableTopologyBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * 同步管理器
 * 支持表并行同步，单表顺序同步
 * 使用共享 Canal connector 模式，避免消息丢失
 */
public class SyncManager {
    private static final Logger logger = LoggerFactory.getLogger(SyncManager.class);
    private final SyncConfig config;
    private final ExecutorService tableExecutor;
    private final List<IncrementalSyncService> incrementalServices;
    private final Set<String> incrementalTableSet;
    private final DdlStrategy ddlStrategy;
    private final NewTableHandler newTableHandler;
    private CanalMessageDispatcher messageDispatcher;
    private volatile boolean running = false;
    private volatile List<String> currentTableOrder = new ArrayList<>();
    private volatile TableDependencyXmlParser.TableConfigResult currentTableConfig;

    public SyncManager() {
        this.config = SyncConfig.getInstance();
        this.incrementalServices = new CopyOnWriteArrayList<>();
        this.incrementalTableSet = ConcurrentHashMap.newKeySet();
        this.ddlStrategy = new DefaultDdlStrategy();
        
        // 创建线程池，支持并行同步多个表
        int parallelTables = config.getParallelTables();
        this.tableExecutor = new ThreadPoolExecutor(
                parallelTables,
                parallelTables,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                new ThreadFactory() {
                    private final AtomicInteger threadNumber = new AtomicInteger(1);
                    @Override
                    public Thread newThread(Runnable r) {
                        Thread t = new Thread(r, "SyncTable-" + threadNumber.getAndIncrement());
                        t.setDaemon(false);
                        return t;
                    }
                }
        );

        // 新建表 DDL 事件处理由独立的 NewTableHandler 负责
        this.newTableHandler = new NewTableHandler(
                this.config,
                this.tableExecutor,
                this.incrementalServices,
                this.incrementalTableSet,
                this.ddlStrategy,
                () -> this.messageDispatcher
        );
    }

    /**
     * 启动同步
     */
    public void start() {
        if (running) {
            logger.warn("同步管理器已在运行");
            return;
        }

        running = true;
        logger.info("启动同步管理器，并行表数: {}", config.getParallelTables());

        try {
            // 获取需要同步的表列表
            List<String> tables = getTablesToSync();
            logger.info("原始表列表: {}", tables);
            
            // 加载 XML 配置与拓扑图
            TableDependencyXmlParser.TableConfigResult tableConfig = loadTableConfig();
            TableTopology topology = buildTopology(tables, tableConfig);
            logger.info("拓扑图构建完成，共 {} 个节点，{} 个根节点", 
                topology.getAllNodes().size(), topology.getRootNodes().size());
            
            // 提取表名列表用于跟踪
            List<String> tableNames = deriveTableOrder(tables, topology);
            this.currentTableOrder = tableNames;
            this.currentTableConfig = tableConfig;
            
            logger.info("需要同步的表: {}", tableNames);
            newTableHandler.trackKnownTables(tableNames);
            boolean enableFullSync = config.isEnableFullSync();
            boolean enableIncrementalSync = config.isEnableIncrementalSync();
            boolean enableStructureSync = config.isSyncTableStructure();

            if (!enableFullSync && !enableIncrementalSync && !enableStructureSync) {
                logger.warn("未启用任何同步操作，请检查配置");
                running = false;
                cleanupAfterOneShotRun();
                return;
            }

            if (enableStructureSync) {
                syncTableStructures(tableNames);
            }

            SyncModeStrategy strategy = SyncModeStrategyFactory.create(config, this);
            boolean incrementalStarted = strategy.execute(topology);

            if (!incrementalStarted) {
                running = false;
                cleanupAfterOneShotRun();
                logger.info("本次执行未启用增量同步，所有任务已完成");
            }

        } catch (Exception e) {
            cleanupAfterOneShotRun();
            logger.error("启动同步失败", e);
            throw new RuntimeException(e);
        }
    }

    /**
     * 停止同步
     */
    public void stop() {
        if (!running) {
            return;
        }

        running = false;
        logger.info("停止同步管理器");

        // 停止消息分发器
        if (messageDispatcher != null) {
            try {
                messageDispatcher.removeDdlEventListener(newTableHandler);
                messageDispatcher.stop();
            } catch (Exception e) {
                logger.error("停止消息分发器失败", e);
            }
        }

        // 停止所有增量同步服务
        for (IncrementalSyncService service : incrementalServices) {
            try {
                service.stop();
            } catch (Exception e) {
                logger.error("停止增量同步服务失败", e);
            }
        }
        incrementalServices.clear();
        incrementalTableSet.clear();
        newTableHandler.reset();

        // 关闭线程池
        tableExecutor.shutdown();
        try {
            if (!tableExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                tableExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            tableExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // 关闭数据库连接
    }

    /**
     * 获取需要同步的表列表
     */
    private void cleanupAfterOneShotRun() {
        if (messageDispatcher != null) {
            try {
                messageDispatcher.removeDdlEventListener(newTableHandler);
                messageDispatcher.stop();
            } catch (Exception e) {
                logger.warn("cleanup dispatcher failed", e);
            }
            messageDispatcher = null;
        }

        for (IncrementalSyncService service : incrementalServices) {
            try {
                service.stop();
            } catch (Exception e) {
                logger.warn("cleanup incremental service failed", e);
            }
        }
        incrementalServices.clear();
        incrementalTableSet.clear();
        newTableHandler.reset();

        if (!tableExecutor.isShutdown()) {
            tableExecutor.shutdown();
            try {
                if (!tableExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                    tableExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                tableExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

    }

    private List<String> getTablesToSync() throws Exception {
        List<String> tables = new ArrayList<>();
        String configTables = config.getTables();
        
        if (configTables != null && !configTables.trim().isEmpty()) {
            // 使用配置的表列表
            String[] tableArray = configTables.split(",");
            for (String table : tableArray) {
                String trimmed = table.trim();
                if (!trimmed.isEmpty()) {
                    tables.add(trimmed);
                }
            }
        } else {
            // 获取所有表
            try (Connection conn = ConnectionManager.getMysqlConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SHOW TABLES")) {
                while (rs.next()) {
                    tables.add(rs.getString(1));
                }
            }
        }

        return tables;
    }

    /**
     * 执行全量同步并启动增量同步（基于拓扑图的层级并行模式）
     */
    void executeFullSyncWithIncremental(TableTopology topology) {
        logger.info("开始全量同步（分阶段模式），表数量: {}", topology.getAllNodes().size());
        logger.info("每个表完成全量同步后将通过分阶段流程注册增量同步");
        
        Supplier<CanalMessageDispatcher> dispatcherSupplier = () -> {
            synchronized (SyncManager.this) {
                if (messageDispatcher == null) {
                    CanalMessageDispatcher dispatcher = new CanalMessageDispatcher();
                    dispatcher.addDdlEventListener(newTableHandler);
                    messageDispatcher = dispatcher;
                }
                return messageDispatcher;
            }
        };

        // 创建执行上下文
        FullSyncService fullSyncService = new FullSyncService();
        TableSyncExecutionStrategy.SyncContext context = new TableSyncExecutionStrategy.SyncContext(
            fullSyncService,
            tableExecutor,
            null,
            incrementalServices,
            incrementalTableSet,
            newTableHandler,
            true,
            currentTableOrder,
            currentTableConfig,
            config,
            dispatcherSupplier
        );
        
        // 根据 execution.mode 选择执行策略
        TableSyncExecutionStrategy strategy = TableSyncExecutionStrategyFactory.createDefaultStrategy();
        strategy.execute(topology, context);
    }

    /**
     * 仅执行全量同步，不启动增量同步（基于拓扑图的层级并行模式）
     */
    void executeFullSyncOnly(TableTopology topology) {
        logger.info("开始全量同步（仅全量模式，分阶段），表数量: {}", topology.getAllNodes().size());

        // 创建执行上下文（不启用增量同步）
        FullSyncService fullSyncService = new FullSyncService();
        TableSyncExecutionStrategy.SyncContext context = new TableSyncExecutionStrategy.SyncContext(
            fullSyncService,
            tableExecutor,
            null,
            incrementalServices,
            incrementalTableSet,
            newTableHandler,
            false,
            currentTableOrder,
            currentTableConfig,
            config,
            null
        );
        
        // 根据 execution.mode 选择执行策略
        TableSyncExecutionStrategy strategy = TableSyncExecutionStrategyFactory.createDefaultStrategy();
        strategy.execute(topology, context);
    }

    /**
     * 启动增量同步
     */
    void startIncrementalSync(List<String> tables) {
        logger.info("启动增量同步，表数量: {}", tables.size());
        logger.info("正在监听的表列表: {}", tables);

        // 创建共享的消息分发器
        messageDispatcher = new CanalMessageDispatcher();
        messageDispatcher.addDdlEventListener(newTableHandler);

        // 创建并注册所有表的增量同步服务
        for (String table : tables) {
            IncrementalSyncService service = new IncrementalSyncService(table);
            incrementalServices.add(service);
            service.start();
            messageDispatcher.registerService(table, service);
            incrementalTableSet.add(table.toLowerCase());
        }

        // 启动消息分发器
        logger.info("启动消息分发器");
        messageDispatcher.start();

        logger.info("增量同步服务已全部启动，共 {} 个表正在监听", tables.size());
    }

    /**
     * 根据配置同步表结构
     */
    private void syncTableStructures(List<String> tables) {
        if (!config.isSyncTableStructure()) {
            logger.info("未启用表结构同步，跳过结构初始化");
            return;
        }

        logger.info("启用表结构同步，将为 {} 个表执行结构同步", tables.size());

        for (String table : tables) {
            try {
                // 结构同步由 DdlStrategy 执行，保持与 NewTableHandler 一致的实现方式
                try (Connection mysqlConn = ConnectionManager.getMysqlConnection();
                     Connection damengConn = ConnectionManager.getDamengConnection()) {
                    ddlStrategy.syncTableStructure(mysqlConn, damengConn, table);
                }
                logger.info("表 {} 结构同步完成", table);
            } catch (Exception e) {
                logger.error("表 {} 结构同步失败，将继续启动增量同步", table, e);
            }
        }
    }

    private List<String> deriveTableOrder(List<String> requestedTables, TableTopology topology) {
        java.util.LinkedHashSet<String> ordered = new java.util.LinkedHashSet<>();
        if (requestedTables != null) {
            for (String table : requestedTables) {
                if (table != null && !table.trim().isEmpty()) {
                    ordered.add(table.trim());
                }
            }
        }
        for (com.tddq.sync.util.TableNode node : topology.getAllNodes()) {
            if (node != null && node.getTableName() != null) {
                ordered.add(node.getTableName());
            }
        }
        return new ArrayList<>(ordered);
    }

    private TableDependencyXmlParser.TableConfigResult loadTableConfig() {
        String xmlConfigPath = config.getTableDependenciesXmlPath();
        if (xmlConfigPath == null || xmlConfigPath.trim().isEmpty()) {
            xmlConfigPath = "table-dependencies.xml";
        }

        try {
            return TableDependencyXmlParser.loadFromXml(xmlConfigPath);
        } catch (Exception ex) {
            logger.warn("加载表依赖 XML 配置失败: {}", xmlConfigPath, ex);
            return null;
        }
    }

    /**
     * 构建表拓扑图
     */
    private TableTopology buildTopology(List<String> tables, TableDependencyXmlParser.TableConfigResult tableConfig) {
        TableTopologyBuilder builder = new TableTopologyBuilder()
                .withTables(tables);
        
        TableDependencyResolver dependencyResolver = config.getTableDependencyResolver();
        if (dependencyResolver != null) {
            builder.withDependencyResolver(dependencyResolver);
        }
        if (tableConfig != null) {
            builder.withConfig(tableConfig);
        }
        
        try {
            return builder.build();
        } catch (IllegalStateException e) {
            logger.error("拓扑图构建失败: {}", e.getMessage(), e);
            throw new RuntimeException("表依赖关系配置错误，请检查配置", e);
        }
    }


    /**
     * 获取当前需要同步的完整表列表（供 IncrementalOnlyStrategy 使用）
     */
    List<String> getCurrentTableOrder() {
        return currentTableOrder;
    }

    public void awaitTermination() throws InterruptedException {
        while (running) {
            Thread.sleep(1000);
        }
    }

}
