package com.tddq.sync.config;

import com.tddq.sync.util.TableDependencyResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * 同步配置类
 */
public class SyncConfig {
    private static final Logger logger = LoggerFactory.getLogger(SyncConfig.class);
    private String canalHost;
    private int canalPort;
    private String canalDestination;
    private String canalUsername;
    private String canalPassword;
    private int canalBatchSize;
    private String canalSubscribe;

    private String mysqlHost;
    private int mysqlPort;
    private String mysqlDatabase;
    private String mysqlUsername;
    private String mysqlPassword;
    private int mysqlInitialSize;
    private int mysqlMaxActive;

    private String damengHost;
    private int damengPort;
    private String damengDatabase;
    private String damengUsername;
    private String damengPassword;
    private int damengInitialSize;
    private int damengMaxActive;

    private int parallelTables;
    private int batchSize;
    private String checkpointDir;
    private boolean enableFullSync;
    private boolean enableIncrementalSync;
    private boolean syncTableStructure;
    private String tables;

    // Canal 增强配置
    private int canalTimeout;
    private int canalRetryMax;
    private long canalRetryDelay;
    private int canalCheckpointInterval;
    private int canalBatchProcessSize;
    private boolean canalRollbackOnConnect;
    private boolean canalEnabled;
    
    // 外键约束错误重试配置
    private int fkRetryMax;
    private long fkRetryDelay;
    private int fkRetryQueueMax;
    private int fkRetryMaxCycles;
    
    // 唯一约束错误重试配置
    private int uniqueRetryMax;
    private long uniqueRetryDelay;
    private int uniqueRetryQueueMax;
    
    // 全量同步配置
    private boolean fullSyncDisableForeignKeys;
    private boolean fullSyncClearTable;
    private boolean fullSyncStreamingEnabled;
    private String defaultOwner;
    private String topologySource;
    private String topologyFkValidationMode;
    private String xmlDbConsistencyMode;
    private final Set<String> consistencyExceptionRules = new LinkedHashSet<>();
    private String externalFkMode;
    private String externalParentFkMode;
    private String cycleConstraintMode;
    private int reportRetentionCount;
    private final Set<String> topologyIgnoreRules = new LinkedHashSet<>();
    private final Set<String> topologyIgnoreTables = new LinkedHashSet<>();
    private int scopeBatchSize;
    private final Set<String> ownerAllowlist = new LinkedHashSet<>();
    private final Map<String, String> fullSyncOrderedSingleInsertRules = new HashMap<>();
    private final Map<String, String> fullSyncStrategies = new HashMap<>(); // 表名 -> 同步策略 (ALL 或 SINGLE)
    private String fullSyncExecutionMode; // legacy | two_phase_no_fk
    private boolean fullSyncPrecheckStrict;
    private String tableDependenciesXmlPath;

    // 表依赖关系配置
    private TableDependencyResolver tableDependencyResolver;

    // 达梦表名大写转换
    private boolean damengTableUppercase;
    
    // 增量与重放增强配置
    private boolean retryDelayQueueEnabled;
    private boolean dmlBatchEnabled;
    private boolean poolQuotaDynamicEnabled;
    private int poolQuotaMysqlSourceRead;
    private boolean poolQuotaMysqlDynamicEnabled;
    private boolean dlqEnabled;
    private int dlqFsyncRecords;
    private long dlqFsyncIntervalMs;
    private int dlqRotateMaxMb;
    private int dlqRetentionDays;
    private boolean dlqReplaySchemaCheckEnabled;
    private String dlqReplaySchemaMismatchAction;
    private int dlqReplaySchemaMismatchRebuildThreshold;
    private int dlqReplaySchemaMismatchRebuildWindowMinutes;
    private final Map<String, String> effectiveConfigValues = new LinkedHashMap<>();
    private final Map<String, String> effectiveConfigSources = new LinkedHashMap<>();

    private static SyncConfig instance;

    private SyncConfig() {
        loadConfig();
    }

    public static SyncConfig getInstance() {
        if (instance == null) {
            synchronized (SyncConfig.class) {
                if (instance == null) {
                    instance = new SyncConfig();
                }
            }
        }
        return instance;
    }

    private void loadConfig() {
        Properties props = new Properties();
        effectiveConfigValues.clear();
        effectiveConfigSources.clear();
        try (ConfigResourceLoader.ConfigResource resource =
                     ConfigResourceLoader.load("application.properties", getClass().getClassLoader())) {
            if (resource != null) {
                props.load(resource.getInputStream());
                logger.info("加载配置文件 application.properties 来源: {}", resource.getDescription());
            } else {
                logger.warn("未找到 application.properties，将使用环境变量与默认值");
            }

            // Canal 配置
            canalHost = getStringConfig(props, "127.0.0.1", "canal.host");
            canalPort = getIntConfig(props, 11111, "canal.port");
            canalDestination = getStringConfig(props, "example", "canal.destination");
            canalUsername = getStringConfig(props, "", "canal.username");
            canalPassword = getStringConfig(props, "", "canal.password");
            canalBatchSize = getIntConfig(props, 1000, "canal.batch");
            canalSubscribe = getStringConfig(props, ".*\\..*", "canal.subscribe");

            // MySQL 配置
            mysqlHost = getStringConfig(props, "127.0.0.1", "mysql.host");
            mysqlPort = getIntConfig(props, 3306, "mysql.port");
            mysqlDatabase = getStringConfig(props, "test", "mysql.db", "mysql.database");
            mysqlUsername = getStringConfig(props, "root", "mysql.username");
            mysqlPassword = getStringConfig(props, "root", "mysql.password");
            mysqlInitialSize = getIntConfig(props, 5, "mysql.pool.init", "mysql.initialSize");
            mysqlMaxActive = getIntConfig(props, 20, "mysql.pool.max", "mysql.maxActive");

            // 达梦数据库配置
            damengHost = getStringConfig(props, "127.0.0.1", "dameng.host");
            damengPort = getIntConfig(props, 5236, "dameng.port");
            damengDatabase = getStringConfig(props, "DAMENG", "dameng.db", "dameng.database");
            damengUsername = getStringConfig(props, "SYSDBA", "dameng.username");
            damengPassword = getStringConfig(props, "SYSDBA", "dameng.password");
            damengInitialSize = getIntConfig(props, 5, "dameng.pool.init", "dameng.initialSize");
            damengMaxActive = getIntConfig(props, 20, "dameng.pool.max", "dameng.maxActive");

            // 同步配置
            parallelTables = getIntConfig(props, 5, "sync.threads", "sync.parallelTables");
            batchSize = getIntConfig(props, 1000, "sync.batch", "sync.batchSize");
            checkpointDir = getStringConfig(props, "./checkpoint", "sync.checkpoint", "sync.checkpoint.dir");
            enableFullSync = getBooleanConfig(props, true, "sync.full.enabled", "sync.enableFullSync");
            enableIncrementalSync = getBooleanConfig(props, true, "sync.incremental.enabled", "sync.enableIncrementalSync");
            syncTableStructure = getBooleanConfig(props, true, "sync.ddl", "sync.syncTableStructure");
            tables = getStringConfig(props, "", "sync.tables");

            // Canal 增强配置
            canalEnabled = getBooleanConfig(props, true, "canal.enabled");
            canalTimeout = getIntConfig(props, 3000, "canal.timeout");
            canalRetryMax = getIntConfig(props, 10, "canal.retry.max");
            canalRetryDelay = getLongConfig(props, 1000L, "canal.retry.delay");
            canalCheckpointInterval = getIntConfig(props, 100, "canal.checkpoint.interval");
            canalBatchProcessSize = getIntConfig(props, 50, "canal.batch.process.size");
            canalRollbackOnConnect = getBooleanConfig(props, true, "canal.rollback.on.connect");
            
            // 外键约束错误重试配置
            fkRetryMax = getIntConfig(props, 3, "fk.retry.max");
            fkRetryDelay = getLongConfig(props, 3000L, "fk.retry.delay");
            fkRetryQueueMax = getIntConfig(props, 1000, "fk.retry.queue.max");
            fkRetryMaxCycles = getIntConfig(props, 3, "fk.retry.max.cycles");
            
            // 唯一约束错误重试配置
            uniqueRetryMax = getIntConfig(props, 3, "unique.retry.max");
            uniqueRetryDelay = getLongConfig(props, 3000L, "unique.retry.delay");
            uniqueRetryQueueMax = getIntConfig(props, 1000, "unique.retry.queue.max");
            
            // 全量同步配置
            fullSyncDisableForeignKeys = getBooleanConfig(props, false, "sync.full.disableForeignKeys");
            fullSyncClearTable = getBooleanConfig(props, true, "sync.full.clear.table");
            fullSyncStreamingEnabled = getBooleanConfig(props, true, "sync.full.streaming.enabled");
            defaultOwner = normalizeOwner(getStringConfig(props, damengUsername,
                    "full.sync.default-owner"));
            if (defaultOwner.isEmpty()) {
                defaultOwner = normalizeOwner(damengUsername);
                recordEffectiveConfig(defaultOwner, "fallback:dameng.username", "full.sync.default-owner");
            }
            topologySource = normalizeMode(getStringConfig(props, "union",
                    "full.sync.topology.source"));
            topologyFkValidationMode = normalizeMode(getStringConfig(props, "enabled_only",
                    "full.sync.topology.fk.validation-mode"));
            xmlDbConsistencyMode = normalizeMode(getStringConfig(props, "warn",
                    "full.sync.precheck.xml-db-consistency"));
            consistencyExceptionRules.clear();
            consistencyExceptionRules.addAll(parseTokenSet(getStringConfig(props, "",
                    "full.sync.precheck.consistency-exceptions")));
            externalFkMode = normalizeMode(getStringConfig(props, "strict_non_cascade",
                    "full.sync.precheck.external-fk"));
            externalParentFkMode = normalizeMode(getStringConfig(props, "warn",
                    "full.sync.precheck.external-parent-fk"));
            cycleConstraintMode = normalizeMode(getStringConfig(props, "auto",
                    "full.sync.cycle.constraint.mode"));
            reportRetentionCount = getIntConfig(props, 10, "full.sync.report.retention.count");
            topologyIgnoreRules.clear();
            topologyIgnoreRules.addAll(parseTokenSet(getStringConfig(props, "",
                    "full.sync.topology.ignore-rules")));
            topologyIgnoreTables.clear();
            topologyIgnoreTables.addAll(parseTokenSet(getStringConfig(props, "",
                    "full.sync.topology.ignore-tables")));
            scopeBatchSize = getIntConfig(props, 300, "full.sync.precheck.scope-batch-size");
            ownerAllowlist.clear();
            Set<String> parsedAllowlist = parseTokenSet(getStringConfig(props, "",
                    "full.sync.owner-allowlist"));
            if (parsedAllowlist.isEmpty()) {
                ownerAllowlist.add(defaultOwner);
            } else {
                for (String o : parsedAllowlist) {
                    ownerAllowlist.add(normalizeOwner(o));
                }
                ownerAllowlist.remove("");
                if (ownerAllowlist.isEmpty()) {
                    ownerAllowlist.add(defaultOwner);
                }
            }

            // 两阶段全量执行模式
            fullSyncExecutionMode = getStringConfig(props, "two_phase_no_fk", "sync.full.execution.mode").trim();
            fullSyncPrecheckStrict = getBooleanConfig(props, true, "sync.full.precheck.strict");
            if ("two_phase_no_fk".equals(fullSyncExecutionMode) && fullSyncDisableForeignKeys) {
                logger.info("execution.mode=two_phase_no_fk，强制忽略 sync.full.disableForeignKeys=true");
                fullSyncDisableForeignKeys = false;
                recordEffectiveConfig(String.valueOf(fullSyncDisableForeignKeys),
                        "forced:sync.full.execution.mode=two_phase_no_fk", "sync.full.disableForeignKeys");
            }

            // 达梦表名大写转换（默认开启）
            damengTableUppercase = getBooleanConfig(props, true, "dameng.table.uppercase");

            // 增量与重放增强配置
            retryDelayQueueEnabled = getBooleanConfig(props, true, "sync.retry.delay.queue.enabled");
            dmlBatchEnabled = getBooleanConfig(props, true, "sync.dml.batch.enabled");
            poolQuotaDynamicEnabled = getBooleanConfig(props, true, "sync.pool.quota.dynamic.enabled");
            poolQuotaMysqlSourceRead = getIntConfig(props, 2, "sync.pool.quota.mysql.source.read");
            poolQuotaMysqlDynamicEnabled = getBooleanConfig(props, true, "sync.pool.quota.mysql.dynamic.enabled");
            dlqEnabled = getBooleanConfig(props, true, "sync.dlq.enabled");
            dlqFsyncRecords = getIntConfig(props, 100, "sync.dlq.fsync.records");
            dlqFsyncIntervalMs = getLongConfig(props, 1000L, "sync.dlq.fsync.interval.ms");
            dlqRotateMaxMb = getIntConfig(props, 256, "sync.dlq.rotate.max.mb");
            dlqRetentionDays = getIntConfig(props, 14, "sync.dlq.retention.days");
            dlqReplaySchemaCheckEnabled = getBooleanConfig(props, true, "sync.dlq.replay.schema.check.enabled");
            dlqReplaySchemaMismatchAction = getStringConfig(props, "manual", "sync.dlq.replay.schema.mismatch.action");
            dlqReplaySchemaMismatchRebuildThreshold = getIntConfig(props, 10,
                    "sync.dlq.replay.schema.mismatch.rebuild.threshold");
            dlqReplaySchemaMismatchRebuildWindowMinutes = getIntConfig(props, 10,
                    "sync.dlq.replay.schema.mismatch.rebuild.window.minutes");
            
            // 表依赖关系、排序字段和同步策略配置（从XML加载）
            String xmlConfigPath = getStringConfig(props, "table-dependencies.xml", "sync.table.dependencies.xml");
            tableDependenciesXmlPath = xmlConfigPath;
            TableDependencyXmlParser.TableConfigResult tableConfig =
                    TableDependencyXmlParser.loadFromXml(xmlConfigPath);
            tableDependencyResolver = tableConfig.getDependencyResolver();
            
            // 从XML加载排序字段配置
            fullSyncOrderedSingleInsertRules.clear();
            fullSyncOrderedSingleInsertRules.putAll(tableConfig.getOrderByColumns());
            
            // 从XML加载同步策略配置
            fullSyncStrategies.clear();
            fullSyncStrategies.putAll(tableConfig.getSyncStrategies());
            
            // 向后兼容：如果 properties 中还有配置，也加载（XML优先）
            String legacyRules = getStringConfig(props, "", "sync.full.single.insert.rules");
            if (legacyRules != null && !legacyRules.trim().isEmpty()) {
                logger.warn("检测到已废弃的配置项 sync.full.single.insert.rules，建议迁移到XML配置文件: {}", xmlConfigPath);
                parseFullSyncOrderedSingleInsertRules(legacyRules);
            }
            
            logger.info("从XML配置文件加载表依赖关系、排序字段和同步策略: {} (依赖关系: {} 个表, 排序字段: {} 个表, 同步策略: {} 个表)", 
                    xmlConfigPath, 
                    tableConfig.getDependencyResolver().getDependencies().size(),
                    fullSyncOrderedSingleInsertRules.size(),
                    fullSyncStrategies.size());
            logEffectiveConfigSummary();

        } catch (IOException e) {
            throw new RuntimeException("加载配置文件失败", e);
        } catch (Exception e) {
            throw new RuntimeException("加载配置失败", e);
        }
    }

    private String getStringConfig(Properties props, String defaultValue, String... keys) {
        LookupResult result = lookupConfigValue(props, keys);
        if (result == null) {
            recordEffectiveConfig(defaultValue, "default", keys);
            return defaultValue;
        }
        recordEffectiveConfig(result.value, result.source, keys);
        return result.value;
    }

    private int getIntConfig(Properties props, int defaultValue, String... keys) {
        LookupResult result = lookupConfigValue(props, keys);
        if (result == null) {
            recordEffectiveConfig(String.valueOf(defaultValue), "default", keys);
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(result.value.trim());
            recordEffectiveConfig(String.valueOf(parsed), result.source, keys);
            return parsed;
        } catch (NumberFormatException e) {
            logger.warn("配置项 {} 的值 {} 不是有效整数，回退默认值 {}",
                    keys != null && keys.length > 0 ? keys[0] : "unknown", result.value, defaultValue);
            recordEffectiveConfig(String.valueOf(defaultValue), "default(invalid:" + result.source + ")", keys);
            return defaultValue;
        }
    }

    private long getLongConfig(Properties props, long defaultValue, String... keys) {
        LookupResult result = lookupConfigValue(props, keys);
        if (result == null) {
            recordEffectiveConfig(String.valueOf(defaultValue), "default", keys);
            return defaultValue;
        }
        try {
            long parsed = Long.parseLong(result.value.trim());
            recordEffectiveConfig(String.valueOf(parsed), result.source, keys);
            return parsed;
        } catch (NumberFormatException e) {
            logger.warn("配置项 {} 的值 {} 不是有效长整型，回退默认值 {}",
                    keys != null && keys.length > 0 ? keys[0] : "unknown", result.value, defaultValue);
            recordEffectiveConfig(String.valueOf(defaultValue), "default(invalid:" + result.source + ")", keys);
            return defaultValue;
        }
    }

    private boolean getBooleanConfig(Properties props, boolean defaultValue, String... keys) {
        LookupResult result = lookupConfigValue(props, keys);
        if (result == null) {
            recordEffectiveConfig(String.valueOf(defaultValue), "default", keys);
            return defaultValue;
        }
        String normalized = result.value.trim().toLowerCase();
        if ("true".equals(normalized) || "false".equals(normalized)) {
            boolean parsed = Boolean.parseBoolean(normalized);
            recordEffectiveConfig(String.valueOf(parsed), result.source, keys);
            return parsed;
        }
        logger.warn("配置项 {} 的值 {} 不是有效布尔值，回退默认值 {}",
                keys != null && keys.length > 0 ? keys[0] : "unknown", result.value, defaultValue);
        recordEffectiveConfig(String.valueOf(defaultValue), "default(invalid:" + result.source + ")", keys);
        return defaultValue;
    }

    private LookupResult lookupConfigValue(Properties props, String... keys) {
        if (keys == null || keys.length == 0) {
            return null;
        }
        for (String key : keys) {
            EnvLookupResult envValue = getEnvValue(key);
            if (envValue != null) {
                return new LookupResult(envValue.value, "env:" + envValue.name);
            }
        }
        for (String key : keys) {
            if (key == null || key.trim().isEmpty()) {
                continue;
            }
            String value = props.getProperty(key.trim());
            if (value != null) {
                return new LookupResult(value, "properties:" + key.trim());
            }
        }
        return null;
    }

    private EnvLookupResult getEnvValue(String key) {
        if (key == null || key.trim().isEmpty()) {
            return null;
        }
        String trimmed = key.trim();
        String direct = System.getenv(trimmed);
        if (direct != null) {
            return new EnvLookupResult(direct, trimmed);
        }
        String normalizedKey = trimmed.toUpperCase().replace('.', '_').replace('-', '_');
        String normalizedValue = System.getenv(normalizedKey);
        if (normalizedValue != null) {
            return new EnvLookupResult(normalizedValue, normalizedKey);
        }
        return null;
    }

    private void recordEffectiveConfig(String value, String source, String... keys) {
        String key = resolvePrimaryKey(keys);
        effectiveConfigValues.put(key, value);
        effectiveConfigSources.put(key, source);
    }

    private String resolvePrimaryKey(String... keys) {
        if (keys == null || keys.length == 0) {
            return "unknown";
        }
        for (String key : keys) {
            if (key != null && !key.trim().isEmpty()) {
                return key.trim();
            }
        }
        return "unknown";
    }

    private void logEffectiveConfigSummary() {
        logger.info("========== 生效配置快照开始 ==========");
        for (Map.Entry<String, String> entry : effectiveConfigValues.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            String source = effectiveConfigSources.get(key);
            logger.info("CONFIG {}={} [source={}]", key, value, source);
        }
        logger.info("========== 生效配置快照结束，共 {} 项 ==========", effectiveConfigValues.size());
    }

    private static final class LookupResult {
        private final String value;
        private final String source;

        private LookupResult(String value, String source) {
            this.value = value;
            this.source = source;
        }
    }

    private static final class EnvLookupResult {
        private final String value;
        private final String name;

        private EnvLookupResult(String value, String name) {
            this.value = value;
            this.name = name;
        }
    }

    private void parseFullSyncOrderedSingleInsertRules(String ruleConfig) {
        fullSyncOrderedSingleInsertRules.clear();
        if (ruleConfig == null || ruleConfig.trim().isEmpty()) {
            return;
        }
        String[] tableRules = ruleConfig.split(",");
        for (String rule : tableRules) {
            if (rule == null) {
                continue;
            }
            String trimmedRule = rule.trim();
            if (trimmedRule.isEmpty()) {
                continue;
            }
            String[] parts = trimmedRule.split(":");
            if (parts.length != 2) {
                continue;
            }
            String table = parts[0].trim().toLowerCase();
            String orderBy = parts[1].trim();
            if (!table.isEmpty() && !orderBy.isEmpty()) {
                fullSyncOrderedSingleInsertRules.put(table, orderBy);
            }
        }
    }

    private String normalizeMode(String value) {
        if (value == null) {
            return "";
        }
        return value.trim().toLowerCase();
    }

    private String normalizeOwner(String value) {
        if (value == null || value.trim().isEmpty()) {
            return "";
        }
        return value.trim().toLowerCase();
    }

    private Set<String> parseTokenSet(String raw) {
        Set<String> result = new LinkedHashSet<>();
        if (raw == null || raw.trim().isEmpty()) {
            return result;
        }
        String[] parts = raw.split(",");
        for (String part : parts) {
            if (part == null) {
                continue;
            }
            String token = part.trim().toLowerCase();
            if (!token.isEmpty()) {
                result.add(token);
            }
        }
        return result;
    }
    

    // Getters
    public String getCanalHost() { return canalHost; }
    public int getCanalPort() { return canalPort; }
    public String getCanalDestination() { return canalDestination; }
    public String getCanalUsername() { return canalUsername; }
    public String getCanalPassword() { return canalPassword; }
    public int getCanalBatchSize() { return canalBatchSize; }
    public String getCanalSubscribe() { return canalSubscribe; }

    public String getMysqlHost() { return mysqlHost; }
    public int getMysqlPort() { return mysqlPort; }
    public String getMysqlDatabase() { return mysqlDatabase; }
    public String getMysqlUsername() { return mysqlUsername; }
    public String getMysqlPassword() { return mysqlPassword; }
    public int getMysqlInitialSize() { return mysqlInitialSize; }
    public int getMysqlMaxActive() { return mysqlMaxActive; }

    public String getDamengHost() { return damengHost; }
    public int getDamengPort() { return damengPort; }
    public String getDamengDatabase() { return damengDatabase; }
    public String getDamengUsername() { return damengUsername; }
    public String getDamengPassword() { return damengPassword; }
    public int getDamengInitialSize() { return damengInitialSize; }
    public int getDamengMaxActive() { return damengMaxActive; }

    public int getParallelTables() { return parallelTables; }
    public int getBatchSize() { return batchSize; }
    public String getCheckpointDir() { return checkpointDir; }
    public boolean isEnableFullSync() { return enableFullSync; }
    public boolean isEnableIncrementalSync() { return enableIncrementalSync; }
    public boolean isSyncTableStructure() { return syncTableStructure; }
    public String getTables() { return tables; }

    // Canal 增强配置 Getters
    public int getCanalTimeout() { return canalTimeout; }
    public int getCanalRetryMax() { return canalRetryMax; }
    public long getCanalRetryDelay() { return canalRetryDelay; }
    public int getCanalCheckpointInterval() { return canalCheckpointInterval; }
    public int getCanalBatchProcessSize() { return canalBatchProcessSize; }
    public boolean isCanalRollbackOnConnect() { return canalRollbackOnConnect; }
    public boolean isCanalEnabled() { return canalEnabled; }
    
    // 外键约束错误重试配置 Getters
    public int getFkRetryMax() { return fkRetryMax; }
    public long getFkRetryDelay() { return fkRetryDelay; }
    public int getFkRetryQueueMax() { return fkRetryQueueMax; }
    public int getFkRetryMaxCycles() { return fkRetryMaxCycles; }
    
    // 唯一约束错误重试配置 Getters
    public int getUniqueRetryMax() { return uniqueRetryMax; }
    public long getUniqueRetryDelay() { return uniqueRetryDelay; }
    public int getUniqueRetryQueueMax() { return uniqueRetryQueueMax; }
    
    // 全量同步配置 Getters
    public boolean isFullSyncDisableForeignKeys() { return fullSyncDisableForeignKeys; }
    public boolean isFullSyncClearTable() { return fullSyncClearTable; }
    public boolean isFullSyncStreamingEnabled() { return fullSyncStreamingEnabled; }
    public Map<String, String> getFullSyncOrderedSingleInsertRules() {
        return Collections.unmodifiableMap(fullSyncOrderedSingleInsertRules);
    }
    public String getFullSyncOrderByColumn(String tableName) {
        if (tableName == null) {
            return null;
        }
        return fullSyncOrderedSingleInsertRules.get(tableName.toLowerCase());
    }
    
    public Map<String, String> getFullSyncStrategies() {
        return Collections.unmodifiableMap(fullSyncStrategies);
    }
    
    public String getFullSyncStrategy(String tableName) {
        if (tableName == null) {
            return null;
        }
        return fullSyncStrategies.get(tableName.toLowerCase());
    }
    
    // 表依赖关系配置 Getter
    public TableDependencyResolver getTableDependencyResolver() {
        return tableDependencyResolver;
    }

    // 达梦表名大写转换 Getter
    public boolean isDamengTableUppercase() { return damengTableUppercase; }

    // 增量与重放增强配置 Getter
    public boolean isRetryDelayQueueEnabled() { return retryDelayQueueEnabled; }
    public boolean isDmlBatchEnabled() { return dmlBatchEnabled; }
    public boolean isPoolQuotaDynamicEnabled() { return poolQuotaDynamicEnabled; }
    public int getPoolQuotaMysqlSourceRead() { return poolQuotaMysqlSourceRead; }
    public boolean isPoolQuotaMysqlDynamicEnabled() { return poolQuotaMysqlDynamicEnabled; }
    public boolean isDlqEnabled() { return dlqEnabled; }
    public int getDlqFsyncRecords() { return dlqFsyncRecords; }
    public long getDlqFsyncIntervalMs() { return dlqFsyncIntervalMs; }
    public int getDlqRotateMaxMb() { return dlqRotateMaxMb; }
    public int getDlqRetentionDays() { return dlqRetentionDays; }
    public boolean isDlqReplaySchemaCheckEnabled() { return dlqReplaySchemaCheckEnabled; }
    public String getDlqReplaySchemaMismatchAction() { return dlqReplaySchemaMismatchAction; }
    public int getDlqReplaySchemaMismatchRebuildThreshold() { return dlqReplaySchemaMismatchRebuildThreshold; }
    public int getDlqReplaySchemaMismatchRebuildWindowMinutes() { return dlqReplaySchemaMismatchRebuildWindowMinutes; }
    public String getDefaultOwner() { return defaultOwner; }
    public String getTopologySource() { return topologySource; }
    public String getTopologyFkValidationMode() { return topologyFkValidationMode; }
    public String getXmlDbConsistencyMode() { return xmlDbConsistencyMode; }
    public Set<String> getConsistencyExceptionRules() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(consistencyExceptionRules));
    }
    public String getExternalFkMode() { return externalFkMode; }
    public String getExternalParentFkMode() { return externalParentFkMode; }
    public String getCycleConstraintMode() { return cycleConstraintMode; }
    public int getReportRetentionCount() { return reportRetentionCount; }
    public Set<String> getTopologyIgnoreRules() {
        Set<String> merged = new LinkedHashSet<>(topologyIgnoreRules);
        merged.addAll(topologyIgnoreTables);
        return Collections.unmodifiableSet(merged);
    }
    public int getScopeBatchSize() { return scopeBatchSize; }
    public Set<String> getOwnerAllowlist() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(ownerAllowlist));
    }

    // 两阶段全量配置 Getter
    public String getFullSyncExecutionMode() { return fullSyncExecutionMode; }
    public boolean isFullSyncPrecheckStrict() { return fullSyncPrecheckStrict; }
    public boolean isTwoPhaseNoFkMode() { return "two_phase_no_fk".equals(fullSyncExecutionMode); }
    public String getTableDependenciesXmlPath() { return tableDependenciesXmlPath; }
}
