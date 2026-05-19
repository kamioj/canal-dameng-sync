package com.tddq.sync.handler.basic;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.dameng.DamengIdentifier;
import com.tddq.sync.ddl.executor.DamengDdlExecutor;
import com.tddq.sync.ddl.executor.DdlExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 抽象数据处理器基类
 * 提供通用功能
 */
public abstract class AbstractDataHandler implements DataChangeHandler {
    protected final Logger logger = LoggerFactory.getLogger(getClass());
    protected final SyncConfig config;
    protected final DdlExecutor ddlExecutor;

    // 已警告过的 "表名|列名" 集合，避免重复 WARN 日志刷屏
    private static final Set<String> warnedColumns = ConcurrentHashMap.newKeySet();
    
    public AbstractDataHandler() {
        this.config = SyncConfig.getInstance();
        this.ddlExecutor = new DamengDdlExecutor();
    }
    
    /**
     * 检查表是否存在，如果不存在且未开启表结构同步，返回false
     */
    protected boolean checkTableExists(HandlerContext context) throws Exception {
        if (!config.isSyncTableStructure() && !ddlExecutor.tableExists(context.getConnection(), context.getTableName())) {
            logger.debug("表 {} 在目标库中不存在，且未开启表结构同步，忽略操作", context.getTableName());
            return false;
        }
        return true;
    }
    
    /**
     * 转换值类型（从Canal Column对象）
     * 正确处理null值：使用getIsNull()方法判断，而不是依赖getValue()的返回值
     */
    protected Object convertValue(CanalEntry.Column column) {
        // Canal的Column对象在值为null时，getValue()可能返回空字符串""
        // 应该使用getIsNull()方法来判断是否为null
        if (column.getIsNull()) {
            return null;
        }
        String value = column.getValue();
        // 额外检查：如果值为"null"字符串，也视为null
        if (value == null || "null".equalsIgnoreCase(value)) {
            return null;
        }
        return value;
    }
    
    /**
     * 转换值类型（从字符串值，用于兼容旧代码）
     * @deprecated 建议使用 convertValue(CanalEntry.Column) 方法
     */
    @Deprecated
    protected Object convertValue(String value) {
        if (value == null || "null".equalsIgnoreCase(value)) {
            return null;
        }
        return value;
    }
    
    /**
     * 为列名加引号（避免保留字问题）
     */
    protected String quoteColumn(String columnName) {
        return DamengIdentifier.quote(columnName);
    }

    /**
     * 过滤掉达梦目标表中不存在的列
     * 兜底防护：当 MySQL 源表新增了列而达梦目标表尚未同步时，跳过这些列避免 Invalid column name 错误
     *
     * @param columns       Canal 事件中的列列表
     * @param targetColumns 达梦目标表的列名集合（大写）
     * @param tableName     表名（用于日志）
     * @return 过滤后的列列表（仅包含目标表中存在的列）
     */
    protected List<CanalEntry.Column> filterColumns(List<CanalEntry.Column> columns,
                                                     Set<String> targetColumns,
                                                     String tableName) {
        if (targetColumns == null || targetColumns.isEmpty()) {
            // 无法获取目标表列信息，不过滤，按原逻辑执行
            return new ArrayList<>(columns);
        }
        List<CanalEntry.Column> filtered = new ArrayList<>(columns.size());
        for (CanalEntry.Column col : columns) {
            if (targetColumns.contains(col.getName().toUpperCase())) {
                filtered.add(col);
            } else {
                String warnKey = tableName.toLowerCase() + "|" + col.getName().toLowerCase();
                if (warnedColumns.add(warnKey)) {
                    logger.warn("列过滤: 表 {} 的列 {} 在达梦目标表中不存在，已跳过（后续同列不再重复警告）", tableName, col.getName());
                } else {
                    logger.debug("列过滤: 表 {} 的列 {} 在达梦目标表中不存在，已跳过", tableName, col.getName());
                }
            }
        }
        return filtered;
    }
}

