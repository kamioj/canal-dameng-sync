package com.tddq.sync.handler.insert;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.database.dameng.DamengIdentifier;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * INSERT SQL构建器
 */
public class InsertSqlBuilder {

    private static final int MAX_CACHE_SIZE = 4096;
    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    private String buildCacheKey(String tableName, List<CanalEntry.Column> columns) {
        StringBuilder sb = new StringBuilder(tableName);
        for (CanalEntry.Column col : columns) {
            sb.append('|').append(col.getName());
        }
        return sb.toString();
    }

    public String build(String tableName, List<CanalEntry.Column> columns) {
        String key = buildCacheKey(tableName, columns);
        String cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        String sql = buildSqlInternal(tableName, columns);
        if (cache.size() >= MAX_CACHE_SIZE) {
            cache.clear();
        }
        cache.putIfAbsent(key, sql);
        return cache.get(key);
    }

    /**
     * 清除指定表的缓存（DDL 变更时调用）
     */
    public static void invalidateByTable(String tableName) {
        cache.entrySet().removeIf(entry -> entry.getKey().startsWith(tableName + "|") || entry.getKey().equals(tableName));
    }

    /**
     * 清除所有缓存
     */
    public static void invalidateAll() {
        cache.clear();
    }

    private String buildSqlInternal(String tableName, List<CanalEntry.Column> columns) {
        StringBuilder sql = new StringBuilder("INSERT INTO ");
        sql.append(DamengIdentifier.quote(tableName)).append(" (");
        StringBuilder values = new StringBuilder(" VALUES (");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sql.append(", ");
                values.append(", ");
            }
            sql.append(DamengIdentifier.quote(columns.get(i).getName()));
            values.append("?");
        }
        sql.append(")").append(values).append(")");
        return sql.toString();
    }
}
