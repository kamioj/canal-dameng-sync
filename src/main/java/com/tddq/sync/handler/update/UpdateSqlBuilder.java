package com.tddq.sync.handler.update;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.database.dameng.DamengIdentifier;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * UPDATE SQL构建器
 */
public class UpdateSqlBuilder {

    private static final int MAX_CACHE_SIZE = 4096;
    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    /**
     * 构建缓存键：tableName|COLS|col1|col2|...|PKS|pk1|pk2|...
     * 使用 COLS/PKS 分隔符避免列名列表和主键列表发生键冲突。
     */
    private String buildCacheKey(String tableName, List<CanalEntry.Column> columns, List<String> primaryKeys) {
        StringBuilder sb = new StringBuilder(tableName).append("|COLS");
        for (CanalEntry.Column col : columns) {
            sb.append('|').append(col.getName());
        }
        sb.append("|PKS");
        for (String pk : primaryKeys) {
            sb.append('|').append(pk);
        }
        return sb.toString();
    }

    /**
     * 构建 UPDATE SQL（带缓存）
     */
    public String build(String tableName, List<CanalEntry.Column> columns, List<String> primaryKeys) {
        String key = buildCacheKey(tableName, columns, primaryKeys);
        String cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        String sql = buildSqlInternal(tableName, columns, primaryKeys);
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

    /**
     * 实际构建 UPDATE SQL
     */
    private String buildSqlInternal(String tableName, List<CanalEntry.Column> columns, List<String> primaryKeys) {
        PrimaryKeyResolver pkResolver = new PrimaryKeyResolver();

        StringBuilder sql = new StringBuilder("UPDATE ");
        sql.append(DamengIdentifier.quote(tableName)).append(" SET ");
        boolean first = true;
        for (CanalEntry.Column col : columns) {
            if (!pkResolver.isPrimaryKey(col.getName(), primaryKeys)) {
                if (!first) sql.append(", ");
                sql.append(DamengIdentifier.quote(col.getName())).append(" = ?");
                first = false;
            }
        }
        sql.append(" WHERE ");
        first = true;
        for (String key : primaryKeys) {
            if (!first) sql.append(" AND ");
            sql.append(DamengIdentifier.quote(key)).append(" = ?");
            first = false;
        }
        return sql.toString();
    }
}
