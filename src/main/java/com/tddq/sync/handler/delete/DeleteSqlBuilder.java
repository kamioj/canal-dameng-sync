package com.tddq.sync.handler.delete;

import com.tddq.sync.database.dameng.DamengIdentifier;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * DELETE SQL构建器
 */
public class DeleteSqlBuilder {

    private static final int MAX_CACHE_SIZE = 4096;
    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    /**
     * 构建缓存键：tableName|pk1|pk2|...
     */
    private String buildCacheKey(String tableName, List<String> primaryKeys) {
        StringBuilder sb = new StringBuilder(tableName);
        for (String pk : primaryKeys) {
            sb.append('|').append(pk);
        }
        return sb.toString();
    }

    /**
     * 构建 WHERE 子句（带缓存）
     */
    public String buildWhereClause(List<String> primaryKeys) {
        String key = "where|" + buildCacheKey("", primaryKeys);
        String cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        String whereClause = buildWhereClauseInternal(primaryKeys);
        if (cache.size() >= MAX_CACHE_SIZE) {
            cache.clear();
        }
        cache.putIfAbsent(key, whereClause);
        return cache.get(key);
    }

    /**
     * 实际构建 WHERE 子句
     */
    private String buildWhereClauseInternal(List<String> primaryKeys) {
        StringBuilder where = new StringBuilder();
        for (int i = 0; i < primaryKeys.size(); i++) {
            if (i > 0) where.append(" AND ");
            where.append(DamengIdentifier.quote(primaryKeys.get(i))).append(" = ?");
        }
        return where.toString();
    }

    /**
     * 构建 DELETE SQL（带缓存）
     */
    public String buildDeleteSql(String tableName, List<String> primaryKeys) {
        String key = "delete|" + buildCacheKey(tableName, primaryKeys);
        String cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        String whereClause = buildWhereClause(primaryKeys);
        String sql = "DELETE FROM " + DamengIdentifier.quote(tableName) + " WHERE " + whereClause;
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
        cache.entrySet().removeIf(entry -> {
            String key = entry.getKey();
            return key.contains("|" + tableName + "|") || key.endsWith("|" + tableName);
        });
    }

    /**
     * 清除所有缓存
     */
    public static void invalidateAll() {
        cache.clear();
    }
}
