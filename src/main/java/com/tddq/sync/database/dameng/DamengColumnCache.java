package com.tddq.sync.database.dameng;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 达梦表列信息缓存
 * 缓存目标表的列名集合（大写），用于增量同步时过滤源表中不存在于目标表的列。
 * 线程安全，使用 ConcurrentHashMap 存储。
 */
public class DamengColumnCache {
    private static final Logger logger = LoggerFactory.getLogger(DamengColumnCache.class);
    private static final DamengColumnCache INSTANCE = new DamengColumnCache();
    private final ConcurrentHashMap<String, Set<String>> cache = new ConcurrentHashMap<>();

    private DamengColumnCache() {}

    public static DamengColumnCache getInstance() {
        return INSTANCE;
    }

    /**
     * 获取表的列名集合（大写），优先从缓存读取，缓存未命中则查询数据库并缓存结果
     *
     * @param conn      达梦数据库连接
     * @param tableName 表名
     * @return 不可变的列名集合（全部大写）
     * @throws SQLException 数据库查询失败时抛出
     */
    public Set<String> getColumns(Connection conn, String tableName) throws SQLException {
        String key = tableName.toUpperCase();
        Set<String> cached = cache.get(key);
        if (cached != null) {
            logger.debug("列缓存命中 table={}", key);
            return cached;
        }
        logger.debug("列缓存未命中，查询数据库 table={}", key);
        Set<String> columns = queryColumns(conn, key);
        Set<String> unmodifiable = Collections.unmodifiableSet(columns);
        cache.putIfAbsent(key, unmodifiable);
        return cache.get(key);
    }

    /**
     * 清除指定表的缓存
     */
    public void invalidate(String tableName) {
        String key = tableName.toUpperCase();
        cache.remove(key);
        logger.debug("清除列缓存 table={}", key);
    }

    /**
     * 清除所有缓存
     */
    public void invalidateAll() {
        cache.clear();
        logger.debug("清除所有列缓存");
    }

    /**
     * 获取当前缓存大小
     */
    public int size() {
        return cache.size();
    }

    private Set<String> queryColumns(Connection conn, String upperTableName) throws SQLException {
        Set<String> columns = new HashSet<>();
        String sql = "SELECT COLUMN_NAME FROM USER_TAB_COLUMNS WHERE TABLE_NAME = ?";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, upperTableName);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME").toUpperCase());
                }
            }
        }
        logger.debug("查询表列信息 table={}, columnCount={}", upperTableName, columns.size());
        return columns;
    }
}
