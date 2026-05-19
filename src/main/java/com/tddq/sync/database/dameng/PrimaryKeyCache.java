package com.tddq.sync.database.dameng;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 主键信息缓存
 * 线程安全，使用 ConcurrentHashMap 存储表名到主键列列表的映射。
 * 缓存值使用 Collections.unmodifiableList() 包装，防止外部修改。
 */
public class PrimaryKeyCache {
    private static final Logger logger = LoggerFactory.getLogger(PrimaryKeyCache.class);
    private static final PrimaryKeyCache INSTANCE = new PrimaryKeyCache();
    private final ConcurrentHashMap<String, List<String>> cache = new ConcurrentHashMap<>();

    private PrimaryKeyCache() {}

    public static PrimaryKeyCache getInstance() {
        return INSTANCE;
    }

    /**
     * 获取主键列表，优先从缓存读取，缓存未命中则查询数据库并缓存结果
     *
     * @param conn      数据库连接
     * @param tableName 表名
     * @return 不可变的主键列名列表
     * @throws SQLException 数据库查询失败时抛出
     */
    public List<String> getPrimaryKeys(Connection conn, String tableName) throws SQLException {
        String key = tableName.toUpperCase();
        List<String> cached = cache.get(key);
        if (cached != null) {
            logger.debug("主键缓存命中 table={}", key);
            return cached;
        }
        logger.debug("主键缓存未命中，查询数据库 table={}", key);
        List<String> keys = DamengTableOperator.getPrimaryKeys(conn, tableName);
        List<String> unmodifiable = Collections.unmodifiableList(keys);
        cache.putIfAbsent(key, unmodifiable);
        return cache.get(key);
    }

    /**
     * 清除指定表的缓存
     *
     * @param tableName 表名
     */
    public void invalidate(String tableName) {
        String key = tableName.toUpperCase();
        cache.remove(key);
        logger.debug("清除主键缓存 table={}", key);
    }

    /**
     * 清除所有缓存
     */
    public void invalidateAll() {
        cache.clear();
        logger.debug("清除所有主键缓存");
    }

    /**
     * 获取当前缓存大小（用于监控）
     *
     * @return 缓存条目数
     */
    public int size() {
        return cache.size();
    }
}
