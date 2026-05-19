package com.tddq.sync.ddl.executor;

import java.sql.Connection;

/**
 * DDL执行器接口
 * 负责执行DDL语句
 */
public interface DdlExecutor {
    
    /**
     * 执行DDL语句创建表
     * @param conn 数据库连接
     * @param tableName 表名
     * @param ddl DDL语句
     * @throws Exception 执行失败时抛出异常
     */
    void executeCreateTable(Connection conn, String tableName, String ddl) throws Exception;
    
    /**
     * 检查表是否存在
     * @param conn 数据库连接
     * @param tableName 表名
     * @return 表是否存在
     * @throws Exception 检查失败时抛出异常
     */
    boolean tableExists(Connection conn, String tableName) throws Exception;
    
    /**
     * 检查索引是否存在
     * @param conn 数据库连接
     * @param indexName 索引名
     * @return 索引是否存在
     * @throws Exception 检查失败时抛出异常
     */
    boolean indexExists(Connection conn, String indexName) throws Exception;
}

