package com.tddq.sync.ddl.strategy;

import java.sql.Connection;

/**
 * DDL策略接口
 * 定义表结构同步的策略
 */
public interface DdlStrategy {
    
    /**
     * 同步表结构
     * @param mysqlConn MySQL连接
     * @param damengConn 达梦连接
     * @param tableName 表名
     * @throws Exception 同步失败时抛出异常
     */
    void syncTableStructure(Connection mysqlConn, Connection damengConn, String tableName) throws Exception;
    
    /**
     * 检查表是否存在
     * @param damengConn 达梦连接
     * @param tableName 表名
     * @return 表是否存在
     * @throws Exception 检查失败时抛出异常
     */
    boolean tableExists(Connection damengConn, String tableName) throws Exception;
}

