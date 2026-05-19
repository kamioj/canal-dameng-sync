package com.tddq.sync.ddl.strategy;

import com.tddq.sync.ddl.executor.DamengDdlExecutor;
import com.tddq.sync.ddl.executor.DdlExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;

/**
 * 跳过DDL策略
 * 当syncTableStructure=false时使用，不创建表，仅检查表是否存在
 */
public class SkipDdlStrategy implements DdlStrategy {
    private static final Logger logger = LoggerFactory.getLogger(SkipDdlStrategy.class);
    
    private final DdlExecutor ddlExecutor;
    
    public SkipDdlStrategy() {
        this.ddlExecutor = new DamengDdlExecutor();
    }
    
    @Override
    public void syncTableStructure(Connection mysqlConn, Connection damengConn, String tableName) throws Exception {
        // 跳过表结构同步，仅检查表是否存在
        if (!ddlExecutor.tableExists(damengConn, tableName)) {
            logger.warn("表 {} 在目标库中不存在，且未开启表结构同步，跳过该表同步", tableName);
        } else {
            logger.debug("表 {} 已存在，跳过表结构同步", tableName);
        }
    }
    
    @Override
    public boolean tableExists(Connection damengConn, String tableName) throws Exception {
        return ddlExecutor.tableExists(damengConn, tableName);
    }
}

