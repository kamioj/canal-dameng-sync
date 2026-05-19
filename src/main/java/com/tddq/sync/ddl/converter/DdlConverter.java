package com.tddq.sync.ddl.converter;

/**
 * DDL转换器接口
 * 负责将源数据库的DDL转换为目标数据库的DDL
 */
public interface DdlConverter {
    
    /**
     * 转换DDL语句
     * @param sourceDdl 源DDL语句
     * @param tableName 表名
     * @return 转换后的DDL语句
     */
    String convert(String sourceDdl, String tableName);
}

