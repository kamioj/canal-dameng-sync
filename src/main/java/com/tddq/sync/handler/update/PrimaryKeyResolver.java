package com.tddq.sync.handler.update;

import java.util.List;

/**
 * 主键解析器
 * 用于判断列是否为主键
 */
public class PrimaryKeyResolver {
    
    /**
     * 检查列名是否在主键列表中（大小写不敏感）
     */
    public boolean isPrimaryKey(String columnName, List<String> primaryKeys) {
        for (String pk : primaryKeys) {
            if (pk.equalsIgnoreCase(columnName)) {
                return true;
            }
        }
        return false;
    }
}

