package com.tddq.sync.sync.full;

/**
 * 全量同步唯一约束冲突异常
 * 当全量同步过程中遇到唯一约束冲突时抛出此异常，表示该表需要延后同步
 */
public class FullSyncUniqueConstraintException extends Exception {
    private final String tableName;
    
    public FullSyncUniqueConstraintException(String tableName, String message) {
        super(message);
        this.tableName = tableName;
    }
    
    public FullSyncUniqueConstraintException(String tableName, String message, Throwable cause) {
        super(message, cause);
        this.tableName = tableName;
    }
    
    public String getTableName() {
        return tableName;
    }
}

