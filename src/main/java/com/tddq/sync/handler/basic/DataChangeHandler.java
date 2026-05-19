package com.tddq.sync.handler.basic;

import com.alibaba.otter.canal.protocol.CanalEntry;

/**
 * 数据变更处理器接口
 */
public interface DataChangeHandler {
    
    /**
     * 处理数据变更
     * @param entry Canal Entry
     * @param rowChange RowChange对象
     * @param context 处理器上下文
     * @throws Exception 处理失败时抛出异常
     */
    void handle(CanalEntry.Entry entry, CanalEntry.RowChange rowChange, HandlerContext context) throws Exception;
}

