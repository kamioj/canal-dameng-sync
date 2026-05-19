package com.tddq.sync.sync.manager;

import com.tddq.sync.util.TableTopology;

/**
 * 同步模式策略接口，返回是否已启动增量同步
 */
public interface SyncModeStrategy {

    /**
     * 执行同步策略
     * @param topology 表拓扑图
     * @return 是否已启动增量同步
     * @throws Exception 发生错误时抛出
     */
    boolean execute(TableTopology topology) throws Exception;
}


