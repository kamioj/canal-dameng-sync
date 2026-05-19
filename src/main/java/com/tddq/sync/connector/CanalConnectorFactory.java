package com.tddq.sync.connector;

import com.alibaba.otter.canal.client.CanalConnector;
import com.alibaba.otter.canal.client.CanalConnectors;
import com.tddq.sync.config.SyncConfig;

import java.net.InetSocketAddress;

/**
 * Canal连接器工厂
 */
public class CanalConnectorFactory {
    
    /**
     * 创建Canal连接器
     */
    public static CanalConnector createConnector() {
        SyncConfig config = SyncConfig.getInstance();
        return CanalConnectors.newSingleConnector(
                new InetSocketAddress(config.getCanalHost(), config.getCanalPort()),
                config.getCanalDestination(),
                config.getCanalUsername(),
                config.getCanalPassword()
        );
    }
}

