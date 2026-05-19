package com.tddq.sync;

import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.sync.manager.SyncManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 同步应用主类
 */
public class SyncApplication {
    private static final Logger logger = LoggerFactory.getLogger(SyncApplication.class);
    private static SyncManager syncManager;

    public static void main(String[] args) {
        logger.info("========================================");
        logger.info("  Canal-Dameng 同步服务启动");
        logger.info("========================================");

        // 注册关闭钩子
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("收到关闭信号，正在停止服务...");
            if (syncManager != null) {
                syncManager.stop();
            }
            ConnectionManager.closeDataSources();
            logger.info("服务已停止");
        }));

        try {
            syncManager = new SyncManager();
            syncManager.start();
            
            // 保持运行
            syncManager.awaitTermination();
        } catch (Exception e) {
            logger.error("同步服务运行失败", e);
            System.exit(1);
        }
    }
}

