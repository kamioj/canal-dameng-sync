package com.tddq.sync.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;

/**
 * Canal 连接检查工具
 */
public class CanalConnectionChecker {
    private static final Logger logger = LoggerFactory.getLogger(CanalConnectionChecker.class);
    private static final int CONNECTION_TIMEOUT = 3000; // 3秒超时

    /**
     * 检查 Canal 服务器是否可访问
     * 
     * @param host Canal 服务器地址
     * @param port Canal 服务器端口
     * @return true 如果可访问，false 否则
     */
    public static boolean checkConnection(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), CONNECTION_TIMEOUT);
            logger.info("Canal 服务器连接检查成功: {}:{}", host, port);
            return true;
        } catch (SocketTimeoutException e) {
            logger.error("连接 Canal 服务器超时: {}:{} ({}ms)", host, port, CONNECTION_TIMEOUT);
            return false;
        } catch (IOException e) {
            logger.error("无法连接到 Canal 服务器: {}:{} - {}", host, port, e.getMessage());
            return false;
        }
    }

    /**
     * 检查并打印诊断信息
     * 
     * @param host Canal 服务器地址
     * @param port Canal 服务器端口
     * @param destination Canal destination
     */
    public static void checkAndPrintDiagnostics(String host, int port, String destination) {
        logger.info("========================================");
        logger.info("Canal 连接诊断");
        logger.info("========================================");
        logger.info("服务器地址: {}:{}", host, port);
        logger.info("Destination: {}", destination);
        logger.info("----------------------------------------");
        
        boolean reachable = checkConnection(host, port);
        
        if (!reachable) {
            logger.error("========================================");
            logger.error("Canal 服务器不可访问！");
            logger.error("========================================");
            logger.error("请检查以下事项：");
            logger.error("1. Canal 服务器是否已启动");
            logger.error("   - 检查进程: netstat -an | findstr {}", port);
            logger.error("   - 检查 Docker: docker ps | findstr canal");
            logger.error("2. 端口 {} 是否被占用或防火墙阻止", port);
            logger.error("3. 服务器地址 {} 是否正确", host);
            logger.error("4. 网络连接是否正常");
            logger.error("========================================");
        } else {
            logger.info("Canal 服务器连接检查通过");
        }
    }
}

