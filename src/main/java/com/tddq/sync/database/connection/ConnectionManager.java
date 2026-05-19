package com.tddq.sync.database.connection;

import com.alibaba.druid.pool.DruidDataSource;
import com.tddq.sync.config.SyncConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * 连接管理器
 * 管理数据库连接池
 */
public class ConnectionManager {
    private static final Logger logger = LoggerFactory.getLogger(ConnectionManager.class);

    private static DruidDataSource mysqlDataSource;
    private static DruidDataSource damengDataSource;

    static {
        initDataSources();
    }

    private static void initDataSources() {
        SyncConfig config = SyncConfig.getInstance();

        // 初始化 MySQL 数据源
        mysqlDataSource = new DruidDataSource();
        mysqlDataSource.setDriverClassName("com.mysql.cj.jdbc.Driver");
        mysqlDataSource.setUrl(String.format(
                "jdbc:mysql://%s:%d/%s?useUnicode=true&characterEncoding=utf8&useSSL=false"
                        + "&serverTimezone=Asia/Shanghai&useCursorFetch=true"
                        + "&socketTimeout=600000&connectTimeout=10000"
                        + "&allowPublicKeyRetrieval=true"
                        + "&tcpKeepAlive=true&netTimeoutForStreamingResults=600",
                config.getMysqlHost(), config.getMysqlPort(), config.getMysqlDatabase()));
        mysqlDataSource.setUsername(config.getMysqlUsername());
        mysqlDataSource.setPassword(config.getMysqlPassword());
        mysqlDataSource.setInitialSize(config.getMysqlInitialSize());
        mysqlDataSource.setMaxActive(config.getMysqlMaxActive());
        mysqlDataSource.setTestOnBorrow(true);
        mysqlDataSource.setValidationQuery("SELECT 1");

        // 初始化达梦数据源
        damengDataSource = new DruidDataSource();
        damengDataSource.setDriverClassName("dm.jdbc.driver.DmDriver");
        damengDataSource.setUrl(String.format("jdbc:dm://%s:%d/%s",
                config.getDamengHost(), config.getDamengPort(), config.getDamengDatabase()));
        damengDataSource.setUsername(config.getDamengUsername());
        damengDataSource.setPassword(config.getDamengPassword());
        damengDataSource.setInitialSize(config.getDamengInitialSize());
        damengDataSource.setMaxActive(config.getDamengMaxActive());
        damengDataSource.setTestOnBorrow(true);
        damengDataSource.setValidationQuery("SELECT 1");

        logger.info("数据源初始化完成");
    }

    /**
     * 获取 MySQL 连接
     */
    public static Connection getMysqlConnection() throws SQLException {
        return mysqlDataSource.getConnection();
    }

    /**
     * 获取达梦数据库连接
     */
    public static Connection getDamengConnection() throws SQLException {
        return damengDataSource.getConnection();
    }

    /**
     * 关闭数据源
     */
    public static void closeDataSources() {
        if (mysqlDataSource != null) {
            mysqlDataSource.close();
        }
        if (damengDataSource != null) {
            damengDataSource.close();
        }
        logger.info("数据源已关闭");
    }
}

