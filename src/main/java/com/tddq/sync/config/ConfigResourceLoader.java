package com.tddq.sync.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * 配置资源加载器：优先读取外部配置目录（由 sync.config.dir 或 SYNC_CONFIG_DIR 指定），
 * 再回退到 classpath。
 */
public final class ConfigResourceLoader {
    private static final Logger logger = LoggerFactory.getLogger(ConfigResourceLoader.class);
    private static final String CONFIG_DIR_PROPERTY = "sync.config.dir";
    private static final String CONFIG_DIR_ENV = "SYNC_CONFIG_DIR";

    private ConfigResourceLoader() {
    }

    /**
     * 加载配置资源，优先使用外部配置目录（如配置），若不存在再回退 classpath。
     *
     * @param resourceName 资源名或路径
     * @param classLoader  用于加载 classpath 资源的类加载器
     * @return ConfigResource（需由调用方关闭）或 null（未找到）
     * @throws IOException IO 异常
     */
    public static ConfigResource load(String resourceName, ClassLoader classLoader) throws IOException {
        if (resourceName == null || resourceName.trim().isEmpty()) {
            return null;
        }
        ClassLoader loader = classLoader != null ? classLoader : Thread.currentThread().getContextClassLoader();
        String trimmedName = resourceName.trim();
        Path configuredPath = Paths.get(trimmedName);

        // 1. 绝对路径（优先级最高）
        if (configuredPath.isAbsolute()) {
            ConfigResource resource = fromFile(configuredPath);
            if (resource != null) {
                return resource;
            }
        } else {
            // 2. 外部配置目录下的同名文件（由 sync.config.dir 或 SYNC_CONFIG_DIR 指定）
            Path externalConfDir = resolveExternalConfigDir();
            if (externalConfDir != null) {
                Path externalPath = externalConfDir.resolve(trimmedName).normalize();
                ConfigResource resource = fromFile(externalPath);
                if (resource != null) {
                    return resource;
                }
            }
        }

        // 3. classpath
        if (loader != null) {
            InputStream stream = loader.getResourceAsStream(trimmedName);
            if (stream != null) {
                logger.debug("从 classpath 加载资源: {}", trimmedName);
                return new ConfigResource(stream, "classpath:" + trimmedName);
            }
        }

        logger.warn("未找到配置资源: {}", trimmedName);
        return null;
    }

    private static Path resolveExternalConfigDir() {
        String configuredDir = System.getProperty(CONFIG_DIR_PROPERTY);
        if (configuredDir == null || configuredDir.trim().isEmpty()) {
            configuredDir = System.getenv(CONFIG_DIR_ENV);
        }
        if (configuredDir == null || configuredDir.trim().isEmpty()) {
            return null;
        }
        try {
            return Paths.get(configuredDir.trim());
        } catch (Exception e) {
            logger.warn("外部配置目录无效: {}", configuredDir, e);
            return null;
        }
    }

    private static ConfigResource fromFile(Path path) throws IOException {
        if (path == null) {
            return null;
        }
        if (Files.exists(path) && Files.isRegularFile(path)) {
            logger.debug("从文件系统加载资源: {}", path);
            return new ConfigResource(Files.newInputStream(path), "file:" + path.toAbsolutePath());
        }
        return null;
    }

    /**
     * 配置资源句柄，封装输入流与来源描述。
     */
    public static final class ConfigResource implements AutoCloseable {
        private final InputStream inputStream;
        private final String description;

        private ConfigResource(InputStream inputStream, String description) {
            this.inputStream = inputStream;
            this.description = description;
        }

        public InputStream getInputStream() {
            return inputStream;
        }

        public String getDescription() {
            return description;
        }

        @Override
        public void close() throws IOException {
            inputStream.close();
        }
    }
}


