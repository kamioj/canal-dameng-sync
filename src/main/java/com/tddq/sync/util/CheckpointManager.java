package com.tddq.sync.util;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.tddq.sync.config.SyncConfig;
import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * 断点续传管理器
 * 保存和恢复 binlog position
 */
public class CheckpointManager {
    private static final Logger logger = LoggerFactory.getLogger(CheckpointManager.class);
    private static final String CHECKPOINT_FILE = "checkpoint.json";
    private final File checkpointDir;
    private final File checkpointFile;

    public CheckpointManager() {
        SyncConfig config = SyncConfig.getInstance();
        checkpointDir = new File(config.getCheckpointDir());
        if (!checkpointDir.exists()) {
            checkpointDir.mkdirs();
        }
        checkpointFile = new File(checkpointDir, CHECKPOINT_FILE);
    }

    /**
     * 保存检查点
     */
    public void saveCheckpoint(String tableName, String binlogFile, Long binlogPosition) {
        try {
            Map<String, Object> checkpoint = loadCheckpoint();
            JSONObject tableCheckpoint = new JSONObject();
            tableCheckpoint.put("binlogFile", binlogFile);
            tableCheckpoint.put("binlogPosition", binlogPosition);
            tableCheckpoint.put("updateTime", System.currentTimeMillis());
            checkpoint.put(tableName, tableCheckpoint);

            String json = JSON.toJSONString(checkpoint, true);
            FileUtils.writeStringToFile(checkpointFile, json, StandardCharsets.UTF_8);
            logger.debug("保存检查点: table={}, binlogFile={}, position={}", tableName, binlogFile, binlogPosition);
        } catch (IOException e) {
            logger.error("保存检查点失败: table=" + tableName, e);
        }
    }

    /**
     * 加载检查点
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> loadCheckpoint() {
        if (!checkpointFile.exists()) {
            return new HashMap<>();
        }
        try {
            String json = FileUtils.readFileToString(checkpointFile, StandardCharsets.UTF_8);
            return JSON.parseObject(json, Map.class);
        } catch (IOException e) {
            logger.warn("加载检查点失败，将使用空检查点", e);
            return new HashMap<>();
        }
    }

    /**
     * 获取表的检查点
     */
    public Checkpoint getTableCheckpoint(String tableName) {
        Map<String, Object> checkpoint = loadCheckpoint();
        Object tableCheckpoint = checkpoint.get(tableName);
        if (tableCheckpoint == null) {
            return null;
        }
        JSONObject json = (JSONObject) tableCheckpoint;
        return new Checkpoint(
                json.getString("binlogFile"),
                json.getLong("binlogPosition")
        );
    }

    /**
     * 清除表的检查点
     */
    public void clearTableCheckpoint(String tableName) {
        try {
            Map<String, Object> checkpoint = loadCheckpoint();
            checkpoint.remove(tableName);
            String json = JSON.toJSONString(checkpoint, true);
            FileUtils.writeStringToFile(checkpointFile, json, StandardCharsets.UTF_8);
            logger.info("清除检查点: table=" + tableName);
        } catch (IOException e) {
            logger.error("清除检查点失败: table=" + tableName, e);
        }
    }

    /**
     * 检查点数据类
     */
    public static class Checkpoint {
        private String binlogFile;
        private Long binlogPosition;

        public Checkpoint(String binlogFile, Long binlogPosition) {
            this.binlogFile = binlogFile;
            this.binlogPosition = binlogPosition;
        }

        public String getBinlogFile() {
            return binlogFile;
        }

        public Long getBinlogPosition() {
            return binlogPosition;
        }
    }
}

