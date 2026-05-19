package com.tddq.sync.sync.full;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;
import com.tddq.sync.config.SyncConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;

/**
 * 两阶段全量同步的 checkpoint 持久化。
 * 状态机: CLEARING -> LOADING -> DONE
 */
public class TwoPhaseCheckpoint {
    private static final Logger logger = LoggerFactory.getLogger(TwoPhaseCheckpoint.class);
    private static final String FILE_NAME = "two-phase-checkpoint.json";

    public enum Phase { CLEARING, LOADING, DONE }

    private final File stateFile;
    private final Path statePath;
    private final Object lock = new Object();
    private String runId;
    private Phase phase;
    private final Set<String> clearDone = new LinkedHashSet<>();
    private final Set<String> loadDone = new LinkedHashSet<>();
    private final Map<String, Long> epochMap = new HashMap<>();

    public TwoPhaseCheckpoint() {
        File dir = new File(SyncConfig.getInstance().getCheckpointDir());
        if (!dir.exists() && !dir.mkdirs()) {
            logger.warn("创建 checkpoint 目录失败，后续写入可能失败: {}", dir.getAbsolutePath());
        }
        this.stateFile = new File(dir, FILE_NAME).getAbsoluteFile();
        this.statePath = stateFile.toPath();
    }

    /** 初始化新一轮全量 */
    public void initNewRun(String runId, Map<String, Long> epochs) {
        synchronized (lock) {
            this.runId = runId;
            this.phase = Phase.CLEARING;
            this.clearDone.clear();
            this.loadDone.clear();
            this.epochMap.clear();
            this.epochMap.putAll(epochs);
            persistLocked();
        }
    }

    public void markClearDone(String tableName) {
        synchronized (lock) {
            if (!clearDone.add(tableName.toLowerCase())) { return; }
            persistLocked();
        }
    }

    /**
     * 批量标记清空完成 + 单次持久化，减少 I/O。
     */
    public void markClearDoneBatch(java.util.List<String> tables) {
        if (tables == null || tables.isEmpty()) { return; }
        synchronized (lock) {
            boolean changed = false;
            for (String t : tables) {
                if (clearDone.add(t.toLowerCase())) {
                    changed = true;
                }
            }
            if (changed) {
                persistLocked();
            }
        }
    }

    public void transitionToLoading() {
        synchronized (lock) {
            if (this.phase == Phase.LOADING) { return; }
            this.phase = Phase.LOADING;
            persistLocked();
        }
    }

    public void markLoadDone(String tableName) {
        synchronized (lock) {
            if (!loadDone.add(tableName.toLowerCase())) { return; }
            persistLocked();
        }
    }

    public void markDone() {
        synchronized (lock) {
            if (this.phase == Phase.DONE) { return; }
            this.phase = Phase.DONE;
            persistLocked();
        }
    }

    /** 从文件加载状态，返回 true 表示存在未完成的运行 */
    @SuppressWarnings("unchecked")
    public boolean loadFromDisk() {
        synchronized (lock) {
            if (!Files.exists(statePath)) { return false; }
            try {
                String raw = new String(Files.readAllBytes(statePath), StandardCharsets.UTF_8);
                if (raw.trim().isEmpty()) { return false; }
                Map<String, Object> map = JSON.parseObject(raw, new TypeReference<Map<String, Object>>() {});
                this.runId = (String) map.get("runId");
                String phaseStr = (String) map.get("phase");
                if (phaseStr == null) { return false; }
                this.phase = Phase.valueOf(phaseStr);
                if (this.phase == Phase.DONE) { return false; }

                clearDone.clear();
                Object cd = map.get("clearDone");
                if (cd instanceof Collection) { for (Object o : (Collection<?>) cd) { clearDone.add(o.toString()); } }

                loadDone.clear();
                Object ld = map.get("loadDone");
                if (ld instanceof Collection) { for (Object o : (Collection<?>) ld) { loadDone.add(o.toString()); } }

                epochMap.clear();
                Object em = map.get("epochMap");
                if (em instanceof Map) {
                    for (Map.Entry<?, ?> e : ((Map<?, ?>) em).entrySet()) {
                        epochMap.put(e.getKey().toString(), Long.parseLong(e.getValue().toString()));
                    }
                }
                logger.info("加载两阶段 checkpoint: runId={}, phase={}, clearDone={}, loadDone={}",
                        runId, phase, clearDone.size(), loadDone.size());
                return true;
            } catch (Exception e) {
                logger.error("两阶段 checkpoint 文件损坏，阻断启动: {}", stateFile.getAbsolutePath(), e);
                throw new IllegalStateException("两阶段 checkpoint 文件损坏，请人工检查: " + stateFile.getAbsolutePath(), e);
            }
        }
    }

    public void deleteFile() {
        synchronized (lock) {
            if (!stateFile.exists()) { return; }
            try {
                Files.deleteIfExists(statePath);
            } catch (IOException e) {
                logger.warn("删除两阶段 checkpoint 失败: {}", stateFile.getAbsolutePath(), e);
            }
        }
    }

    // Getters
    public String getRunId() {
        synchronized (lock) { return runId; }
    }

    public Phase getPhase() {
        synchronized (lock) { return phase; }
    }

    public Set<String> getClearDone() {
        synchronized (lock) { return Collections.unmodifiableSet(new LinkedHashSet<>(clearDone)); }
    }

    public Set<String> getLoadDone() {
        synchronized (lock) { return Collections.unmodifiableSet(new LinkedHashSet<>(loadDone)); }
    }

    public Map<String, Long> getEpochMap() {
        synchronized (lock) { return Collections.unmodifiableMap(new HashMap<>(epochMap)); }
    }

    public boolean isClearDone(String table) {
        synchronized (lock) { return clearDone.contains(table.toLowerCase()); }
    }

    public boolean isLoadDone(String table) {
        synchronized (lock) { return loadDone.contains(table.toLowerCase()); }
    }

    private void persistLocked() {
        Path tmpPath = null;
        try {
            Path parent = statePath.getParent();
            if (parent != null) { Files.createDirectories(parent); }

            Map<String, Object> map = new LinkedHashMap<>();
            map.put("runId", runId);
            map.put("phase", phase.name());
            map.put("clearDone", new ArrayList<>(clearDone));
            map.put("loadDone", new ArrayList<>(loadDone));
            map.put("epochMap", epochMap);
            String json = JSON.toJSONString(map, true);
            tmpPath = statePath.resolveSibling(statePath.getFileName().toString() + "." + Thread.currentThread().getId() + ".tmp");
            Files.write(tmpPath, json.getBytes(StandardCharsets.UTF_8));
            try {
                Files.move(tmpPath, statePath,
                        StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmpPath, statePath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            logger.error("写入两阶段 checkpoint 失败", e);
        } finally {
            if (tmpPath != null) {
                try {
                    Files.deleteIfExists(tmpPath);
                } catch (IOException ignored) {
                    // ignore
                }
            }
        }
    }
}
