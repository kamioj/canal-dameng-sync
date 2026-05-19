package com.tddq.sync.sync.full;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;

/**
 * TwoPhaseCheckpoint 单元测试
 */
public class TwoPhaseCheckpointTest {

    private TwoPhaseCheckpoint checkpoint;

    @Before
    public void setUp() {
        checkpoint = new TwoPhaseCheckpoint();
        // 清理可能残留的文件
        checkpoint.deleteFile();
    }

    @After
    public void tearDown() {
        checkpoint.deleteFile();
    }

    @Test
    public void testNewRunInitAndPersist() {
        Map<String, Long> epochs = new HashMap<>();
        epochs.put("table_a", 1L);
        epochs.put("table_b", 2L);

        checkpoint.initNewRun("run-001", epochs);
        assertEquals("run-001", checkpoint.getRunId());
        assertEquals(TwoPhaseCheckpoint.Phase.CLEARING, checkpoint.getPhase());
        assertTrue(checkpoint.getClearDone().isEmpty());
        assertTrue(checkpoint.getLoadDone().isEmpty());
        assertEquals(Long.valueOf(1L), checkpoint.getEpochMap().get("table_a"));
    }
    @Test
    public void testClearAndLoadTracking() {
        Map<String, Long> epochs = new HashMap<>();
        epochs.put("t1", 1L);
        checkpoint.initNewRun("run-002", epochs);

        checkpoint.markClearDone("t1");
        assertTrue(checkpoint.isClearDone("t1"));
        assertFalse(checkpoint.isLoadDone("t1"));

        checkpoint.transitionToLoading();
        assertEquals(TwoPhaseCheckpoint.Phase.LOADING, checkpoint.getPhase());

        checkpoint.markLoadDone("t1");
        assertTrue(checkpoint.isLoadDone("t1"));

        checkpoint.markDone();
        assertEquals(TwoPhaseCheckpoint.Phase.DONE, checkpoint.getPhase());
    }

    @Test
    public void testLoadFromDiskRecovery() {
        Map<String, Long> epochs = new HashMap<>();
        epochs.put("a", 5L);
        epochs.put("b", 6L);
        checkpoint.initNewRun("run-003", epochs);
        checkpoint.markClearDone("a");
        checkpoint.transitionToLoading();
        checkpoint.markLoadDone("a");

        // 模拟重启：新建实例从磁盘加载
        TwoPhaseCheckpoint recovered = new TwoPhaseCheckpoint();
        boolean hasUnfinished = recovered.loadFromDisk();
        assertTrue(hasUnfinished);
        assertEquals("run-003", recovered.getRunId());
        assertEquals(TwoPhaseCheckpoint.Phase.LOADING, recovered.getPhase());
        assertTrue(recovered.isClearDone("a"));
        assertTrue(recovered.isLoadDone("a"));
        assertFalse(recovered.isLoadDone("b"));
        assertEquals(Long.valueOf(5L), recovered.getEpochMap().get("a"));
    }

    @Test
    public void testLoadFromDiskDoneReturnsNoRecovery() {
        Map<String, Long> epochs = new HashMap<>();
        epochs.put("x", 1L);
        checkpoint.initNewRun("run-004", epochs);
        checkpoint.markClearDone("x");
        checkpoint.transitionToLoading();
        checkpoint.markLoadDone("x");
        checkpoint.markDone();

        TwoPhaseCheckpoint recovered = new TwoPhaseCheckpoint();
        boolean hasUnfinished = recovered.loadFromDisk();
        assertFalse(hasUnfinished); // DONE 状态不需要恢复
    }

    @Test
    public void testNoFileReturnsNoRecovery() {
        TwoPhaseCheckpoint fresh = new TwoPhaseCheckpoint();
        assertFalse(fresh.loadFromDisk());
    }
}
