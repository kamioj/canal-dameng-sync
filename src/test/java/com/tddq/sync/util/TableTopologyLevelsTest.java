package com.tddq.sync.util;

import org.junit.Test;

import java.util.*;

import static org.junit.Assert.*;

/**
 * TableTopology 层级计算单元测试
 */
public class TableTopologyLevelsTest {

    @Test
    public void testGetLevelsSimpleChain() {
        // parent -> child -> grandchild
        TableNode parent = new TableNode.Builder().tableName("parent").build();
        TableNode child = new TableNode.Builder().tableName("child").addDependency("parent").build();
        TableNode grandchild = new TableNode.Builder().tableName("grandchild").addDependency("child").build();
        parent.addChild(child);
        child.addChild(grandchild);

        Map<String, TableNode> nodeMap = new HashMap<>();
        nodeMap.put("parent", parent);
        nodeMap.put("child", child);
        nodeMap.put("grandchild", grandchild);

        TableTopology topology = new TableTopology(Collections.singletonList(parent), nodeMap);

        List<List<String>> levels = topology.getLevels();
        assertEquals(3, levels.size());
        assertEquals(Collections.singletonList("parent"), levels.get(0));
        assertEquals(Collections.singletonList("child"), levels.get(1));
        assertEquals(Collections.singletonList("grandchild"), levels.get(2));
    }

    @Test
    public void testGetReverseLevels() {
        TableNode parent = new TableNode.Builder().tableName("parent").build();
        TableNode child = new TableNode.Builder().tableName("child").addDependency("parent").build();
        parent.addChild(child);

        Map<String, TableNode> nodeMap = new HashMap<>();
        nodeMap.put("parent", parent);
        nodeMap.put("child", child);

        TableTopology topology = new TableTopology(Collections.singletonList(parent), nodeMap);

        List<List<String>> reverse = topology.getReverseLevels();
        assertEquals(2, reverse.size());
        assertEquals(Collections.singletonList("child"), reverse.get(0));
        assertEquals(Collections.singletonList("parent"), reverse.get(1));
    }

    @Test
    public void testParallelSiblings() {
        // parent -> child_a, child_b (siblings at same level)
        TableNode parent = new TableNode.Builder().tableName("parent").build();
        TableNode childA = new TableNode.Builder().tableName("child_a").addDependency("parent").build();
        TableNode childB = new TableNode.Builder().tableName("child_b").addDependency("parent").build();
        parent.addChild(childA);
        parent.addChild(childB);

        Map<String, TableNode> nodeMap = new HashMap<>();
        nodeMap.put("parent", parent);
        nodeMap.put("child_a", childA);
        nodeMap.put("child_b", childB);

        TableTopology topology = new TableTopology(Collections.singletonList(parent), nodeMap);

        List<List<String>> levels = topology.getLevels();
        assertEquals(2, levels.size());
        assertEquals(1, levels.get(0).size()); // parent
        assertEquals(2, levels.get(1).size()); // child_a, child_b parallel
        assertTrue(levels.get(1).contains("child_a"));
        assertTrue(levels.get(1).contains("child_b"));
    }

    @Test
    public void testIndependentTablesInSingleLevel() {
        TableNode a = new TableNode.Builder().tableName("a").build();
        TableNode b = new TableNode.Builder().tableName("b").build();

        Map<String, TableNode> nodeMap = new HashMap<>();
        nodeMap.put("a", a);
        nodeMap.put("b", b);

        TableTopology topology = new TableTopology(Arrays.asList(a, b), nodeMap);

        List<List<String>> levels = topology.getLevels();
        // 两个独立表应在同一层
        assertEquals(1, levels.size());
        assertEquals(2, levels.get(0).size());
    }
}
