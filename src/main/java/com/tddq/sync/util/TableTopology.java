package com.tddq.sync.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * 表拓扑图
 * 封装拓扑图数据，提供根节点访问和节点查询功能
 */
public class TableTopology {
    private static final Logger logger = LoggerFactory.getLogger(TableTopology.class);
    
    private final List<TableNode> rootNodes;
    private final Map<String, TableNode> nodeMap;

    public TableTopology(List<TableNode> rootNodes, Map<String, TableNode> nodeMap) {
        this.rootNodes = rootNodes != null ? new ArrayList<>(rootNodes) : new ArrayList<>();
        this.nodeMap = nodeMap != null ? new HashMap<>(nodeMap) : new HashMap<>();
    }

    /**
     * 获取根节点列表
     */
    public List<TableNode> getRootNodes() {
        return new ArrayList<>(rootNodes);
    }

    /**
     * 根据表名获取节点。
     * 兼容 canonical key（owner.table）和裸表名两种查找方式。
     */
    public TableNode getNode(String tableName) {
        if (tableName == null) {
            return null;
        }
        String key = tableName.toLowerCase();
        TableNode node = nodeMap.get(key);
        if (node != null) {
            return node;
        }
        // 裸表名回退：尝试在 nodeMap 中找 *.tableName 的匹配
        if (key.indexOf('.') < 0) {
            for (Map.Entry<String, TableNode> entry : nodeMap.entrySet()) {
                String k = entry.getKey();
                int dot = k.indexOf('.');
                if (dot >= 0 && k.substring(dot + 1).equals(key)) {
                    return entry.getValue();
                }
            }
        }
        return null;
    }

    /**
     * 获取所有节点
     */
    public Collection<TableNode> getAllNodes() {
        return new ArrayList<>(nodeMap.values());
    }

    /**
     * 验证拓扑图完整性（检测循环依赖）
     * @throws IllegalStateException 如果存在循环依赖
     */
    public void validate() {
        Set<String> visited = new HashSet<>();
        Set<String> visiting = new HashSet<>();
        List<String> cyclePath = new ArrayList<>();

        for (TableNode root : rootNodes) {
            if (hasCycle(root, visited, visiting, cyclePath)) {
                throw new IllegalStateException("检测到循环依赖: " + String.join(" -> ", cyclePath));
            }
        }

        // 检查是否有未访问的节点（孤立节点）
        Set<String> allTableNames = new HashSet<>();
        for (TableNode node : nodeMap.values()) {
            allTableNames.add(node.getTableName().toLowerCase());
        }
        
        if (visited.size() < allTableNames.size()) {
            Set<String> unvisited = new HashSet<>(allTableNames);
            unvisited.removeAll(visited);
            logger.warn("发现未访问的节点（可能是孤立节点）: {}", unvisited);
        }
    }

    /**
     * 获取正向拓扑层级（父 -> 子）。
     * 每层内的表互不依赖，可并行执行。
     * 用于装载阶段。
     */
    public List<List<String>> getLevels() {
        List<List<String>> levels = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        Queue<TableNode> queue = new LinkedList<>();

        for (TableNode root : rootNodes) {
            queue.add(root);
            visited.add(root.getTableName().toLowerCase());
        }
        // 也加入无依赖的孤立节点
        for (TableNode node : nodeMap.values()) {
            String key = node.getTableName().toLowerCase();
            if (!visited.contains(key) && node.getDependencies().isEmpty()) {
                queue.add(node);
                visited.add(key);
            }
        }

        while (!queue.isEmpty()) {
            int size = queue.size();
            List<String> level = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                TableNode node = queue.poll();
                level.add(node.getTableName());
                for (TableNode child : node.getChildren()) {
                    String childKey = child.getTableName().toLowerCase();
                    if (!visited.contains(childKey)) {
                        visited.add(childKey);
                        queue.add(child);
                    }
                }
            }
            levels.add(level);
        }

        // 追加未被拓扑覆盖的表（无依赖关系的独立表）
        for (TableNode node : nodeMap.values()) {
            if (!visited.contains(node.getTableName().toLowerCase())) {
                levels.add(Collections.singletonList(node.getTableName()));
                visited.add(node.getTableName().toLowerCase());
            }
        }
        return levels;
    }

    /**
     * 获取反向拓扑层级（子 -> 父）。
     * 用于清空阶段。
     */
    public List<List<String>> getReverseLevels() {
        List<List<String>> forward = getLevels();
        List<List<String>> reversed = new ArrayList<>();
        for (int i = forward.size() - 1; i >= 0; i--) {
            reversed.add(forward.get(i));
        }
        return reversed;
    }

    /**
     * 使用DFS检测循环依赖
     */
    private boolean hasCycle(TableNode node, Set<String> visited, Set<String> visiting, List<String> cyclePath) {
        String tableName = node.getTableName().toLowerCase();
        
        if (visiting.contains(tableName)) {
            // 发现循环
            cyclePath.add(tableName);
            return true;
        }
        
        if (visited.contains(tableName)) {
            return false;
        }

        visiting.add(tableName);
        cyclePath.add(tableName);

        for (TableNode child : node.getChildren()) {
            if (hasCycle(child, visited, visiting, cyclePath)) {
                return true;
            }
        }

        visiting.remove(tableName);
        visited.add(tableName);
        cyclePath.remove(cyclePath.size() - 1);
        return false;
    }
}

