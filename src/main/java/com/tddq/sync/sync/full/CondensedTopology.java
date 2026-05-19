package com.tddq.sync.sync.full;

import com.tddq.sync.util.TarjanScc;

import java.util.*;

/**
 * SCC 收缩后的 DAG 分层拓扑。
 * - dagLevels: BFS 分层，每层内可并行
 * - cycleGroups: groupId → 组内 canonical key 列表（size > 1 或 self-loop）
 */
public class CondensedTopology {
    private final List<List<String>> dagLevels;
    private final Map<String, List<String>> cycleGroups;

    private CondensedTopology(List<List<String>> dagLevels,
                              Map<String, List<String>> cycleGroups) {
        this.dagLevels = dagLevels;
        this.cycleGroups = cycleGroups;
    }

    public List<List<String>> getDagLevels() { return dagLevels; }
    public Map<String, List<String>> getCycleGroups() { return cycleGroups; }

    public boolean isCycleGroup(String nodeId) {
        return cycleGroups.containsKey(nodeId);
    }

    public List<String> getGroupTables(String nodeId) {
        List<String> tables = cycleGroups.get(nodeId);
        return tables != null ? tables : Collections.singletonList(nodeId);
    }

    /**
     * 从依赖图构建 SCC 收缩 DAG。
     */
    public static CondensedTopology build(Map<String, Set<String>> allDependencies) {
        // 确保所有节点都在 graph 中（包括只作为 parent 出现的）
        Map<String, Set<String>> graph = new HashMap<>();
        for (Map.Entry<String, Set<String>> entry : allDependencies.entrySet()) {
            graph.computeIfAbsent(entry.getKey(), k -> new HashSet<>())
                    .addAll(entry.getValue());
            for (String parent : entry.getValue()) {
                graph.computeIfAbsent(parent, k -> new HashSet<>());
            }
        }

        // Tarjan SCC
        List<List<String>> sccGroups = TarjanScc.find(graph);

        // 建立 node → sccId 映射
        Map<String, String> nodeToSccId = new HashMap<>();
        Map<String, List<String>> cycleGroups = new LinkedHashMap<>();

        for (List<String> scc : sccGroups) {
            boolean isCycle = scc.size() > 1 || hasSelfLoop(scc.get(0), graph);
            String sccId;
            if (isCycle) {
                sccId = "cycle_" + scc.get(0);
                cycleGroups.put(sccId, new ArrayList<>(scc));
            } else {
                sccId = scc.get(0);
            }
            for (String node : scc) {
                nodeToSccId.put(node, sccId);
            }
        }

        // 构建收缩 DAG 邻接表
        Map<String, Set<String>> condensedGraph = new HashMap<>();
        Set<String> allSccIds = new LinkedHashSet<>(nodeToSccId.values());
        for (String id : allSccIds) {
            condensedGraph.put(id, new HashSet<>());
        }
        for (Map.Entry<String, Set<String>> entry : graph.entrySet()) {
            String fromScc = nodeToSccId.get(entry.getKey());
            for (String to : entry.getValue()) {
                String toScc = nodeToSccId.get(to);
                if (toScc != null && !fromScc.equals(toScc)) {
                    condensedGraph.get(fromScc).add(toScc);
                }
            }
        }

        // BFS 分层（Kahn 算法）
        Map<String, Integer> inDegree = new HashMap<>();
        for (String id : allSccIds) { inDegree.put(id, 0); }
        for (Map.Entry<String, Set<String>> entry : condensedGraph.entrySet()) {
            for (String to : entry.getValue()) {
                inDegree.put(to, inDegree.get(to) + 1);
            }
        }

        Queue<String> queue = new LinkedList<>();
        for (String id : allSccIds) {
            if (inDegree.get(id) == 0) { queue.add(id); }
        }

        List<List<String>> dagLevels = new ArrayList<>();
        while (!queue.isEmpty()) {
            int size = queue.size();
            List<String> level = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                String current = queue.poll();
                level.add(current);
                for (String neighbor : condensedGraph.getOrDefault(current,
                        Collections.<String>emptySet())) {
                    int newDeg = inDegree.get(neighbor) - 1;
                    inDegree.put(neighbor, newDeg);
                    if (newDeg == 0) { queue.add(neighbor); }
                }
            }
            dagLevels.add(level);
        }

        return new CondensedTopology(dagLevels, cycleGroups);
    }

    private static boolean hasSelfLoop(String node, Map<String, Set<String>> graph) {
        Set<String> neighbors = graph.get(node);
        return neighbors != null && neighbors.contains(node);
    }
}
