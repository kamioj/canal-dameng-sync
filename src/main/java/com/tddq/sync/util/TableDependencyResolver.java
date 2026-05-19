package com.tddq.sync.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * 表依赖关系解析器
 * 根据表之间的依赖关系进行拓扑排序，确保依赖表先于被依赖表执行
 */
public class TableDependencyResolver {
    private static final Logger logger = LoggerFactory.getLogger(TableDependencyResolver.class);
    
    private final Map<String, Set<String>> dependencies; // 表 -> 依赖的表集合
    private final Map<String, Set<String>> dependents;   // 表 -> 依赖该表的表集合
    
    public TableDependencyResolver() {
        this.dependencies = new HashMap<>();
        this.dependents = new HashMap<>();
    }
    
    /**
     * 添加依赖关系
     * @param table 表名
     * @param dependsOn 该表依赖的表（可以是多个，用逗号分隔）
     */
    public void addDependency(String table, String dependsOn) {
        if (table == null || table.trim().isEmpty()) {
            return;
        }
        table = table.trim().toLowerCase();
        
        if (dependsOn == null || dependsOn.trim().isEmpty()) {
            return;
        }
        
        // 初始化集合
        dependencies.putIfAbsent(table, new HashSet<>());
        dependents.putIfAbsent(table, new HashSet<>());
        
        // 解析依赖的表列表（支持逗号分隔）
        String[] dependentTables = dependsOn.split(",");
        for (String dependentTable : dependentTables) {
            String depTable = dependentTable.trim().toLowerCase();
            if (depTable.isEmpty()) {
                continue;
            }
            
            // 添加依赖关系：table 依赖 depTable
            dependencies.get(table).add(depTable);
            
            // 初始化被依赖表的集合
            dependents.putIfAbsent(depTable, new HashSet<>());
            // 添加反向关系：depTable 被 table 依赖
            dependents.get(depTable).add(table);
        }
    }
    
    /**
     * 对表列表进行拓扑排序
     * 返回排序后的表列表，依赖的表会排在前面
     * 
     * @param tables 需要排序的表列表
     * @return 排序后的表列表
     * @throws IllegalStateException 如果存在循环依赖
     */
    public List<String> topologicalSort(List<String> tables) {
        if (tables == null || tables.isEmpty()) {
            return new ArrayList<>();
        }
        
        // 转换为小写并去重
        Set<String> tableSet = new HashSet<>();
        Map<String, String> lowerToOriginal = new HashMap<>();
        for (String table : tables) {
            String lower = table.trim().toLowerCase();
            tableSet.add(lower);
            lowerToOriginal.put(lower, table.trim());
        }
        
        // 如果没有配置依赖关系，直接返回原列表
        if (dependencies.isEmpty()) {
            logger.info("未配置表依赖关系，使用原始表顺序");
            return new ArrayList<>(tables);
        }
        
        // 构建入度映射（每个表被多少个表依赖）
        Map<String, Integer> inDegree = new HashMap<>();
        for (String table : tableSet) {
            inDegree.put(table, 0);
        }
        
        // 计算入度
        for (String table : tableSet) {
            Set<String> deps = dependencies.get(table);
            if (deps != null) {
                for (String dep : deps) {
                    if (tableSet.contains(dep)) {
                        inDegree.put(table, inDegree.get(table) + 1);
                    }
                }
            }
        }
        
        // 拓扑排序：Kahn 算法
        Queue<String> queue = new LinkedList<>();
        List<String> result = new ArrayList<>();
        
        // 找到所有入度为 0 的表（没有依赖或依赖的表不在列表中）
        for (String table : tableSet) {
            if (inDegree.get(table) == 0) {
                queue.offer(table);
            }
        }
        
        while (!queue.isEmpty()) {
            String current = queue.poll();
            result.add(lowerToOriginal.get(current));
            
            // 减少依赖该表的表的入度
            Set<String> deps = dependents.get(current);
            if (deps != null) {
                for (String dependent : deps) {
                    if (tableSet.contains(dependent)) {
                        int newInDegree = inDegree.get(dependent) - 1;
                        inDegree.put(dependent, newInDegree);
                        if (newInDegree == 0) {
                            queue.offer(dependent);
                        }
                    }
                }
            }
        }
        
        // 检查是否存在循环依赖
        if (result.size() < tableSet.size()) {
            // 找出未排序的表（可能存在循环依赖）
            Set<String> unsorted = new HashSet<>(tableSet);
            for (String sorted : result) {
                unsorted.remove(sorted.toLowerCase());
            }
            throw new IllegalStateException("检测到循环依赖或配置错误，以下表无法排序: " + unsorted);
        }
        
        // 将未在依赖关系中的表添加到结果末尾（保持原有顺序）
        for (String table : tables) {
            String trimmed = table.trim();
            if (!result.contains(trimmed)) {
                result.add(trimmed);
            }
        }
        
        logger.info("表依赖排序完成，排序结果: {}", result);
        return result;
    }
    
    /**
     * 获取表的依赖关系信息（用于调试）
     */
    public Map<String, Set<String>> getDependencies() {
        Map<String, Set<String>> result = new HashMap<>();
        for (Map.Entry<String, Set<String>> entry : dependencies.entrySet()) {
            result.put(entry.getKey(), new HashSet<>(entry.getValue()));
        }
        return result;
    }

    /**
     * 获取依赖关系，表名转为 canonical key（owner.table）格式。
     * 裸表名自动补 defaultOwner 前缀。
     */
    public Map<String, Set<String>> getDependenciesAsCanonicalKey(String defaultOwner) {
        String owner = (defaultOwner == null || defaultOwner.trim().isEmpty())
                ? "" : defaultOwner.trim().toLowerCase();
        Map<String, Set<String>> result = new HashMap<>();
        for (Map.Entry<String, Set<String>> entry : dependencies.entrySet()) {
            String childKey = toCanonical(entry.getKey(), owner);
            Set<String> parents = new HashSet<>();
            for (String parent : entry.getValue()) {
                parents.add(toCanonical(parent, owner));
            }
            Set<String> existing = result.get(childKey);
            if (existing != null) {
                existing.addAll(parents);
            } else {
                result.put(childKey, parents);
            }
        }
        return result;
    }

    private String toCanonical(String name, String defaultOwner) {
        if (name == null) { return ""; }
        String trimmed = name.trim().toLowerCase();
        int dot = trimmed.indexOf('.');
        if (dot >= 0) {
            return trimmed;
        }
        if (defaultOwner.isEmpty()) {
            return trimmed;
        }
        return defaultOwner + "." + trimmed;
    }
}

