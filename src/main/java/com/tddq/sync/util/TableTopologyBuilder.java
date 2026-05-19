package com.tddq.sync.util;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.config.TableDependencyXmlParser;
import com.tddq.sync.sync.full.FkRule;
import com.tddq.sync.sync.full.FkRuleMatcher;
import com.tddq.sync.sync.full.FkRuleParser;
import com.tddq.sync.sync.full.ForeignKeySnapshot;
import com.tddq.sync.sync.full.RuleScope;
import com.tddq.sync.sync.full.SystemEventReporter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * 表拓扑图构建器（Builder 模式）
 * 负责构建表依赖关系的拓扑图
 */
public class TableTopologyBuilder {
    private static final Logger logger = LoggerFactory.getLogger(TableTopologyBuilder.class);

    private List<String> tables;
    private TableDependencyResolver dependencyResolver;
    private TableDependencyXmlParser.TableConfigResult config;
    private ForeignKeySnapshot snapshot;
    private SystemEventReporter reporter = SystemEventReporter.NOOP;

    public TableTopologyBuilder withTables(List<String> tables) {
        this.tables = tables != null ? new ArrayList<>(tables) : new ArrayList<>();
        return this;
    }

    public TableTopologyBuilder withDependencyResolver(TableDependencyResolver resolver) {
        this.dependencyResolver = resolver;
        return this;
    }

    public TableTopologyBuilder withConfig(TableDependencyXmlParser.TableConfigResult config) {
        this.config = config;
        return this;
    }

    public TableTopologyBuilder withSnapshot(ForeignKeySnapshot snapshot) {
        this.snapshot = snapshot;
        return this;
    }

    public TableTopologyBuilder withReporter(SystemEventReporter reporter) {
        this.reporter = reporter != null ? reporter : SystemEventReporter.NOOP;
        return this;
    }

    /**
     * 构建拓扑图。
     * 根据 topologySource 配置选择数据源：
     * - xml_only: 仅 XML 依赖（旧行为兼容）
     * - db_only:  仅 DB FK，失败则 fail-fast
     * - union:    XML ∪ DB FK，DB FK 失败则降级 XML + reporter 上报
     */
    public TableTopology build() {
        if (tables == null || tables.isEmpty()) {
            logger.warn("表列表为空，返回空拓扑图");
            return new TableTopology(new ArrayList<>(), new HashMap<>());
        }

        SyncConfig syncConfig = SyncConfig.getInstance();
        String topologySource = syncConfig.getTopologySource();
        if (topologySource == null) { topologySource = "union"; }
        topologySource = topologySource.trim().toLowerCase();
        String defaultOwner = syncConfig.getDefaultOwner();
        Set<String> ignoreRules = syncConfig.getTopologyIgnoreRules();
        Set<FkRule> parsedIgnoreRules = FkRuleParser.parse(ignoreRules, RuleScope.TOPOLOGY_IGNORE);

        // 转换为小写并去重，同时保留原始表名映射
        Set<String> tableSet = new HashSet<>();
        Map<String, String> lowerToOriginal = new HashMap<>();
        for (String table : tables) {
            String lower = table.trim().toLowerCase();
            tableSet.add(lower);
            lowerToOriginal.put(lower, table.trim());
        }

        // 按 topologySource 获取依赖
        Map<String, Set<String>> allDependencies;
        if ("db_only".equals(topologySource)) {
            allDependencies = extractDbFkDependencies(tableSet, defaultOwner, parsedIgnoreRules);
            if (allDependencies == null) {
                throw new IllegalStateException("db_only 模式下 DB FK 查询失败，阻断启动");
            }
        } else if ("union".equals(topologySource)) {
            Map<String, Set<String>> xmlDeps = loadXmlDependenciesAsCanonicalKey(defaultOwner);
            Map<String, Set<String>> dbDeps = extractDbFkDependencies(tableSet, defaultOwner, parsedIgnoreRules);
            if (dbDeps == null) {
                logger.warn("union 模式下 DB FK 查询失败，降级为仅 XML 依赖");
                reporter.addSystemViolation("DB_FK_FALLBACK",
                        "DB FK 查询失败，降级为 XML-only 拓扑");
                allDependencies = xmlDeps;
            } else {
                allDependencies = mergeDependencies(xmlDeps, dbDeps);
            }
        } else {
            // xml_only（默认）
            allDependencies = new HashMap<>();
            if (dependencyResolver != null) {
                allDependencies = dependencyResolver.getDependencies();
            }
        }

        // 构建拓扑图节点
        Set<String> configuredTables = new HashSet<>(allDependencies.keySet());
        Set<String> baseTableSet = new HashSet<>();
        for (String ct : configuredTables) {
            if (tableSet.contains(ct)) {
                baseTableSet.add(ct);
            }
        }

        Map<String, TableNode> nodeMap = new HashMap<>();
        for (String table : baseTableSet) {
            String originalTableName = lowerToOriginal.get(table);
            if (originalTableName == null) { originalTableName = table; }
            TableNode node = createNode(originalTableName, table, tableSet, lowerToOriginal);
            nodeMap.put(table, node);
        }
        buildParentChildRelationships(nodeMap, baseTableSet, allDependencies);

        for (String table : tableSet) {
            if (nodeMap.containsKey(table)) { continue; }
            String originalTableName = lowerToOriginal.get(table);
            if (originalTableName == null) { originalTableName = table; }
            TableNode newNode = createNode(originalTableName, table, tableSet, lowerToOriginal);
            nodeMap.put(table, newNode);
        }
        buildParentChildRelationships(nodeMap, tableSet, allDependencies);

        List<TableNode> rootNodes = identifyRootNodes(nodeMap, tableSet);
        logger.info("拓扑图构建完成 [source={}]，共 {} 个节点，{} 个根节点",
                topologySource, nodeMap.size(), rootNodes.size());

        TableTopology topology = new TableTopology(rootNodes, nodeMap);
        topology.validate();
        return topology;
    }

    private Map<String, Set<String>> loadXmlDependenciesAsCanonicalKey(String defaultOwner) {
        if (dependencyResolver == null) {
            return new HashMap<>();
        }
        return dependencyResolver.getDependenciesAsCanonicalKey(defaultOwner);
    }

    private Map<String, Set<String>> extractDbFkDependencies(Set<String> tableSet,
                                                              String defaultOwner,
                                                              Set<FkRule> ignoreRules) {
        if (snapshot == null) {
            return null;
        }
        Map<String, Set<String>> deps = new HashMap<>();
        Set<String> canonicalTableSet = normalizeAsCanonicalKeys(tableSet, defaultOwner);
        for (String childKey : canonicalTableSet) {
            for (ForeignKeySnapshot.Edge edge : snapshot.getParentsOf(childKey)) {
                String parentKey = edge.parentKey();
                if (!canonicalTableSet.contains(parentKey)) {
                    continue;
                }
                if (FkRuleMatcher.hit(ignoreRules, childKey, parentKey, RuleScope.TOPOLOGY_IGNORE)) {
                    logger.debug("拓扑忽略规则命中: {} -> {}", childKey, parentKey);
                    continue;
                }
                deps.computeIfAbsent(childKey, k -> new HashSet<>()).add(parentKey);
            }
        }
        return deps;
    }

    private Map<String, Set<String>> mergeDependencies(Map<String, Set<String>> a,
                                                        Map<String, Set<String>> b) {
        Map<String, Set<String>> merged = new HashMap<>(a);
        for (Map.Entry<String, Set<String>> entry : b.entrySet()) {
            merged.computeIfAbsent(entry.getKey(), k -> new HashSet<>()).addAll(entry.getValue());
        }
        return merged;
    }

    private Set<String> normalizeAsCanonicalKeys(Set<String> tables, String defaultOwner) {
        Set<String> result = new LinkedHashSet<>();
        String owner = (defaultOwner == null || defaultOwner.trim().isEmpty())
                ? "" : defaultOwner.trim().toLowerCase();
        for (String t : tables) {
            String trimmed = t.trim().toLowerCase();
            if (trimmed.indexOf('.') >= 0) {
                result.add(trimmed);
            } else if (!owner.isEmpty()) {
                result.add(owner + "." + trimmed);
            } else {
                result.add(trimmed);
            }
        }
        return result;
    }

    /**
     * 创建表节点
     */
    private TableNode createNode(String originalTableName, String table, Set<String> tableSet,
                                  Map<String, String> lowerToOriginal) {
        TableNode.Builder builder = new TableNode.Builder()
                .tableName(originalTableName);

        // 从配置中获取同步策略、排序字段和启用状态
        if (config != null) {
            String syncStrategy = config.getSyncStrategy(originalTableName);
            if (syncStrategy != null) {
                builder.syncStrategy(syncStrategy);
            }

            String orderBy = config.getOrderByColumn(originalTableName);
            if (orderBy != null) {
                builder.orderBy(orderBy);
            }

            Boolean enable = config.getEnable(originalTableName);
            if (enable != null) {
                builder.enable(enable);
            }
        }

        // 从依赖解析器获取依赖关系
        Set<String> dependencies = new HashSet<>();
        if (dependencyResolver != null) {
            Map<String, Set<String>> allDependencies = dependencyResolver.getDependencies();
            Set<String> tableDeps = allDependencies.get(table);
            if (tableDeps != null) {
                for (String dep : tableDeps) {
                    if (tableSet.contains(dep)) {
                        dependencies.add(dep);
                    }
                }
            }
        }

        builder.dependencies(dependencies);
        return builder.build();
    }

    /**
     * 构建节点之间的父子关系
     */
    private void buildParentChildRelationships(Map<String, TableNode> nodeMap, Set<String> tableSet,
                                                Map<String, Set<String>> allDependencies) {
        // 先清空所有节点的子节点列表，避免重复添加
        for (TableNode node : nodeMap.values()) {
            node.clearChildren();
        }
        
        // 重新构建所有父子关系
        for (TableNode node : nodeMap.values()) {
            String tableName = node.getTableName().toLowerCase();

            // 查找所有依赖该表的表（即该表的子节点）
            for (Map.Entry<String, Set<String>> entry : allDependencies.entrySet()) {
                String dependentTable = entry.getKey().toLowerCase(); // 确保小写
                Set<String> deps = entry.getValue();

                // 确保依赖关系中的表名也是小写的
                if (deps.contains(tableName) && tableSet.contains(dependentTable)) {
                    TableNode childNode = nodeMap.get(dependentTable);
                    if (childNode != null) {
                        node.addChild(childNode);
                        logger.debug("建立父子关系: {} -> {}", tableName, dependentTable);
                    } else {
                        logger.warn("未找到子节点: {} (依赖父节点: {})", dependentTable, tableName);
                    }
                }
            }
        }
        
        // 统计父子关系数量
        int totalChildren = 0;
        for (TableNode node : nodeMap.values()) {
            totalChildren += node.getChildren().size();
        }
        logger.debug("构建父子关系完成，共 {} 个节点，{} 个父子关系", nodeMap.size(), totalChildren);
    }

    /**
     * 识别根节点（排除那些是子节点的节点）
     */
    private List<TableNode> identifyRootNodes(Map<String, TableNode> nodeMap, Set<String> tableSet) {
        // 先标记所有子节点（被其他节点作为子节点的节点）
        Set<String> childNodeSet = new HashSet<>();
        for (TableNode node : nodeMap.values()) {
            for (TableNode child : node.getChildren()) {
                childNodeSet.add(child.getTableName().toLowerCase());
            }
        }

        // 识别根节点：没有依赖且不是子节点的节点
        List<TableNode> rootNodes = new ArrayList<>();
        for (TableNode node : nodeMap.values()) {
            String tableName = node.getTableName().toLowerCase();
            // 是根节点的条件：1. 没有依赖或依赖不在列表中 2. 不是其他节点的子节点
            if (node.isRoot(tableSet) && !childNodeSet.contains(tableName)) {
                rootNodes.add(node);
            }
        }

        return rootNodes;
    }
}


