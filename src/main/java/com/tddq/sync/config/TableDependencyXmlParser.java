package com.tddq.sync.config;

import com.tddq.sync.util.TableDependencyResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 表依赖关系和排序字段XML配置解析器
 * 从XML文件中读取表依赖关系配置和单量同步排序字段配置
 */
public class TableDependencyXmlParser {
    private static final Logger logger = LoggerFactory.getLogger(TableDependencyXmlParser.class);
    
    /**
     * 表配置解析结果
     * 包含依赖关系解析器、排序字段映射、同步策略映射和启用状态映射
     */
    public static class TableConfigResult {
        private final TableDependencyResolver dependencyResolver;
        private final Map<String, String> orderByColumns; // 表名 -> ORDER BY 子句
        private final Map<String, String> syncStrategies; // 表名 -> 同步策略 (ALL 或 single)
        private final Map<String, Boolean> enableFlags; // 表名 -> 是否启用 (true/false)
        
        public TableConfigResult(TableDependencyResolver dependencyResolver, Map<String, String> orderByColumns, Map<String, String> syncStrategies, Map<String, Boolean> enableFlags) {
            this.dependencyResolver = dependencyResolver;
            this.orderByColumns = Collections.unmodifiableMap(new HashMap<>(orderByColumns));
            this.syncStrategies = Collections.unmodifiableMap(new HashMap<>(syncStrategies));
            this.enableFlags = Collections.unmodifiableMap(new HashMap<>(enableFlags));
        }
        
        public TableDependencyResolver getDependencyResolver() {
            return dependencyResolver;
        }
        
        public Map<String, String> getOrderByColumns() {
            return orderByColumns;
        }
        
        public Map<String, String> getSyncStrategies() {
            return syncStrategies;
        }
        
        public String getOrderByColumn(String tableName) {
            if (tableName == null) {
                return null;
            }
            return orderByColumns.get(tableName.toLowerCase());
        }
        
        public String getSyncStrategy(String tableName) {
            if (tableName == null) {
                return null;
            }
            return syncStrategies.get(tableName.toLowerCase());
        }
        
        public Boolean getEnable(String tableName) {
            if (tableName == null) {
                return null;
            }
            return enableFlags.get(tableName.toLowerCase());
        }
    }
    
    /**
     * 从XML文件加载表依赖关系、排序字段和同步策略配置
     * @param xmlPath XML文件路径（相对于classpath）
     * @return TableConfigResult 实例，包含依赖关系解析器、排序字段映射和同步策略映射
     */
    public static TableConfigResult loadFromXml(String xmlPath) {
        TableDependencyResolver resolver = new TableDependencyResolver();
        Map<String, String> orderByColumns = new HashMap<>();
        Map<String, String> syncStrategies = new HashMap<>();
        Map<String, Boolean> enableFlags = new HashMap<>();
        
        if (xmlPath == null || xmlPath.trim().isEmpty()) {
            logger.warn("XML配置文件路径为空，跳过加载");
            return new TableConfigResult(resolver, orderByColumns, syncStrategies, enableFlags);
        }
        
        ClassLoader classLoader = TableDependencyXmlParser.class.getClassLoader();
        try (ConfigResourceLoader.ConfigResource resource =
                     ConfigResourceLoader.load(xmlPath, classLoader)) {
            if (resource == null) {
                logger.warn("未找到表依赖关系XML配置文件: {}，将使用空配置", xmlPath);
                return new TableConfigResult(resolver, orderByColumns, syncStrategies, enableFlags);
            }

            logger.info("加载表依赖 XML 配置来源: {}", resource.getDescription());
            
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            // 防止XXE攻击
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            
            DocumentBuilder builder = factory.newDocumentBuilder();
            Document document = builder.parse(resource.getInputStream());
            
            Element root = document.getDocumentElement();
            if (!"table-dependencies".equals(root.getNodeName())) {
                logger.error("XML根元素必须是 table-dependencies，实际为: {}", root.getNodeName());
                return new TableConfigResult(resolver, orderByColumns, syncStrategies, enableFlags);
            }
            
            NodeList tableNodes = root.getElementsByTagName("table");
            int count = 0;
            int strategyCount = 0;
            int enableCount = 0;
            
            for (int i = 0; i < tableNodes.getLength(); i++) {
                Node node = tableNodes.item(i);
                if (node.getNodeType() == Node.ELEMENT_NODE) {
                    Element tableElement = (Element) node;
                    String tableName = tableElement.getAttribute("name");
                    
                    if (tableName == null || tableName.trim().isEmpty()) {
                        logger.warn("发现空的表名配置，跳过");
                        continue;
                    }
                    
                    // 解析 enable 属性（默认为 true，只有明确设置为 false 时才记录）
                    String enableAttr = tableElement.getAttribute("enable");
                    if (enableAttr != null && !enableAttr.trim().isEmpty()) {
                        String enableValue = enableAttr.trim().toLowerCase();
                        if ("false".equals(enableValue) || "0".equals(enableValue)) {
                            enableFlags.put(tableName.toLowerCase(), false);
                            enableCount++;
                            logger.debug("加载表启用状态配置: {} -> false", tableName);
                        } else if ("true".equals(enableValue) || "1".equals(enableValue)) {
                            enableFlags.put(tableName.toLowerCase(), true);
                            enableCount++;
                            logger.debug("加载表启用状态配置: {} -> true", tableName);
                        }
                    }
                    
                    // 解析依赖关系：优先从 <depends> 父标签下查找，向后兼容直接查找
                    int dependencyCount = 0;
                    NodeList dependsNodes = tableElement.getElementsByTagName("depends");
                    if (dependsNodes.getLength() > 0) {
                        // 新格式：从 <depends> 父标签下查找 <depends-on>
                        Element dependsElement = (Element) dependsNodes.item(0);
                        NodeList dependsOnNodes = dependsElement.getElementsByTagName("depends-on");
                        for (int j = 0; j < dependsOnNodes.getLength(); j++) {
                            Node dependsOnNode = dependsOnNodes.item(j);
                            if (dependsOnNode.getNodeType() == Node.ELEMENT_NODE) {
                                Element dependsOnElement = (Element) dependsOnNode;
                                String dependsOn = dependsOnElement.getTextContent();
                                
                                if (dependsOn != null && !dependsOn.trim().isEmpty()) {
                                    String tableNameDependsOn = dependsOn.trim();
                                    resolver.addDependency(tableName, tableNameDependsOn);
                                    dependencyCount++;
                                    logger.debug("加载表依赖关系: {} 依赖 {}", tableName, tableNameDependsOn);
                                }
                            }
                        }
                    } else {
                        // 向后兼容：直接查找 <depends-on> 元素
                        NodeList dependsOnNodes = tableElement.getElementsByTagName("depends-on");
                        for (int j = 0; j < dependsOnNodes.getLength(); j++) {
                            Node dependsOnNode = dependsOnNodes.item(j);
                            if (dependsOnNode.getNodeType() == Node.ELEMENT_NODE) {
                                Element dependsOnElement = (Element) dependsOnNode;
                                String dependsOn = dependsOnElement.getTextContent();
                                
                                if (dependsOn != null && !dependsOn.trim().isEmpty()) {
                                    String tableNameDependsOn = dependsOn.trim();
                                    resolver.addDependency(tableName, tableNameDependsOn);
                                    dependencyCount++;
                                    logger.debug("加载表依赖关系: {} 依赖 {}", tableName, tableNameDependsOn);
                                }
                            }
                        }
                    }
                    
                    // 解析同步配置：优先从 <sync> 父标签下查找，向后兼容直接查找
                    NodeList syncNodes = tableElement.getElementsByTagName("sync");
                    if (syncNodes.getLength() > 0) {
                        // 新格式：从 <sync> 父标签下查找 <order-by> 和 <strategy>
                        Element syncElement = (Element) syncNodes.item(0);
                        
                        // 解析 order-by
                        NodeList orderByNodes = syncElement.getElementsByTagName("order-by");
                        if (orderByNodes.getLength() > 0) {
                            Node orderByNode = orderByNodes.item(0);
                            if (orderByNode.getNodeType() == Node.ELEMENT_NODE) {
                                Element orderByElement = (Element) orderByNode;
                                String orderBy = orderByElement.getTextContent();
                                
                                if (orderBy != null && !orderBy.trim().isEmpty()) {
                                    String orderByClause = orderBy.trim();
                                    orderByColumns.put(tableName.toLowerCase(), orderByClause);
                                    logger.debug("加载表排序字段配置: {} -> {}", tableName, orderByClause);
                                }
                            }
                        }
                        
                        // 解析 strategy
                        NodeList strategyNodes = syncElement.getElementsByTagName("strategy");
                        if (strategyNodes.getLength() > 0) {
                            Node strategyNode = strategyNodes.item(0);
                            if (strategyNode.getNodeType() == Node.ELEMENT_NODE) {
                                Element strategyElement = (Element) strategyNode;
                                String strategy = strategyElement.getTextContent();
                                
                                if (strategy != null && !strategy.trim().isEmpty()) {
                                    String strategyValue = strategy.trim().toUpperCase();
                                    // 验证策略值：ALL 或 SINGLE
                                    if ("ALL".equals(strategyValue) || "SINGLE".equals(strategyValue)) {
                                        syncStrategies.put(tableName.toLowerCase(), strategyValue);
                                        strategyCount++;
                                        logger.debug("加载表同步策略配置: {} -> {}", tableName, strategyValue);
                                    } else {
                                        logger.warn("表 {} 的同步策略配置无效: {}，应为 ALL 或 single，忽略", tableName, strategy);
                                    }
                                }
                            }
                        }
                    } else {
                        // 向后兼容：直接查找 <order-by> 元素
                        NodeList orderByNodes = tableElement.getElementsByTagName("order-by");
                        if (orderByNodes.getLength() > 0) {
                            Node orderByNode = orderByNodes.item(0);
                            if (orderByNode.getNodeType() == Node.ELEMENT_NODE) {
                                Element orderByElement = (Element) orderByNode;
                                String orderBy = orderByElement.getTextContent();
                                
                                if (orderBy != null && !orderBy.trim().isEmpty()) {
                                    String orderByClause = orderBy.trim();
                                    orderByColumns.put(tableName.toLowerCase(), orderByClause);
                                    logger.debug("加载表排序字段配置: {} -> {}", tableName, orderByClause);
                                }
                            }
                        }
                    }
                    
                    if (dependencyCount > 0) {
                        count++;
                        logger.debug("表 {} 共加载 {} 个依赖关系", tableName, dependencyCount);
                    } else {
                        logger.debug("表 {} 未配置依赖关系", tableName);
                    }
                }
            }
            
            logger.info("成功从XML文件加载 {} 个表的依赖关系配置，{} 个表的排序字段配置，{} 个表的同步策略配置，{} 个表的启用状态配置", 
                    count, orderByColumns.size(), strategyCount, enableCount);
            
        } catch (IOException e) {
            logger.error("读取表依赖关系XML配置文件失败: " + xmlPath, e);
        } catch (Exception e) {
            logger.error("解析表依赖关系XML配置文件失败: " + xmlPath, e);
            // 返回空的resolver，而不是抛出异常，允许系统继续运行
        }
        
        return new TableConfigResult(resolver, orderByColumns, syncStrategies, enableFlags);
    }
    
    /**
     * 从XML文件加载表依赖关系（向后兼容方法）
     * @param xmlPath XML文件路径（相对于classpath）
     * @return TableDependencyResolver 实例
     * @deprecated 使用 loadFromXml 方法获取 TableConfigResult，包含更多配置信息
     */
    @Deprecated
    public static TableDependencyResolver loadDependenciesFromXml(String xmlPath) {
        return loadFromXml(xmlPath).getDependencyResolver();
    }
}

