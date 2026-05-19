package com.tddq.sync.util;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 表节点数据模型
 * 表示拓扑图中的表节点，包含表名、同步策略、排序字段、依赖关系和子节点信息
 */
public class TableNode {
    private final String tableName;
    private final String syncStrategy;
    private final String orderBy;
    private final boolean enable;
    private final List<TableNode> children;
    private final Set<String> dependencies;

    private TableNode(Builder builder) {
        this.tableName = builder.tableName;
        this.syncStrategy = builder.syncStrategy != null ? builder.syncStrategy : "ALL";
        this.orderBy = builder.orderBy;
        this.enable = builder.enable;
        this.children = new ArrayList<>();
        this.dependencies = new HashSet<>(builder.dependencies);
    }

    public String getTableName() {
        return tableName;
    }

    public String getSyncStrategy() {
        return syncStrategy;
    }

    public String getOrderBy() {
        return orderBy;
    }

    public boolean isEnable() {
        return enable;
    }

    public List<TableNode> getChildren() {
        return new ArrayList<>(children);
    }

    public Set<String> getDependencies() {
        return new HashSet<>(dependencies);
    }

    /**
     * 添加子节点（依赖该表的表）
     */
    void addChild(TableNode child) {
        if (child != null && !children.contains(child)) {
            children.add(child);
        }
    }

    /**
     * 清空所有子节点（用于重新构建父子关系）
     */
    void clearChildren() {
        children.clear();
    }

    /**
     * 判断是否为根节点（没有依赖或依赖的表不在列表中）
     */
    boolean isRoot(Set<String> tableSet) {
        if (dependencies.isEmpty()) {
            return true;
        }
        for (String dep : dependencies) {
            if (tableSet.contains(dep)) {
                return false;
            }
        }
        return true;
    }

    public static class Builder {
        private String tableName;
        private String syncStrategy;
        private String orderBy;
        private boolean enable = true;
        private Set<String> dependencies = new HashSet<>();

        public Builder tableName(String tableName) {
            this.tableName = tableName;
            return this;
        }

        public Builder syncStrategy(String syncStrategy) {
            this.syncStrategy = syncStrategy;
            return this;
        }

        public Builder orderBy(String orderBy) {
            this.orderBy = orderBy;
            return this;
        }

        public Builder enable(boolean enable) {
            this.enable = enable;
            return this;
        }

        public Builder dependencies(Set<String> dependencies) {
            this.dependencies = dependencies != null ? new HashSet<>(dependencies) : new HashSet<>();
            return this;
        }

        public Builder addDependency(String dependency) {
            if (dependency != null && !dependency.trim().isEmpty()) {
                this.dependencies.add(dependency.trim().toLowerCase());
            }
            return this;
        }

        public TableNode build() {
            if (tableName == null || tableName.trim().isEmpty()) {
                throw new IllegalArgumentException("表名不能为空");
            }
            return new TableNode(this);
        }
    }
}

