package com.tddq.sync.sync.full;

import java.util.*;

public final class ForeignKeySnapshot {
    private static final ForeignKeySnapshot EMPTY =
            new ForeignKeySnapshot(Collections.<String, List<Edge>>emptyMap(),
                    Collections.<String, List<Edge>>emptyMap(),
                    Collections.<String>emptySet());

    private final Map<String, List<Edge>> byParentKey;
    private final Map<String, List<Edge>> byChildKey;
    private final Set<String> inScopeEdgeSet;

    ForeignKeySnapshot(Map<String, List<Edge>> byParentKey,
                       Map<String, List<Edge>> byChildKey,
                       Set<String> inScopeEdgeSet) {
        this.byParentKey = freeze(byParentKey);
        this.byChildKey = freeze(byChildKey);
        this.inScopeEdgeSet = Collections.unmodifiableSet(new LinkedHashSet<>(inScopeEdgeSet));
    }

    public static ForeignKeySnapshot empty() {
        return EMPTY;
    }

    public List<Edge> getChildrenOf(String parentKey) {
        List<Edge> edges = byParentKey.get(parentKey);
        return edges != null ? edges : Collections.<Edge>emptyList();
    }

    public List<Edge> getParentsOf(String childKey) {
        List<Edge> edges = byChildKey.get(childKey);
        return edges != null ? edges : Collections.<Edge>emptyList();
    }

    public boolean hasEdge(String childKey, String parentKey) {
        return inScopeEdgeSet.contains(edgeKey(childKey, parentKey));
    }

    public static String edgeKey(String childKey, String parentKey) {
        return childKey + "->" + parentKey;
    }

    private static Map<String, List<Edge>> freeze(Map<String, List<Edge>> source) {
        Map<String, List<Edge>> result = new HashMap<>();
        for (Map.Entry<String, List<Edge>> entry : source.entrySet()) {
            result.put(entry.getKey(), Collections.unmodifiableList(new ArrayList<>(entry.getValue())));
        }
        return Collections.unmodifiableMap(result);
    }

    public static final class Edge {
        public final String childOwner;
        public final String childTable;
        public final String parentOwner;
        public final String parentTable;
        public final String constraintName;
        public final String deleteRule;

        public Edge(String childOwner, String childTable,
             String parentOwner, String parentTable,
             String constraintName, String deleteRule) {
            this.childOwner = childOwner;
            this.childTable = childTable;
            this.parentOwner = parentOwner;
            this.parentTable = parentTable;
            this.constraintName = constraintName;
            this.deleteRule = deleteRule;
        }

        public String childKey() {
            return childOwner + "." + childTable;
        }

        public String parentKey() {
            return parentOwner + "." + parentTable;
        }
    }
}

