package com.tddq.sync.sync.full;

import com.tddq.sync.config.SyncConfig;
import com.tddq.sync.database.connection.ConnectionManager;
import com.tddq.sync.util.TableDependencyResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;

/**
 * 全量同步启动前的外键预检查。
 * 支持：
 * 1) XML/DB 双向一致性校验（可 warn/strict/off）
 * 2) 外部引用双向风险检查（CLEAR 风险 + LOAD 风险）
 * 3) FK 快照一次加载，多处复用
 */
public class ForeignKeyPreChecker {
    private static final Logger logger = LoggerFactory.getLogger(ForeignKeyPreChecker.class);
    private final SystemEventReporter reporter;

    public ForeignKeyPreChecker() {
        this(null);
    }

    public ForeignKeyPreChecker(SystemEventReporter reporter) {
        this.reporter = reporter != null ? reporter : SystemEventReporter.NOOP;
    }

    public static class Violation {
        private final String parentTable;
        private final String referencingTable;
        private final String constraintName;
        private final String reason;

        public Violation(String parentTable, String referencingTable, String constraintName, String reason) {
            this.parentTable = parentTable;
            this.referencingTable = referencingTable;
            this.constraintName = constraintName;
            this.reason = reason;
        }

        public String getParentTable() {
            return parentTable;
        }

        public String getReferencingTable() {
            return referencingTable;
        }

        public String getConstraintName() {
            return constraintName;
        }

        public String getReason() {
            return reason;
        }

        @Override
        public String toString() {
            return "table=" + parentTable + ", referenced_by=" + referencingTable
                    + ", constraint=" + constraintName + ", reason=" + reason;
        }
    }

    public List<Violation> check(Set<String> syncTables, TableDependencyResolver dependencyResolver) {
        return checkAndBuildContext(syncTables, dependencyResolver).getViolations();
    }

    public PrecheckContext checkAndBuildContext(Set<String> syncTables, TableDependencyResolver dependencyResolver) {
        List<Violation> violations = new ArrayList<>();
        if (syncTables == null || syncTables.isEmpty()) {
            return new PrecheckContext(Collections.<String>emptySet(), ForeignKeySnapshot.empty(),
                    violations, 0, 0, 0);
        }
        SyncConfig config = SyncConfig.getInstance();
        String defaultOwner = config.getDefaultOwner();
        Set<String> scopeKeys = normalizeAsCanonicalKeys(syncTables, defaultOwner);
        if (scopeKeys.isEmpty()) {
            return new PrecheckContext(scopeKeys, ForeignKeySnapshot.empty(),
                    violations, 0, 0, 0);
        }

        int[] batchCount = {0};
        int[] totalRows = {0};
        long startMs = System.currentTimeMillis();
        ForeignKeySnapshot snapshot = ForeignKeySnapshot.empty();
        try (Connection conn = ConnectionManager.getDamengConnection()) {
            snapshot = loadFkSnapshotBatched(conn, scopeKeys, config.getTopologyFkValidationMode(),
                    config.getScopeBatchSize(), batchCount, totalRows);
            checkFkVisibility(scopeKeys, snapshot, config.getOwnerAllowlist());
            if (dependencyResolver != null) {
                checkXmlConsistency(snapshot, scopeKeys, dependencyResolver, defaultOwner, violations, config);
            }
            checkExternalReferences(snapshot, scopeKeys, violations, config);
        } catch (SQLException e) {
            logger.error("外键预检查查询失败", e);
            violations.add(new Violation("*", "*", "*", "query_failed: " + e.getMessage()));
        }
        long loadMs = System.currentTimeMillis() - startMs;
        return new PrecheckContext(scopeKeys, snapshot, violations,
                batchCount[0], totalRows[0], loadMs);
    }

    private void checkXmlConsistency(ForeignKeySnapshot snapshot,
                                     Set<String> scopeKeys,
                                     TableDependencyResolver resolver,
                                     String defaultOwner,
                                     List<Violation> violations,
                                     SyncConfig config) {
        String mode = normalizeMode(config.getXmlDbConsistencyMode());
        if ("off".equals(mode)) {
            return;
        }
        Set<FkRule> exceptionRules = FkRuleParser.parse(config.getConsistencyExceptionRules(),
                RuleScope.CONSISTENCY_EXCEPTION);
        Map<String, Set<String>> xmlDeps = toCanonicalDependencies(resolver.getDependencies(), defaultOwner);

        // 正向：XML 有，DB 无
        for (Map.Entry<String, Set<String>> entry : xmlDeps.entrySet()) {
            String childKey = entry.getKey();
            if (FkRuleMatcher.hit(exceptionRules, childKey, null, RuleScope.CONSISTENCY_EXCEPTION)) {
                continue;
            }
            for (String parentKey : entry.getValue()) {
                if (!scopeKeys.contains(childKey) || !scopeKeys.contains(parentKey)) {
                    continue;
                }
                if (snapshot.hasEdge(childKey, parentKey)) {
                    continue;
                }
                if ("strict".equals(mode)) {
                    violations.add(new Violation(parentKey, childKey, "N/A",
                            "xml_declares_dependency_but_no_db_fk"));
                } else {
                    logger.warn("XML 声明 {} 依赖 {}，但 DB 无对应 FK（双源并集模式下不影响拓扑正确性）",
                            childKey, parentKey);
                }
            }
        }

        // 反向：DB 有，XML 无（仅 scope 内边）
        for (String parentKey : scopeKeys) {
            if (FkRuleMatcher.hit(exceptionRules, parentKey, null, RuleScope.CONSISTENCY_EXCEPTION)) {
                continue;
            }
            for (ForeignKeySnapshot.Edge edge : snapshot.getChildrenOf(parentKey)) {
                String childKey = edge.childKey();
                if (!scopeKeys.contains(childKey)) {
                    continue;
                }
                if (FkRuleMatcher.hit(exceptionRules, childKey, parentKey, RuleScope.CONSISTENCY_EXCEPTION)) {
                    continue;
                }
                Set<String> xmlParents = xmlDeps.getOrDefault(childKey, Collections.<String>emptySet());
                if (xmlParents.contains(parentKey)) {
                    continue;
                }
                if ("strict".equals(mode)) {
                    violations.add(new Violation(parentKey, childKey, edge.constraintName,
                            "db_fk_exists_but_not_in_xml"));
                } else {
                    logger.warn("DB FK {} -> {} (约束 {}) 未在 XML 中声明（双源并集模式下已自动纳入拓扑）",
                            childKey, parentKey, edge.constraintName);
                }
            }
        }
    }

    private void checkExternalReferences(ForeignKeySnapshot snapshot,
                                         Set<String> scopeKeys,
                                         List<Violation> violations,
                                         SyncConfig config) {
        String externalMode = normalizeMode(config.getExternalFkMode());
        String externalParentMode = normalizeMode(config.getExternalParentFkMode());
        if ("off".equals(externalMode) && "off".equals(externalParentMode)) {
            return;
        }

        // A) scope 外 child -> scope 内 parent（CLEAR 风险）
        if (!"off".equals(externalMode)) {
            for (String parentKey : scopeKeys) {
                for (ForeignKeySnapshot.Edge edge : snapshot.getChildrenOf(parentKey)) {
                    String childKey = edge.childKey();
                    if (scopeKeys.contains(childKey)) {
                        continue;
                    }
                    boolean cascade = "CASCADE".equalsIgnoreCase(edge.deleteRule);
                    if ("strict_non_cascade".equals(externalMode) && cascade) {
                        continue;
                    }
                    Violation v = new Violation(parentKey, childKey, edge.constraintName,
                            "external_child_references_sync_parent");
                    if ("warn".equals(externalMode)) {
                        logger.warn("[external-fk] {}", v);
                    } else {
                        violations.add(v);
                    }
                }
            }
        }

        // B) scope 内 child -> scope 外 parent（LOAD 风险）
        if (!"off".equals(externalParentMode)) {
            for (String childKey : scopeKeys) {
                for (ForeignKeySnapshot.Edge edge : snapshot.getParentsOf(childKey)) {
                    String parentKey = edge.parentKey();
                    if (scopeKeys.contains(parentKey)) {
                        continue;
                    }
                    Violation v = new Violation(parentKey, childKey, edge.constraintName,
                            "external_parent_missing_risk_for_load");
                    if ("warn".equals(externalParentMode)) {
                        logger.warn("[external-parent-fk] {}", v);
                    } else {
                        violations.add(v);
                    }
                }
            }
        }
    }

    private ForeignKeySnapshot loadFkSnapshotBatched(Connection conn, Set<String> scopeKeys,
                                                      String validationMode, int batchSize,
                                                      int[] batchCountOut, int[] totalRowsOut)
            throws SQLException {
        Set<String> ownerSet = extractOwners(scopeKeys);
        if (ownerSet.isEmpty()) {
            return ForeignKeySnapshot.empty();
        }

        Map<String, List<ForeignKeySnapshot.Edge>> byParent = new HashMap<>();
        Map<String, List<ForeignKeySnapshot.Edge>> byChild = new HashMap<>();
        Set<String> inScopeEdges = new LinkedHashSet<>();
        String normalizedValidationMode = normalizeMode(validationMode);
        int totalRows = 0;
        int batches = 0;

        List<String> ownerList = new ArrayList<>(ownerSet);
        int effectiveBatch = batchSize > 0 ? batchSize : ownerList.size();

        for (int start = 0; start < ownerList.size(); start += effectiveBatch) {
            int end = Math.min(start + effectiveBatch, ownerList.size());
            List<String> batch = ownerList.subList(start, end);
            batches++;

            String ownerIn = buildInClause(batch.size());
            String sql = "SELECT fk.OWNER AS FK_OWNER, fk.TABLE_NAME AS FK_TABLE, "
                    + "pk.OWNER AS PK_OWNER, pk.TABLE_NAME AS PK_TABLE, "
                    + "fk.CONSTRAINT_NAME, fk.DELETE_RULE "
                    + "FROM ALL_CONSTRAINTS fk "
                    + "JOIN ALL_CONSTRAINTS pk ON fk.R_CONSTRAINT_NAME = pk.CONSTRAINT_NAME "
                    + " AND fk.R_OWNER = pk.OWNER "
                    + "WHERE fk.CONSTRAINT_TYPE = 'R' "
                    + "AND fk.STATUS = 'ENABLED' AND pk.STATUS = 'ENABLED' "
                    + ("enabled_and_validated".equals(normalizedValidationMode)
                    ? "AND fk.VALIDATED = 'VALIDATED' AND pk.VALIDATED = 'VALIDATED' " : "")
                    + "AND (pk.OWNER IN (" + ownerIn + ") OR fk.OWNER IN (" + ownerIn + "))";

            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                int idx = 1;
                for (String owner : batch) {
                    ps.setString(idx++, owner.toUpperCase());
                }
                for (String owner : batch) {
                    ps.setString(idx++, owner.toUpperCase());
                }
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String childOwner = normalizePart(rs.getString("FK_OWNER"));
                        String childTable = normalizePart(rs.getString("FK_TABLE"));
                        String parentOwner = normalizePart(rs.getString("PK_OWNER"));
                        String parentTable = normalizePart(rs.getString("PK_TABLE"));
                        if (childOwner.isEmpty() || childTable.isEmpty()
                                || parentOwner.isEmpty() || parentTable.isEmpty()) {
                            continue;
                        }
                        ForeignKeySnapshot.Edge edge = new ForeignKeySnapshot.Edge(
                                childOwner, childTable, parentOwner, parentTable,
                                rs.getString("CONSTRAINT_NAME"), rs.getString("DELETE_RULE"));
                        String childKey = edge.childKey();
                        String parentKey = edge.parentKey();
                        boolean childInScope = scopeKeys.contains(childKey);
                        boolean parentInScope = scopeKeys.contains(parentKey);
                        if (!childInScope && !parentInScope) {
                            continue;
                        }
                        totalRows++;
                        byParent.computeIfAbsent(parentKey,
                                k -> new ArrayList<ForeignKeySnapshot.Edge>()).add(edge);
                        byChild.computeIfAbsent(childKey,
                                k -> new ArrayList<ForeignKeySnapshot.Edge>()).add(edge);
                        if (childInScope && parentInScope) {
                            inScopeEdges.add(ForeignKeySnapshot.edgeKey(childKey, parentKey));
                        }
                    }
                }
            }
        }

        logger.info("FK 快照加载完成: {} 批次, {} 条 FK 行, {} 个 owner", batches, totalRows, ownerSet.size());
        batchCountOut[0] = batches;
        totalRowsOut[0] = totalRows;
        return new ForeignKeySnapshot(byParent, byChild, inScopeEdges);
    }

    private void checkFkVisibility(Set<String> scopeKeys, ForeignKeySnapshot snapshot,
                                    Set<String> ownerAllowlist) {
        Map<String, Integer> fkCountByOwner = new HashMap<>();
        Map<String, Boolean> ownerHasTablesInScope = new HashMap<>();
        for (String key : scopeKeys) {
            int dot = key.indexOf('.');
            if (dot > 0) {
                String owner = key.substring(0, dot);
                ownerHasTablesInScope.put(owner, true);
                if (!fkCountByOwner.containsKey(owner)) {
                    fkCountByOwner.put(owner, 0);
                }
            }
        }
        for (ForeignKeySnapshot.Edge edge : collectAllEdges(snapshot, scopeKeys)) {
            String owner = edge.childKey().substring(0, edge.childKey().indexOf('.'));
            fkCountByOwner.merge(owner, 1, Integer::sum);
            String pOwner = edge.parentKey().substring(0, edge.parentKey().indexOf('.'));
            fkCountByOwner.merge(pOwner, 1, Integer::sum);
        }
        for (String owner : ownerAllowlist) {
            String normalizedOwner = owner.trim().toLowerCase();
            if (Boolean.TRUE.equals(ownerHasTablesInScope.get(normalizedOwner))
                    && fkCountByOwner.getOrDefault(normalizedOwner, 0) == 0) {
                String msg = "schema '" + normalizedOwner + "' 在 scope 内有表但 FK 行数为 0，"
                        + "可能 ALL_CONSTRAINTS 权限不足导致 FK 不可见";
                logger.warn("[FK_VISIBILITY_ZERO] {}", msg);
                reporter.addSystemViolation("FK_VISIBILITY_ZERO", msg);
            }
        }
    }

    private List<ForeignKeySnapshot.Edge> collectAllEdges(ForeignKeySnapshot snapshot, Set<String> scopeKeys) {
        Set<String> seen = new HashSet<>();
        List<ForeignKeySnapshot.Edge> all = new ArrayList<>();
        for (String key : scopeKeys) {
            for (ForeignKeySnapshot.Edge e : snapshot.getChildrenOf(key)) {
                String ek = e.childKey() + "->" + e.parentKey();
                if (seen.add(ek)) { all.add(e); }
            }
            for (ForeignKeySnapshot.Edge e : snapshot.getParentsOf(key)) {
                String ek = e.childKey() + "->" + e.parentKey();
                if (seen.add(ek)) { all.add(e); }
            }
        }
        return all;
    }

    /**
     * 查询指定表是否存在入向 FK（被其它表引用）。
     */
    public boolean hasInboundForeignKeys(Connection conn, String tableName) throws SQLException {
        String key = toCanonicalKey(tableName, SyncConfig.getInstance().getDefaultOwner());
        int dot = key.indexOf('.');
        String owner = key.substring(0, dot);
        String table = key.substring(dot + 1);
        return !queryReferencingForeignKeys(conn, owner, table,
                SyncConfig.getInstance().getTopologyFkValidationMode()).isEmpty();
    }

    private List<ForeignKeySnapshot.Edge> queryReferencingForeignKeys(Connection conn,
                                                                      String parentOwner,
                                                                      String parentTable,
                                                                      String validationMode) throws SQLException {
        List<ForeignKeySnapshot.Edge> refs = new ArrayList<>();
        String normalizedValidationMode = normalizeMode(validationMode);
        String sql = "SELECT fk.OWNER AS FK_OWNER, fk.TABLE_NAME AS FK_TABLE, "
                + "pk.OWNER AS PK_OWNER, pk.TABLE_NAME AS PK_TABLE, "
                + "fk.CONSTRAINT_NAME, fk.DELETE_RULE "
                + "FROM ALL_CONSTRAINTS fk "
                + "JOIN ALL_CONSTRAINTS pk ON fk.R_CONSTRAINT_NAME = pk.CONSTRAINT_NAME "
                + " AND fk.R_OWNER = pk.OWNER "
                + "WHERE fk.CONSTRAINT_TYPE = 'R' "
                + "AND fk.STATUS = 'ENABLED' AND pk.STATUS = 'ENABLED' "
                + ("enabled_and_validated".equals(normalizedValidationMode)
                ? "AND fk.VALIDATED = 'VALIDATED' AND pk.VALIDATED = 'VALIDATED' " : "")
                + "AND pk.OWNER = ? AND pk.TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, parentOwner.toUpperCase());
            ps.setString(2, parentTable.toUpperCase());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    refs.add(new ForeignKeySnapshot.Edge(
                            normalizePart(rs.getString("FK_OWNER")),
                            normalizePart(rs.getString("FK_TABLE")),
                            normalizePart(rs.getString("PK_OWNER")),
                            normalizePart(rs.getString("PK_TABLE")),
                            rs.getString("CONSTRAINT_NAME"),
                            rs.getString("DELETE_RULE")));
                }
            }
        }
        return refs;
    }

    private Map<String, Set<String>> toCanonicalDependencies(Map<String, Set<String>> raw, String defaultOwner) {
        Map<String, Set<String>> result = new HashMap<>();
        if (raw == null || raw.isEmpty()) {
            return result;
        }
        for (Map.Entry<String, Set<String>> entry : raw.entrySet()) {
            String childKey = toCanonicalKey(entry.getKey(), defaultOwner);
            Set<String> parents = result.computeIfAbsent(childKey, k -> new LinkedHashSet<String>());
            for (String parent : entry.getValue()) {
                parents.add(toCanonicalKey(parent, defaultOwner));
            }
        }
        return result;
    }

    private Set<String> normalizeAsCanonicalKeys(Set<String> tables, String defaultOwner) {
        Set<String> result = new LinkedHashSet<>();
        for (String table : tables) {
            String key = toCanonicalKey(table, defaultOwner);
            if (!key.isEmpty()) {
                result.add(key);
            }
        }
        return result;
    }

    private String toCanonicalKey(String tableOrKey, String defaultOwner) {
        if (tableOrKey == null || tableOrKey.trim().isEmpty()) {
            return "";
        }
        String value = tableOrKey.trim().toLowerCase();
        int dot = value.indexOf('.');
        if (dot < 0) {
            return canonicalKey(defaultOwner, value);
        }
        String owner = value.substring(0, dot);
        String table = value.substring(dot + 1);
        return canonicalKey(owner, table);
    }

    private String canonicalKey(String owner, String table) {
        String o = normalizePart(owner);
        String t = normalizePart(table);
        if (t.isEmpty()) {
            return "";
        }
        if (o.isEmpty()) {
            o = normalizePart(SyncConfig.getInstance().getDefaultOwner());
        }
        return o + "." + t;
    }

    private String normalizePart(String value) {
        return value == null ? "" : value.trim().toLowerCase();
    }

    private Set<String> extractOwners(Set<String> scopeKeys) {
        Set<String> owners = new LinkedHashSet<>();
        for (String key : scopeKeys) {
            int dot = key.indexOf('.');
            if (dot > 0) {
                owners.add(key.substring(0, dot));
            }
        }
        if (owners.isEmpty()) {
            owners.add(normalizePart(SyncConfig.getInstance().getDefaultOwner()));
        }
        owners.remove("");
        return owners;
    }

    private String buildInClause(int size) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < size; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('?');
        }
        return sb.toString();
    }

    private String normalizeMode(String mode) {
        return mode == null ? "" : mode.trim().toLowerCase();
    }
}

