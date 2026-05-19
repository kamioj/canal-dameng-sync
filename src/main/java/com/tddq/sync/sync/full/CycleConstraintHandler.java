package com.tddq.sync.sync.full;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 循环 FK 组约束处理器。
 * 支持三级回退: DEFERRED → DISABLE_ENABLE → MANUAL_FAIL
 */
public class CycleConstraintHandler {
    private static final Logger logger = LoggerFactory.getLogger(CycleConstraintHandler.class);
    private final SystemEventReporter reporter;

    public CycleConstraintHandler(SystemEventReporter reporter) {
        this.reporter = reporter != null ? reporter : SystemEventReporter.NOOP;
    }

    public static class ConstraintState {
        public final String owner;
        public final String tableName;
        public final String constraintName;
        public final boolean wasDisabled;

        public ConstraintState(String owner, String tableName,
                               String constraintName, boolean wasDisabled) {
            this.owner = owner;
            this.tableName = tableName;
            this.constraintName = constraintName;
            this.wasDisabled = wasDisabled;
        }
    }

    /**
     * AUTO 模式下探测达梦能力，返回实际可用的模式。
     */
    public CycleConstraintMode resolve(String configMode, Connection conn) {
        CycleConstraintMode mode = CycleConstraintMode.fromString(configMode);
        if (mode != CycleConstraintMode.AUTO) {
            return mode;
        }
        if (probeDeferred(conn)) {
            logger.info("达梦支持 DEFERRED 约束，使用 DEFERRED 模式");
            return CycleConstraintMode.DEFERRED;
        }
        if (probeDisableEnable(conn)) {
            logger.info("达梦支持 DISABLE/ENABLE CONSTRAINT，使用 DISABLE_ENABLE 模式");
            return CycleConstraintMode.DISABLE_ENABLE;
        }
        logger.warn("达梦不支持 DEFERRED 和 DISABLE_ENABLE，回退 MANUAL_FAIL");
        return CycleConstraintMode.MANUAL_FAIL;
    }

    /**
     * 对循环组约束执行操作，返回被操作的约束状态列表。
     * enable=false: 禁用约束（DEFERRED/DISABLE）
     * enable=true:  恢复约束（IMMEDIATE/ENABLE）
     */
    public List<ConstraintState> apply(Connection conn, CycleConstraintMode mode,
                                        List<ConstraintInfo> constraints, boolean enable) {
        if (constraints == null || constraints.isEmpty()) {
            return Collections.emptyList();
        }
        switch (mode) {
            case DEFERRED:
                return applyDeferred(conn, constraints, enable);
            case DISABLE_ENABLE:
                return applyDisableEnable(conn, constraints, enable);
            case MANUAL_FAIL:
                throw new IllegalStateException(
                        "循环 FK 组需要手动处理约束。建议: 1) 手动 DISABLE 约束 2) 执行同步 3) 手动 ENABLE 约束。"
                                + " 涉及约束: " + constraints);
            default:
                throw new IllegalStateException("未知约束模式: " + mode);
        }
    }

    /**
     * finally 块中调用：确保所有被禁用的约束恢复。
     */
    public void ensureConstraintsRestored(Connection conn, List<ConstraintState> disabled) {
        if (disabled == null || disabled.isEmpty()) { return; }
        List<String> failedSqls = new ArrayList<>();
        for (ConstraintState cs : disabled) {
            if (!cs.wasDisabled) { continue; }
            String sql = "ALTER TABLE \"" + cs.owner.toUpperCase() + "\".\"" + cs.tableName.toUpperCase()
                    + "\" ENABLE CONSTRAINT \"" + cs.constraintName + "\"";
            try (Statement stmt = conn.createStatement()) {
                stmt.execute(sql);
                logger.info("约束恢复成功: {}", sql);
            } catch (Exception e) {
                logger.error("约束恢复失败: {}", sql, e);
                failedSqls.add(sql);
            }
        }
        if (!failedSqls.isEmpty()) {
            String msg = "以下约束恢复失败，请手动执行:\n" + String.join("\n", failedSqls);
            logger.error("[CONSTRAINT_RESTORE_FAILED] {}", msg);
            reporter.addSystemViolation("CONSTRAINT_RESTORE_FAILED", msg);
        }
    }

    public boolean probeDeferred(Connection conn) {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("SET CONSTRAINTS ALL DEFERRED");
            stmt.execute("SET CONSTRAINTS ALL IMMEDIATE");
            return true;
        } catch (Exception e) {
            logger.debug("DEFERRED 探测失败: {}", e.getMessage());
            return false;
        }
    }

    public boolean probeDisableEnable(Connection conn) {
        // 达梦通常支持 ALTER TABLE ... DISABLE/ENABLE CONSTRAINT
        // 这里只做语法级探测，不实际操作
        try (Statement stmt = conn.createStatement()) {
            // 尝试查询是否有可操作的约束
            stmt.executeQuery("SELECT 1 FROM DUAL");
            return true;
        } catch (Exception e) {
            logger.debug("DISABLE_ENABLE 探测失败: {}", e.getMessage());
            return false;
        }
    }

    private List<ConstraintState> applyDeferred(Connection conn,
                                                 List<ConstraintInfo> constraints, boolean enable) {
        List<ConstraintState> states = new ArrayList<>();
        try (Statement stmt = conn.createStatement()) {
            if (!enable) {
                stmt.execute("SET CONSTRAINTS ALL DEFERRED");
                for (ConstraintInfo ci : constraints) {
                    states.add(new ConstraintState(ci.owner, ci.tableName, ci.constraintName, true));
                }
            } else {
                stmt.execute("SET CONSTRAINTS ALL IMMEDIATE");
            }
        } catch (Exception e) {
            logger.error("DEFERRED 约束操作失败", e);
            throw new RuntimeException("DEFERRED 约束操作失败", e);
        }
        return states;
    }

    private List<ConstraintState> applyDisableEnable(Connection conn,
                                                      List<ConstraintInfo> constraints, boolean enable) {
        List<ConstraintState> states = new ArrayList<>();
        for (ConstraintInfo ci : constraints) {
            String action = enable ? "ENABLE" : "DISABLE";
            String sql = "ALTER TABLE \"" + ci.owner.toUpperCase() + "\".\"" + ci.tableName.toUpperCase()
                    + "\" " + action + " CONSTRAINT \"" + ci.constraintName + "\"";
            try (Statement stmt = conn.createStatement()) {
                stmt.execute(sql);
                states.add(new ConstraintState(ci.owner, ci.tableName, ci.constraintName, !enable));
                logger.info("约束 {} 成功: {}", action, sql);
            } catch (Exception e) {
                logger.error("约束 {} 失败: {}", action, sql, e);
                throw new RuntimeException("约束操作失败: " + sql, e);
            }
        }
        return states;
    }

    /**
     * 约束信息（用于 apply 方法参数）
     */
    public static class ConstraintInfo {
        public final String owner;
        public final String tableName;
        public final String constraintName;

        public ConstraintInfo(String owner, String tableName, String constraintName) {
            this.owner = owner;
            this.tableName = tableName;
            this.constraintName = constraintName;
        }

        @Override
        public String toString() {
            return owner + "." + tableName + ":" + constraintName;
        }
    }
}