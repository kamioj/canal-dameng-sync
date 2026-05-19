package com.tddq.sync.sync.full;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashSet;
import java.util.Set;

public final class FkRuleParser {
    private static final Logger logger = LoggerFactory.getLogger(FkRuleParser.class);

    private FkRuleParser() {
    }

    public static Set<FkRule> parse(Set<String> rawRules, RuleScope scope) {
        Set<FkRule> result = new LinkedHashSet<>();
        if (rawRules == null || rawRules.isEmpty()) {
            return result;
        }
        for (String raw : rawRules) {
            FkRule rule = parseOne(raw, scope);
            if (rule != null) {
                result.add(rule);
                logger.info("[FkRule] scope={}, raw='{}', edge={}, child={}:{}, parent={}:{}",
                        scope, raw, rule.edgeRule,
                        rule.childOwner, rule.childTable,
                        rule.parentOwner, rule.parentTable);
            }
        }
        return result;
    }

    private static FkRule parseOne(String raw, RuleScope scope) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim().toLowerCase();
        if (trimmed.isEmpty()) {
            return null;
        }
        int arrow = trimmed.indexOf("->");
        if (arrow < 0) {
            Side table = parseSide(trimmed);
            if (table == null) {
                logger.warn("忽略非法 FK 规则: {}", raw);
                return null;
            }
            return new FkRule(trimmed, scope, table.owner, table.table,
                    table.owner, table.table, false);
        }

        String left = trimmed.substring(0, arrow).trim();
        String right = trimmed.substring(arrow + 2).trim();
        Side child = parseSide(left);
        Side parent = parseSide(right);
        if (child == null || parent == null) {
            logger.warn("忽略非法 FK 边规则: {}", raw);
            return null;
        }
        return new FkRule(trimmed, scope, child.owner, child.table,
                parent.owner, parent.table, true);
    }

    private static Side parseSide(String text) {
        if (text == null || text.trim().isEmpty()) {
            return null;
        }
        String value = text.trim().toLowerCase();
        int dot = value.indexOf('.');
        if (dot < 0) {
            return new Side(null, value);
        }
        if (dot == 0 || dot == value.length() - 1) {
            return null;
        }
        return new Side(value.substring(0, dot), value.substring(dot + 1));
    }

    private static final class Side {
        private final String owner;
        private final String table;

        private Side(String owner, String table) {
            this.owner = owner;
            this.table = table;
        }
    }
}

