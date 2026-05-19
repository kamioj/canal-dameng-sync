package com.tddq.sync.sync.full;

import java.util.Set;

public final class FkRuleMatcher {
    private FkRuleMatcher() {
    }

    public static boolean hit(Set<FkRule> rules, String childKey, String parentKey, RuleScope scope) {
        if (rules == null || rules.isEmpty()) {
            return false;
        }
        for (FkRule rule : rules) {
            if (rule.scope != scope) {
                continue;
            }
            if (match(rule, childKey, parentKey)) {
                return true;
            }
        }
        return false;
    }

    private static boolean match(FkRule rule, String childKey, String parentKey) {
        if (rule.edgeRule) {
            return matchSide(rule.childOwner, rule.childTable, childKey)
                    && matchSide(rule.parentOwner, rule.parentTable, parentKey);
        }
        return matchSide(rule.childOwner, rule.childTable, childKey)
                || matchSide(rule.parentOwner, rule.parentTable, parentKey);
    }

    private static boolean matchSide(String expectedOwner, String expectedTable, String key) {
        if (key == null || key.trim().isEmpty()) {
            return false;
        }
        String normalized = key.trim().toLowerCase();
        int dot = normalized.indexOf('.');
        String owner;
        String table;
        if (dot < 0) {
            owner = "";
            table = normalized;
        } else {
            owner = normalized.substring(0, dot);
            table = normalized.substring(dot + 1);
        }
        if (expectedTable == null || !expectedTable.equals(table)) {
            return false;
        }
        return expectedOwner == null || expectedOwner.isEmpty() || expectedOwner.equals(owner);
    }
}

