package com.tddq.sync.sync.full;

public final class FkRule {
    final String raw;
    final RuleScope scope;
    final String childOwner;
    final String childTable;
    final String parentOwner;
    final String parentTable;
    final boolean edgeRule;

    FkRule(String raw, RuleScope scope,
           String childOwner, String childTable,
           String parentOwner, String parentTable,
           boolean edgeRule) {
        this.raw = raw;
        this.scope = scope;
        this.childOwner = childOwner;
        this.childTable = childTable;
        this.parentOwner = parentOwner;
        this.parentTable = parentTable;
        this.edgeRule = edgeRule;
    }
}

