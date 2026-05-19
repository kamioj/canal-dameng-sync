package com.tddq.sync.util;

import java.util.*;

/**
 * Tarjan 强连通分量算法。
 * 输入: 邻接表 graph (canonical key)
 * 输出: SCC 分组列表（size > 1 或 self-loop 视为循环组）
 */
public final class TarjanScc {
    private TarjanScc() {}

    public static List<List<String>> find(Map<String, Set<String>> graph) {
        Context ctx = new Context(graph);
        for (String node : graph.keySet()) {
            if (!ctx.indexMap.containsKey(node)) {
                strongConnect(node, ctx);
            }
        }
        return ctx.result;
    }

    private static void strongConnect(String v, Context ctx) {
        ctx.indexMap.put(v, ctx.index);
        ctx.lowLink.put(v, ctx.index);
        ctx.index++;
        ctx.stack.push(v);
        ctx.onStack.add(v);

        Set<String> neighbors = ctx.graph.getOrDefault(v, Collections.<String>emptySet());
        for (String w : neighbors) {
            if (!ctx.indexMap.containsKey(w)) {
                strongConnect(w, ctx);
                ctx.lowLink.put(v, Math.min(ctx.lowLink.get(v), ctx.lowLink.get(w)));
            } else if (ctx.onStack.contains(w)) {
                ctx.lowLink.put(v, Math.min(ctx.lowLink.get(v), ctx.indexMap.get(w)));
            }
        }

        if (ctx.lowLink.get(v).equals(ctx.indexMap.get(v))) {
            List<String> scc = new ArrayList<>();
            String w;
            do {
                w = ctx.stack.pop();
                ctx.onStack.remove(w);
                scc.add(w);
            } while (!w.equals(v));
            ctx.result.add(scc);
        }
    }

    private static class Context {
        final Map<String, Set<String>> graph;
        int index = 0;
        final Map<String, Integer> indexMap = new HashMap<>();
        final Map<String, Integer> lowLink = new HashMap<>();
        final Deque<String> stack = new ArrayDeque<>();
        final Set<String> onStack = new HashSet<>();
        final List<List<String>> result = new ArrayList<>();

        Context(Map<String, Set<String>> graph) {
            this.graph = graph;
        }
    }
}
