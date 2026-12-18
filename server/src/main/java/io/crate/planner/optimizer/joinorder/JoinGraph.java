/*
 * Licensed to Crate.io GmbH ("Crate") under one or more contributor
 * license agreements.  See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership.  Crate licenses
 * this file to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.  You may
 * obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 * However, if you have executed another commercial license agreement
 * with Crate these terms will supersede the license and you may use the
 * software solely pursuant to the terms of the relevant commercial agreement.
 */

package io.crate.planner.optimizer.joinorder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

import org.jspecify.annotations.Nullable;

import io.crate.common.collections.Lists;
import io.crate.common.collections.Maps;
import io.crate.expression.operator.AndOperator;
import io.crate.expression.operator.EqOperator;
import io.crate.expression.symbol.Function;
import io.crate.expression.symbol.ScopedSymbol;
import io.crate.expression.symbol.Symbol;
import io.crate.expression.symbol.SymbolVisitor;
import io.crate.metadata.Reference;
import io.crate.planner.operators.Filter;
import io.crate.planner.operators.JoinPlan;
import io.crate.planner.operators.LogicalPlan;
import io.crate.planner.operators.LogicalPlanVisitor;
import io.crate.planner.optimizer.iterative.GroupReference;
import io.crate.sql.tree.JoinType;

/**
 * JoinGraph is an undirected multi-graph representing a sequence of Joins.
 * The nodes are logical plans and edges are built based on equi-join
 * conditions between two nodes.
 *
 * <p>
 * The following join plan:
 * </p>
 *
 * <pre>
 * JoinPlan[INNER | (z = y)]
 * ├ JoinPlan[INNER | (x = z)]
 * │  ├ Collect[doc.t1 | [x] | true]
 * │  └ Collect[doc.t3 | [z] | true]
 * └ Collect[doc.t2 | [y] | true]
 * </pre>
 *
 * <p>
 * becomes the following join-graph:
 * </p>
 *
 *<pre>
 * +----+               +----+               +----+
 * | t1 |--t1.x = t3.z--| t3 |--t3.z = t2.y--| t2 |
 * +----+               +----+               +----+
 *</pre>
 *
 * <p>
 * Edges are created and indexed for each equi-join condition
 * from both directions so a.x = b.y becomes:
 * </p>
 * <pre>
 * a -> Edge[b, a.x, b.y]
 * b -> Edge[a, a.x, b.y]
 * </pre>
 */
public record JoinGraph(List<LogicalPlan> nodes,
                        Map<LogicalPlan, List<Edge>> edges,
                        List<Symbol> filters,
                        @Nullable Symbol topLevelCondition,
                        boolean hasCrossJoin) {

    public record Edge(LogicalPlan to, Symbol left, Symbol right) {}

    JoinGraph joinWith(JoinGraph other) {
        for (var node : other.nodes) {
            assert !edges.containsKey(node) : "LogicalPlan" + node + " can't be in both graphs";
        }

        var newNodes = Lists.concat(this.nodes, other.nodes);
        var newEdges = Maps.merge(this.edges, other.edges, Lists::concat);
        var newFilters = Lists.concat(this.filters, other.filters);
        var hasCrossJoin = this.hasCrossJoin || other.hasCrossJoin();

        return new JoinGraph(
            newNodes,
            newEdges,
            newFilters,
            null, // top-level filters cannot be joined
            hasCrossJoin
        );
    }

    JoinGraph withEdges(Map<LogicalPlan, List<Edge>> edges) {
        var newEdges = Maps.merge(this.edges, edges, Lists::concat);
        return new JoinGraph(
            this.nodes,
            newEdges,
            this.filters,
            this.topLevelCondition,
            this.hasCrossJoin
        );
    }

    JoinGraph withFilters(List<Symbol> filters) {
        if (filters.isEmpty()) {
            return this;
        }
        var newFilters = Lists.concat(this.filters, filters);
        return new JoinGraph(
            this.nodes,
            edges,
            newFilters,
            this.topLevelCondition,
            this.hasCrossJoin
        );
    }

    JoinGraph withTopLevelCondition(@Nullable Symbol condition) {
        if (condition == null) {
            return this;
        }
        return new JoinGraph(
            this.nodes,
            edges,
            filters,
            condition,
            this.hasCrossJoin
        );
    }

    JoinGraph withCrossJoin() {
        return new JoinGraph(
            this.nodes,
            edges,
            filters,
            this.topLevelCondition,
            true
        );
    }

    public int size() {
        return nodes.size();
    }

    public List<Edge> edges(LogicalPlan node) {
        return edges.getOrDefault(node, List.of());
    }

    public static JoinGraph create(LogicalPlan plan, UnaryOperator<LogicalPlan> resolvePlan) {
        // Non-deterministic conditions need to stay where they are in the join conditions.
        // Moving them around can change the semantics.
        // Example: `random() > 0.5`.
        // As a join condition, that means that all input rows are kept, but join results are filtered.
        // As a filter in `Collect`, that means that input rows will be filtered.
        // Hence, if we find non-det. conditions in the top level join's condition, we keep them,
        // and store them in `graph.topLevelCondition`, so they can later be put back into the plan.
        if (!(plan instanceof JoinPlan join) || join.joinCondition() == null || join.joinCondition().isDeterministic()) {
            return plan.accept(new GraphBuilder(resolvePlan), new LinkedHashMap<>());
        }

        // Deterministic and non-det. filters are segregated.
        List<Symbol> nonDetFilters = new ArrayList<>();
        List<Symbol> detFilters = new ArrayList<>();
        for (Symbol condition : AndOperator.split(join.joinCondition())) {
            if (condition.isDeterministic()) {
                detFilters.add(condition);
            } else {
                nonDetFilters.add(condition);
            }
        }

        var planDetFilters = new JoinPlan(
            join.lhs(),
            join.rhs(),
            join.joinType(),
            AndOperator.join(detFilters, null),
            join.isFiltered(),
            join.isRewriteFilterOnOuterJoinToInnerJoinDone(),
            join.isLookUpJoinRuleApplied(),
            join.moveConstantJoinConditionRuleApplied(),
            join.eliminateCrossJoinRuleIsApplied(),
            join.lookUpJoin()
        );

        JoinGraph graph = planDetFilters.accept(new GraphBuilder(resolvePlan), new LinkedHashMap<>());
        return graph.withTopLevelCondition(AndOperator.join(nonDetFilters));
    }

    private static class GraphBuilder extends LogicalPlanVisitor<Map<Symbol, LogicalPlan>, JoinGraph> {

        private final UnaryOperator<LogicalPlan> resolvePlan;

        GraphBuilder(UnaryOperator<LogicalPlan> resolvePlan) {
            this.resolvePlan = resolvePlan;
        }

        @Override
        public JoinGraph visitPlan(LogicalPlan logicalPlan, Map<Symbol, LogicalPlan> context) {
            for (Symbol output : logicalPlan.outputs()) {
                context.put(output, logicalPlan);
            }
            return new JoinGraph(List.of(logicalPlan), Map.of(), List.of(), null, false);
        }

        @Override
        public JoinGraph visitGroupReference(GroupReference groupReference, Map<Symbol, LogicalPlan> context) {
            return resolvePlan.apply(groupReference).accept(this, context);
        }

        @Override
        public JoinGraph visitFilter(Filter filter, Map<Symbol, LogicalPlan> context) {
            if (!includeInGraph(filter)) {
                return visitPlan(filter, context);
            }
            JoinGraph source = filter.source().accept(this, context);
            var edgeCollector = new EdgeCollector(context);
            edgeCollector.collect(filter.query());
            return source
                .withEdges(edgeCollector.edges)
                .withFilters(edgeCollector.filters);
        }

        @Override
        public JoinGraph visitJoinPlan(JoinPlan joinPlan, Map<Symbol, LogicalPlan> context) {
            if (!includeInGraph(joinPlan)) {
                return visitPlan(joinPlan, context);
            }

            JoinGraph left = joinPlan.lhs().accept(this, context);
            JoinGraph right = joinPlan.rhs().accept(this, context);

            if (joinPlan.joinType() == JoinType.CROSS) {
                return left.joinWith(right).withCrossJoin();
            }

            Symbol joinCondition = joinPlan.joinCondition();

            var edgeCollector = new EdgeCollector(context);
            edgeCollector.collect(joinCondition);
            return left
                .joinWith(right)
                .withEdges(edgeCollector.edges)
                .withFilters(edgeCollector.filters);
        }

        /**
         * INNER/CROSS joins, and Filters on top of them, can be included in the JoinGraph.
         * A Filter on anything else belongs to the node/plan below it (e.g. Filter -> Collect).
         * Joins with non-deterministic conditions are not included either. For the reason,
         * see comment in {@link JoinGraph#create(LogicalPlan, UnaryOperator)}.
         */
        private boolean includeInGraph(LogicalPlan plan) {
            LogicalPlan resolved = resolvePlan.apply(plan);
            if (resolved instanceof JoinPlan join) {
                if (join.joinCondition() != null && !join.joinCondition().isDeterministic()) {
                    return false;
                }
                return join.joinType() == JoinType.INNER || join.joinType() == JoinType.CROSS;
            }
            return resolved instanceof Filter filter
                && filter.query().isDeterministic()
                && includeInGraph(filter.source());
        }

        /// Given a `condition`, the `EdgeCollector` extracts edges (conditions) that connect (join)
        /// plans. Everything else is saved as a filter.
        private static class EdgeCollector extends SymbolVisitor<Set<LogicalPlan>, Void> {

            private final Map<LogicalPlan, List<Edge>> edges = new HashMap<>();
            private final List<Symbol> filters = new ArrayList<>();
            private final Map<Symbol, LogicalPlan> outputsToPlan;

            private EdgeCollector(Map<Symbol, LogicalPlan> outputsToPlan) {
                this.outputsToPlan = outputsToPlan;
            }

            /// Splits `condition` into its AND parts. Each part becomes either an edge or a filter.
            private void collect(@Nullable Symbol condition) {
                if (condition == null) {
                    return;
                }
                for (Symbol part : AndOperator.split(condition)) {
                    if (!addEdges(part)) {
                        filters.add(part);
                    }
                }
            }

            /// Adds the edges for a `left = right` condition, if:
            /// - it is an `=` itself (an `=` nested in another function, e.g. `NOT (t1.x = t2.y)`, isn't an edge)
            /// - each side references exactly one node/plan
            /// - the referenced nodes/plans are different.
            ///
            /// Examples:
            /// - `t1.x = t2.y` -> edges are `t1 -> t2` and `t2 -> t1`
            /// - `t1.x + t2.y = t3.z` -> not an edge (left side references two plans)
            /// - `t1.x = 1` -> not an edge (right side references no plan)
            /// - `t1.x = t1.y` -> not an edge (same plan on both sides)
            ///
            /// @return false if `condition` isn't an edge.
            private boolean addEdges(Symbol condition) {
                if (!(condition instanceof Function eq && eq.name().equals(EqOperator.NAME))) {
                    return false;
                }
                Symbol lhsSymbol = eq.arguments().get(0);
                Symbol rhsSymbol = eq.arguments().get(1);

                Set<LogicalPlan> lhsSources = new HashSet<>();
                lhsSymbol.accept(this, lhsSources);

                Set<LogicalPlan> rhsSources = new HashSet<>();
                rhsSymbol.accept(this, rhsSources);

                if (lhsSources.size() != 1 || rhsSources.size() != 1 || lhsSources.equals(rhsSources)) {
                    return false;
                }
                LogicalPlan lhsSource = lhsSources.iterator().next();
                LogicalPlan rhsSource = rhsSources.iterator().next();
                addEdge(lhsSource, new Edge(rhsSource, lhsSymbol, rhsSymbol));
                addEdge(rhsSource, new Edge(lhsSource, lhsSymbol, rhsSymbol));
                return true;
            }

            @Override
            public Void visitField(ScopedSymbol s, Set<LogicalPlan> sources) {
                LogicalPlan logicalPlan = outputsToPlan.get(s);
                if (logicalPlan == null) {
                    // A sub-column of an object output of an aliased relation, e.g. `a.o['k']` for
                    // `(SELECT * FROM t) a`, is created on the fly and isn't part of any plan's outputs.
                    // All outputs of a relation come from the same plan, so use the plan of any output
                    // of the same relation (e.g. `a.o`).
                    logicalPlan = findPlanOfRelation(s);
                }
                assert logicalPlan != null : "ScopedSymbol part of joinCondition must exist in outputsToPlan";
                sources.add(logicalPlan);
                return null;
            }

            @Nullable
            private LogicalPlan findPlanOfRelation(ScopedSymbol s) {
                for (var entry : outputsToPlan.entrySet()) {
                    if (entry.getKey() instanceof ScopedSymbol output) {
                        if (output.relation().equals(s.relation())) {
                            return entry.getValue();
                        }
                    }
                }
                return null;
            }

            @Override
            public Void visitReference(Reference ref, Set<LogicalPlan> sources) {
                LogicalPlan logicalPlan = outputsToPlan.get(ref);
                assert logicalPlan != null : "Reference part of joinCondition must exist in outputsToPlan";
                sources.add(logicalPlan);
                return null;
            }

            @Override
            public Void visitFunction(Function f, Set<LogicalPlan> sources) {
                f.arguments().forEach(arg -> arg.accept(this, sources));
                return null;
            }

            private void addEdge(LogicalPlan from, Edge edge) {
                edges.computeIfAbsent(from, k -> new ArrayList<>()).add(edge);
            }
        }
    }
}
