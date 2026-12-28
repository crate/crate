/*
 * Licensed to Crate.io GmbH ("Crate") under one or more contributor
 * license agreements.  See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership.  Crate licenses
 * this file to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.  You may
 * obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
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

package io.crate.planner.operators;

import static io.crate.execution.engine.pipeline.LimitAndOffset.NO_LIMIT;
import static io.crate.execution.engine.pipeline.LimitAndOffset.NO_OFFSET;
import static io.crate.testing.Asserts.assertThat;
import static io.crate.testing.Asserts.isReference;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Set;

import org.elasticsearch.Version;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes.Builder;
import org.junit.Before;
import org.junit.Test;

import io.crate.analyze.OrderBy;
import io.crate.analyze.WindowDefinition;
import io.crate.common.collections.Lists;
import io.crate.data.Row;
import io.crate.execution.dsl.projection.builder.ProjectionBuilder;
import io.crate.expression.scalar.SubscriptObjectFunction;
import io.crate.expression.symbol.Symbol;
import io.crate.expression.symbol.WindowFunction;
import io.crate.planner.DependencyCarrier;
import io.crate.planner.Merge;
import io.crate.planner.PlannerContext;
import io.crate.planner.distribution.DistributionInfo;
import io.crate.planner.node.dql.Collect;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;

public class WindowAggTest extends CrateDummyClusterServiceUnitTest {

    private SQLExecutor e;

    @Before
    public void init() throws Exception {
        e = SQLExecutor.of(clusterService)
            .addTable("CREATE TABLE t1 (x int, y int, obj object as (a int))");
    }

    private LogicalPlan plan(String statement) {
        return e.logicalPlan(statement);
    }

    @Test
    public void test_two_window_functions_with_same_window_definition_results_in_one_operator() {
        LogicalPlan plan = plan("SELECT avg(x) OVER (PARTITION BY x), avg(x) OVER (PARTITION BY x) FROM t1");
        var expectedPlan =
            """
            Eval[avg(x) OVER (PARTITION BY x), avg(x) OVER (PARTITION BY x)]
              └ WindowAgg[x] | [avg(x) OVER (PARTITION BY x)]
                └ Collect[doc.t1 | [x] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_two_window_functions_with_same_window_definition_with_param_results_in_one_operator() {
        LogicalPlan plan = plan("SELECT min(x) OVER (PARTITION BY x * $1::int), avg(x) OVER (PARTITION BY x * $1::int) FROM t1");
        var expectedPlan =
            """
            Eval[min(x) OVER (PARTITION BY (x * $1)), avg(x) OVER (PARTITION BY (x * $1))]
              └ WindowAgg[x, (x * $1)] | [min(x) OVER (PARTITION BY (x * $1)), avg(x) OVER (PARTITION BY (x * $1))]
                └ Collect[doc.t1 | [x, (x * $1)] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);

        plan = plan("SELECT min(x) OVER (w), avg(x) OVER (w) FROM t1 WINDOW w AS (PARTITION BY (x * ?::int))");
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void testTwoWindowFunctionsWithDifferentWindowDefinitionResultsInTwoOperators() {
        LogicalPlan plan = plan("SELECT avg(x) OVER (PARTITION BY x), avg(x) OVER (PARTITION BY y) FROM t1");
        var expectedPlan =
            """
            Eval[avg(x) OVER (PARTITION BY x), avg(x) OVER (PARTITION BY y)]
              └ WindowAgg[x, y, avg(x) OVER (PARTITION BY x)] | [avg(x) OVER (PARTITION BY y)]
                └ WindowAgg[x, y] | [avg(x) OVER (PARTITION BY x)]
                  └ Collect[doc.t1 | [x, y] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_prune_outputs_except_preserves_window_function_order() throws Exception {
        e.addTable("CREATE TABLE t2 (a int, b int, c int)");
        LogicalPlan plan = plan("SELECT avg(a) OVER (), min(b) OVER (), max(c) OVER () FROM t2");
        while (!(plan instanceof WindowAgg windowAgg)) {
            plan = plan.sources().get(0);
        }

        assertThat(windowAgg.windowFunctions()).hasSize(3);
        WindowFunction avg = windowAgg.windowFunctions().get(0);
        WindowFunction min = windowAgg.windowFunctions().get(1);

        // Drop max(c) (forces the source to actually shrink) and request the
        // remaining functions in the reverse of their original order.
        List<Symbol> outputsToKeep = List.of(min, avg);
        LogicalPlan pruned = windowAgg.pruneOutputsExcept(outputsToKeep);

        assertThat(pruned).isNotSameAs(windowAgg);
        assertThat(pruned).isExactlyInstanceOf(WindowAgg.class);
        WindowAgg prunedWindowAgg = (WindowAgg) pruned;

        // Result must follow the original definition order, not the order passed to pruneOutputsExcept.
        assertThat(prunedWindowAgg.windowFunctions()).containsExactly(avg, min);
        assertThat(prunedWindowAgg.outputs()).containsExactlyElementsOf(
            Lists.concat(prunedWindowAgg.source().outputs(), List.of(avg, min)));
    }

    @Test
    public void test_window_agg_output_for_select_with_standalone_ref_and_window_func_with_filter() {
        var plan = plan("SELECT y, AVG(x) FILTER (WHERE x > 1) OVER() FROM t1");
        var expectedPlan =
            """
            Eval[y, avg(x) FILTER (WHERE (x > 1)) OVER ()]
              └ WindowAgg[x, (x > 1), y] | [avg(x) FILTER (WHERE (x > 1)) OVER ()]
                └ Collect[doc.t1 | [x, (x > 1), y] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_window_agg_with_filter_that_contains_column_that_is_not_in_outputs() {
        var plan = plan("SELECT x, COUNT(*) FILTER (WHERE y > 1) OVER() FROM t1");
        var expectedPlan =
            """
            Eval[x, count(*) FILTER (WHERE (y > 1)) OVER ()]
              └ WindowAgg[(y > 1), x] | [count(*) FILTER (WHERE (y > 1)) OVER ()]
                └ Collect[doc.t1 | [(y > 1), x] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_window_agg_count_on_literal_preserves_filter() {
        var plan = plan("SELECT x, COUNT(1) FILTER (WHERE y > 1) OVER() FROM t1");
        var expectedPlan =
            """
            Eval[x, count(*) FILTER (WHERE (y > 1)) OVER ()]
              └ WindowAgg[(y > 1), x] | [count(*) FILTER (WHERE (y > 1)) OVER ()]
                └ Collect[doc.t1 | [(y > 1), x] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_window_agg_is_removed_if_unused_in_upper_select() {
        var plan = plan("SELECT x FROM (SELECT x, ROW_NUMBER() OVER (PARTITION BY y) FROM t1) t");
        var expectedPlan =
            "Rename[x] AS t\n" +
            "  └ Collect[doc.t1 | [x] | true]";
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void testNoOrderByIfNoPartitionsAndNoOrderBy() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER ()"));
        assertThat(orderBy).isNull();
    }

    @Test
    public void testOrderByIsOverOrderByWithoutPartitions() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER (ORDER BY x)"));
        assertThat(orderBy).isNotNull();
        assertThat(orderBy.orderBySymbols()).satisfiesExactly(isReference("x"));
    }

    @Test
    public void testOrderByIsPartitionByWithoutExplicitOrderBy() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER (PARTITION BY x)"));
        assertThat(orderBy).isNotNull();
        assertThat(orderBy.orderBySymbols()).satisfiesExactly(isReference("x"));
    }

    @Test
    public void testOrderByIsMergedWithPartitionByWithFullColumnOverlap() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER (PARTITION BY x ORDER BY x)"));
        assertThat(orderBy).isNotNull();
        assertThat(orderBy.orderBySymbols()).satisfiesExactly(isReference("x"));
    }

    @Test
    public void testOrderByIsMergedWithPartitionByWithPartialColumnOverlap() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER (PARTITION BY x, y ORDER BY x)"));
        assertThat(orderBy).isNotNull();
        assertThat(orderBy.orderBySymbols()).satisfiesExactly(isReference("x"), isReference("y"));
    }

    @Test
    public void testOrderByIsMergedWithPartitionByWithPartialColumnOverlapButReverseOrder() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER (PARTITION BY y, x ORDER BY x)"));
        assertThat(orderBy).isNotNull();
        assertThat(orderBy.orderBySymbols()).satisfiesExactly(isReference("y"), isReference("x"));
    }

    @Test
    public void testOrderByIsMergedWithPartitionByWithNoOverlap() {
        OrderBy orderBy = WindowAgg.createOrderByInclPartitionBy(wd("avg(x) OVER (PARTITION BY y ORDER BY x)"));
        assertThat(orderBy).isNotNull();
        assertThat(orderBy.orderBySymbols()).satisfiesExactly(isReference("y"), isReference("x"));
    }

    @Test
    public void test_window_functions_do_not_support_filter_clause() throws Exception {
        assertThatThrownBy(() -> plan("SELECT ROW_NUMBER() FILTER (WHERE x > 1) OVER (ORDER BY x) FROM t1"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("FILTER is not implemented for non-aggregate window functions (row_number)");
    }

    @Test
    public void test_partition_by_sub_column_source_plan_output_has_only_parent_in_outputs() throws Exception {
        LogicalPlan plan = plan("""
            SELECT ROW_NUMBER() OVER (
                PARTITION BY obj ['a']
            ) AS RK
            FROM (
                SELECT obj
                FROM t1
            ) t
            """);

        // This tests tracks distributed execution specific bug.
        // Enforce ExecutionPhases.executesOnHandler to return true
        PlannerContext plannerContext = spy(e.getPlannerContext());
        when(plannerContext.handlerNode()).thenReturn("dummy");

        Merge merge = (Merge) plan.build(
            mock(DependencyCarrier.class),
            plannerContext,
            Set.of(),
            new ProjectionBuilder(e.nodeCtx),
            NO_LIMIT,
            NO_OFFSET,
            null,
            null,
            Row.EMPTY,
            SubQueryResults.EMPTY
        );

        // distributeByColumn used to be not found be -1 due to  virtual table having only top-level column in its outputs.
        var collect = (Collect) ((Merge) merge.subPlan()).subPlan();
        assertThat(collect.collectPhase().distributionInfo().distributeByColumn()).isFunction(
            SubscriptObjectFunction.NAME,
            x -> assertThat(x).isInputColumn(0),
            x -> assertThat(x).isLiteral("a")
        );


        // If there is a < 6.1.1 node it will use a non-distributed execution plan
        ClusterState currentState = clusterService.state();
        ClusterState stateWithOldNode = new ClusterState.Builder(currentState)
            .nodes(
                new Builder(currentState.nodes())
                    .add(new DiscoveryNode("dummy-node", buildNewFakeTransportAddress(), Version.V_6_0_3))
            )
            .build();
        when(plannerContext.clusterState()).thenReturn(stateWithOldNode);
        merge = (Merge) plan.build(
            mock(DependencyCarrier.class),
            plannerContext,
            Set.of(),
            new ProjectionBuilder(e.nodeCtx),
            NO_LIMIT,
            NO_OFFSET,
            null,
            null,
            Row.EMPTY,
            SubQueryResults.EMPTY
        );
        assertThat(merge.nodeIds()).hasSize(1);
        collect = (Collect) merge.subPlan();
        assertThat(collect.collectPhase().distributionInfo()).isEqualTo(DistributionInfo.DEFAULT_BROADCAST);
    }

    private WindowDefinition wd(String expression) {
        Symbol symbol = e.asSymbol(expression);
        assertThat(symbol).isExactlyInstanceOf(WindowFunction.class);
        return ((WindowFunction) symbol).windowDefinition();
    }

    // tracks a bug: https://github.com/crate/crate/issues/20881
    @Test
    public void test_column_of_outer_joined_relation_used_together_with_window_function_is_collected() throws Exception {
        var executor = SQLExecutor.of(clusterService)
            .addTable("CREATE TABLE t1 (i INT, j INT, t TEXT)")
            .addTable("CREATE TABLE t2 (i INT)");
        LogicalPlan plan = executor.logicalPlan(
            """
            SELECT r1.i,
                   CASE WHEN r2.i IS NOT NULL
                        THEN count(*) OVER (ORDER BY r2.t)
                        ELSE 0
                   END AS w
            FROM (t1 AS r0 INNER JOIN t2 AS r1 ON r0.i <= r1.i)
            FULL JOIN t1 AS r2 ON r0.i = r2.j
            """
        );
        assertThat(plan).isEqualTo(
            """
            Eval[i, CASE WHEN (NOT (i IS NULL)) THEN count(*) OVER (ORDER BY t ASC) ELSE 0 END AS w]
              └ WindowAgg[i, i, i, j, t] | [count(*) OVER (ORDER BY t ASC)]
                └ NestedLoopJoin[FULL | (i = j)]
                  ├ NestedLoopJoin[INNER | (i <= i)]
                  │  ├ Rename[i] AS r0
                  │  │  └ Collect[doc.t1 | [i] | true]
                  │  └ Rename[i] AS r1
                  │    └ Collect[doc.t2 | [i] | true]
                  └ Rename[i, j, t] AS r2
                    └ Collect[doc.t1 | [i, j, t] | true]
            """
        );
    }
}
