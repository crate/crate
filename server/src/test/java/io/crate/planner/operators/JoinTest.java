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

import static io.crate.analyze.TableDefinitions.TEST_DOC_LOCATIONS_TABLE_DEFINITION;
import static io.crate.analyze.TableDefinitions.TEST_DOC_LOCATIONS_TABLE_IDENT;
import static io.crate.analyze.TableDefinitions.USER_TABLE_DEFINITION;
import static io.crate.analyze.TableDefinitions.USER_TABLE_IDENT;
import static io.crate.testing.Asserts.assertList;
import static io.crate.testing.Asserts.assertThat;
import static io.crate.testing.Asserts.isInputColumn;
import static io.crate.testing.Asserts.isSQL;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.elasticsearch.common.settings.Settings;
import org.junit.Before;
import org.junit.Test;

import io.crate.analyze.JoinRelation;
import io.crate.analyze.QueriedSelectRelation;
import io.crate.data.Row;
import io.crate.data.Row1;
import io.crate.execution.dsl.phases.HashJoinPhase;
import io.crate.execution.dsl.phases.NestedLoopPhase;
import io.crate.execution.dsl.projection.EvalProjection;
import io.crate.execution.dsl.projection.builder.ProjectionBuilder;
import io.crate.expression.symbol.Function;
import io.crate.expression.symbol.SelectSymbol;
import io.crate.fdw.ForeignDataWrappers;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationName;
import io.crate.metadata.doc.DocSchemaInfo;
import io.crate.planner.DependencyCarrier;
import io.crate.planner.ExecutionPlan;
import io.crate.planner.Merge;
import io.crate.planner.PlannerContext;
import io.crate.planner.SubqueryPlanner;
import io.crate.planner.distribution.DistributionInfo;
import io.crate.planner.distribution.DistributionType;
import io.crate.planner.node.dql.Collect;
import io.crate.planner.node.dql.join.Join;
import io.crate.planner.optimizer.rule.EliminateCrossJoin;
import io.crate.planner.optimizer.rule.ReorderNestedLoopJoin;
import io.crate.sql.tree.JoinType;
import io.crate.statistics.Stats;
import io.crate.statistics.TableStats;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;
import io.crate.testing.T3;

public class JoinTest extends CrateDummyClusterServiceUnitTest {

    private SQLExecutor e;
    private ProjectionBuilder projectionBuilder;

    @Before
    public void setUpExecutor() throws IOException {
        e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable(USER_TABLE_DEFINITION)
            .addTable(TEST_DOC_LOCATIONS_TABLE_DEFINITION)
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T2_DEFINITION)
            .addTable(T3.T3_DEFINITION)
            .addTable(T3.T4_DEFINITION)
            .addTable(T3.T5_DEFINITION);
        projectionBuilder = new ProjectionBuilder(e.nodeCtx);
    }

    private LogicalPlan buildLogicalPlan(QueriedSelectRelation mss) {
        var plannerCtx = e.getPlannerContext();
        return buildLogicalPlan(mss, plannerCtx);
    }

    private LogicalPlan buildLogicalPlan(QueriedSelectRelation mss, PlannerContext plannerCtx) {
        LogicalPlanner logicalPlanner = new LogicalPlanner(
            e.nodeCtx,
            new ForeignDataWrappers(Settings.EMPTY, clusterService, e.nodeCtx, THREAD_POOL),
            () -> clusterService.state().nodes().getMinNodeVersion()
        );
        SubqueryPlanner subqueryPlanner = new SubqueryPlanner((s) -> logicalPlanner.planSubSelect(s, plannerCtx));
        return logicalPlanner.plan(mss, plannerCtx,subqueryPlanner, false);
    }

    private Join buildJoin(LogicalPlan operator) {
        var plannerCtx = e.getPlannerContext();
        return buildJoin(operator, plannerCtx);
    }

    private Join buildJoin(LogicalPlan operator, PlannerContext plannerCtx) {
        return (Join) operator.build(mock(DependencyCarrier.class), plannerCtx, Set.of(), projectionBuilder, -1, 0, null, null, Row.EMPTY, SubQueryResults.EMPTY);
    }

    private Join plan(QueriedSelectRelation mss, PlannerContext plannerCtx) {
        return buildJoin(buildLogicalPlan(mss, plannerCtx), plannerCtx);
    }

    private Join plan(QueriedSelectRelation mss) {
        var plannerCtx = e.getPlannerContext();
        return buildJoin(buildLogicalPlan(mss, plannerCtx), plannerCtx);
    }

    private static String tableName(ExecutionPlan plan) {
        return ((Reference) ((Collect) plan).collectPhase().toCollect().getFirst()).relation().name();
    }

    @Test
    public void testNestedLoop_TablesAreSwitchedIfLeftIsSmallerThanRight() {
        QueriedSelectRelation mss = e.analyze("select * from users, locations where users.id = locations.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(10, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(5_000, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        var plannerCtx = e.getPlannerContext();
        plannerCtx.transactionContext().sessionSettings().setHashJoinEnabled(false);
        Join nl = plan(mss, plannerCtx);
        assertThat(tableName(nl.left())).isEqualTo("locations");
        assertThat(tableName(nl.right())).isEqualTo("users");

        rowCountByTable.put(USER_TABLE_IDENT, new Stats(5_000, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(10, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        nl = plan(mss);
        assertThat(tableName(nl.left())).isEqualTo("users");
    }

    @Test
    public void test_nestedloop_tables_are_not_switched_when_expected_numbers_of_rows_are_negative() {
        QueriedSelectRelation mss = e.analyze("select * from users left join locations on users.id = locations.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(-1, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(0, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        PlannerContext context = e.getPlannerContext();
        context.transactionContext().sessionSettings().setHashJoinEnabled(false);

        LogicalPlan operator = buildLogicalPlan(mss);
        assertThat(operator).isExactlyInstanceOf(NestedLoopJoin.class);

        Join nl = plan(mss, context);
        assertThat(tableName(nl.left())).isEqualTo("users");
        assertThat(tableName(nl.right())).isEqualTo("locations");
    }

    @Test
    public void test_nestedloop_tables_are_not_switched_when_rhs_expected_numbers_of_rows_are_negative_on_a_single_node() throws IOException {
        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable(USER_TABLE_DEFINITION)
            .addTable(TEST_DOC_LOCATIONS_TABLE_DEFINITION);

        QueriedSelectRelation mss = e.analyze("select * from users left join locations on users.id = locations.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(0, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(-1, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        PlannerContext context = e.getPlannerContext();
        context.transactionContext().sessionSettings().setHashJoinEnabled(false);

        LogicalPlan operator = buildLogicalPlan(mss, context);
        assertThat(operator).isExactlyInstanceOf(NestedLoopJoin.class);

        Join nl = plan(mss, context);
        assertThat(tableName(nl.left())).isEqualTo("users");
        assertThat(tableName(nl.right())).isEqualTo("locations");
    }

    @Test
    public void test_hashjoin_tables_are_not_switched_when_expected_numbers_of_rows_are_negative() {
        QueriedSelectRelation mss = e.analyze("select users.name, locations.id " +
                                              "from users " +
                                              "join locations on users.id = locations.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(-1, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(0, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        LogicalPlan plan = buildLogicalPlan(mss);
        assertThat(plan).isEqualTo("""
            Eval[name, id]
              └ HashJoin[INNER | (id = id)]
                ├ Collect[doc.users | [name, id] | true]
                └ Collect[doc.locations | [id] | true]""");

        var hashjoin = plan.sources().getFirst();
        assertThat(hashjoin).isExactlyInstanceOf(HashJoin.class);

        Join join = buildJoin(hashjoin);
        assertThat(tableName(join.left())).isEqualTo("users");
        assertThat(tableName(join.right())).isEqualTo("locations");
    }

    @Test
    public void testNestedLoop_TablesAreSwitchedIfBlockJoinAndRightIsSmallerThanLeft() throws IOException {
        // blockNL is only possible on single node clusters
        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable("create table j.left_table (id int)")
            .addTable("create table j.right_table (id int)");
        RelationName leftName = new RelationName("j", "left_table");
        RelationName rightName = new RelationName("j", "right_table");

        PlannerContext context = e.getPlannerContext();
        context.transactionContext().sessionSettings().setHashJoinEnabled(false);

        QueriedSelectRelation mss = e.analyze("select * from j.left_table as l left join j.right_table as r on l.id = r.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(leftName, new Stats(10, 0, Map.of()));
        rowCountByTable.put(rightName, new Stats(10_000, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        Join nl = plan(mss);
        assertThat(tableName(nl.left())).isEqualTo(leftName.name());
        assertThat(nl.joinPhase().joinType()).isEqualTo(JoinType.LEFT);

        rowCountByTable.put(leftName, new Stats(10_000, 0, Map.of()));
        rowCountByTable.put(rightName, new Stats(10, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        nl = plan(mss);
        assertThat(tableName(nl.left())).isEqualTo(rightName.name());
        assertThat(nl.joinPhase().joinType()).isEqualTo(JoinType.RIGHT);  // ensure that also the join type inverted
    }

    @Test
    public void testNestedLoop_TablesAreNotSwitchedIfLeftHasAPushedDownOrderBy() {
        QueriedSelectRelation mss = e.analyze("select users.id from users, locations where users.id = locations.id order by users.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(10, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(5_000, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        PlannerContext context = e.getPlannerContext();
        context.transactionContext().sessionSettings().setHashJoinEnabled(false);

        Join nl = plan(mss, context);
        assertList(((Collect) nl.left()).collectPhase().toCollect()).isSQL("doc.users.id");
        assertThat(nl.resultDescription().orderBy()).isNotNull();
    }

    @Test
    public void testNestedLoop_TablesAreNotSwitchedAfterOrderByPushDown() {
        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(10, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(1000, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        QueriedSelectRelation mss = e.analyze("select users.id from users, locations " +
                  "where users.id = locations.id order by users.id");

        PlannerContext context = e.getPlannerContext();
        context.transactionContext().sessionSettings().setHashJoinEnabled(false);

        LogicalPlan plan = buildLogicalPlan(mss, context);
        assertThat(plan).isEqualTo("""
            Eval[id]
              └ NestedLoopJoin[INNER | (id = id)]
                ├ OrderBy[id ASC]
                │  └ Collect[doc.users | [id] | true]
                └ Collect[doc.locations | [id] | true]""");

        var join = buildJoin(plan, context);
        assertThat(join.resultDescription().orderBy()).isNotNull();
    }

    @Test
    public void testHashJoin_TableOrderInLogicalAndExecutionPlan() {
        QueriedSelectRelation mss = e.analyze("select users.name, locations.id " +
                                              "from users " +
                                              "join locations on users.id = locations.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(100, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(10, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        LogicalPlan plan = buildLogicalPlan(mss);
        assertThat(plan).isEqualTo(
            """
                Eval[name, id]
                  └ HashJoin[INNER | (id = id)]
                    ├ Collect[doc.users | [name, id] | true]
                    └ Collect[doc.locations | [id] | true]"""
        );
        var hashJoin = plan.sources().getFirst();
        assertThat(hashJoin).isExactlyInstanceOf(HashJoin.class);
        assertThat(((HashJoin) hashJoin).rhs().relationNames())
            .as("Smaller table must be on the right-hand-side")
            .containsExactly(TEST_DOC_LOCATIONS_TABLE_IDENT);

        Join join = buildJoin(hashJoin);
        assertThat(tableName(join.left())).isEqualTo("users");
        assertThat(tableName(join.right())).isEqualTo("locations");
    }

    @Test
    public void testHashJoin_TablesSwitchWhenRightBiggerThanLeft() {
        QueriedSelectRelation mss = e.analyze("select users.name, locations.id " +
                                              "from users " +
                                              "join locations on users.id = locations.id");

        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(USER_TABLE_IDENT, new Stats(10, 0, Map.of()));
        rowCountByTable.put(TEST_DOC_LOCATIONS_TABLE_IDENT, new Stats(100, 0, Map.of()));
        e.updateTableStats(rowCountByTable);

        LogicalPlan plan = buildLogicalPlan(mss);
        assertThat(plan).isEqualTo("""
            Eval[name, id]
              └ HashJoin[INNER | (id = id)]
                ├ Collect[doc.locations | [id] | true]
                └ Collect[doc.users | [name, id] | true]""");

        LogicalPlan hashjoin = plan.sources().getFirst();
        assertThat(hashjoin).isExactlyInstanceOf(HashJoin.class);
        assertThat(((HashJoin) hashjoin).lhs().relationNames())
            .as("Smaller table must be on the left-hand-side")
            .containsExactly(TEST_DOC_LOCATIONS_TABLE_IDENT);

        Join join = buildJoin(hashjoin);
        assertThat(tableName(join.left())).isEqualTo("locations");
    }

    @Test
    public void testMultipleHashJoins() {
        QueriedSelectRelation mss = e.analyze("select * " +
                                              "from t1 inner join t2 on t1.a = t2.b " +
                                              "inner join t3 on t3.c = t2.b");

        LogicalPlan operator = buildLogicalPlan(mss);
        assertThat(operator).isExactlyInstanceOf(HashJoin.class);
        LogicalPlan leftPlan = ((HashJoin) operator).lhs;
        assertThat(leftPlan).isExactlyInstanceOf(HashJoin.class);

        Join join = buildJoin(operator);
        assertThat(join.joinPhase()).isExactlyInstanceOf(HashJoinPhase.class);
        assertThat(join.left()).isExactlyInstanceOf(Join.class);
        assertThat(((Join)join.left()).joinPhase()).isExactlyInstanceOf(HashJoinPhase.class);
    }

    @Test
    public void test_nested_hash_join_is_not_executed_distributed() {
        QueriedSelectRelation mss = e.analyze("select * " +
                                              "from t1 inner join t2 on t1.a = t2.b " +
                                              "inner join t3 on t3.c = t2.b");

        var plannerCtx = e.getPlannerContext();
        Join join = plan(mss, plannerCtx);
        Join nestedJoin = (Join) join.left();

        assertThat(nestedJoin.joinPhase().nodeIds())
            .as("A nested join is executed on the handler node only, see PlanHint.AVOID_DISTRIBUTED_JOIN")
            .containsExactly(plannerCtx.handlerNode());
        assertThat(((Collect) nestedJoin.left()).collectPhase().distributionInfo())
            .isEqualTo(DistributionInfo.DEFAULT_BROADCAST);
        assertThat(((Collect) nestedJoin.right()).collectPhase().distributionInfo())
            .isEqualTo(DistributionInfo.DEFAULT_BROADCAST);

        assertThat(((Collect) join.right()).collectPhase().distributionInfo().distributionType())
            .as("The outermost join is still executed distributed")
            .isEqualTo(DistributionType.MODULO);
        assertThat(nestedJoin.joinPhase().distributionInfo().distributionType())
            .as("The outermost join re-distributes the output of the nested join")
            .isEqualTo(DistributionType.MODULO);
    }

    @Test
    public void test_nested_nested_loop_join_is_not_executed_distributed() {
        // Explicit join conditions are required, an implicit cross join with a filter on top is
        // never executed distributed, because `isFiltered` is false
        QueriedSelectRelation mss = e.analyze("select * " +
                                              "from t1 inner join t2 on t1.a > t2.b " +
                                              "inner join t3 on t3.c > t2.b");

        var plannerCtx = e.getPlannerContext();
        plannerCtx.transactionContext().sessionSettings().setHashJoinEnabled(false);
        Join join = plan(mss, plannerCtx);
        Join nestedJoin = (Join) join.left();

        assertThat(nestedJoin.joinPhase().name())
            .as("A nested join is not executed distributed, see PlanHint.AVOID_DISTRIBUTED_JOIN")
            .isEqualTo("nested-loop");
        assertThat(join.joinPhase().name())
            .as("The outermost join is still executed distributed")
            .isEqualTo("distributed-nested-loop");
    }

    @Test
    public void test_nested_loop_join_without_a_parent_join_is_executed_distributed() {
        // Simple join doesn't set PlanHint.AVOID_DISTRIBUTED_JOIN, so it is still executed distributed
        QueriedSelectRelation mss = e.analyze("select * from t1 inner join t2 on t1.a > t2.b");

        var plannerCtx = e.getPlannerContext();
        plannerCtx.transactionContext().sessionSettings().setHashJoinEnabled(false);
        Join join = plan(mss, plannerCtx);

        assertThat(join.joinPhase().name()).isEqualTo("distributed-nested-loop");
    }

    @Test
    public void testMixedHashJoinNestedLoop() {
        QueriedSelectRelation mss = e.analyze("select * " +
                                              "from t1 inner join t2 on t1.a = t2.b " +
                                              "left join t3 on t3.c > t2.b");

        LogicalPlan operator = buildLogicalPlan(mss);
        assertThat(operator).isExactlyInstanceOf(NestedLoopJoin.class);
        LogicalPlan leftPlan = ((NestedLoopJoin) operator).lhs;
        assertThat(leftPlan).isExactlyInstanceOf(HashJoin.class);

        Join join = buildJoin(operator);
        assertThat(join.joinPhase()).isExactlyInstanceOf(NestedLoopPhase.class);
        assertThat(join.left()).isExactlyInstanceOf(Join.class);
        assertThat(((Join)join.left()).joinPhase()).isExactlyInstanceOf(HashJoinPhase.class);
    }

    @Test
    public void testBlockNestedLoopWhenTableSizeUnknownAndOneExecutionNode() throws IOException {
        // rebuild executor + cluster state with 1 node
        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T4_DEFINITION);

        QueriedSelectRelation mss = e.analyze("select * from t1, t4");

        LogicalPlan operator = buildLogicalPlan(mss);
        assertThat(operator).isExactlyInstanceOf(NestedLoopJoin.class);

        Join join = buildJoin(operator);
        assertThat(join.joinPhase()).isExactlyInstanceOf(NestedLoopPhase.class);
        NestedLoopPhase joinPhase = (NestedLoopPhase) join.joinPhase();
        assertThat(joinPhase.blockNestedLoop).isTrue();
    }

    @Test
    public void testBlockNestedLoopWhenLeftSideIsSmallerAndOneExecutionNode() throws IOException {
        TableStats tableStats = new TableStats();
        Map<RelationName, Stats> stats = new HashMap<>();
        stats.put(T3.T1, new Stats(23, 64, Map.of()));
        stats.put(T3.T4, new Stats(42, 64, Map.of()));
        tableStats.updateTableStats(stats::get);

        // rebuild executor + cluster state with 1 node
        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T4_DEFINITION);

        QueriedSelectRelation mss = e.analyze("select * from t1, t4");

        LogicalPlan operator = buildLogicalPlan(mss);
        assertThat(operator).isExactlyInstanceOf(NestedLoopJoin.class);

        Join join = buildJoin(operator);
        assertThat(join.joinPhase()).isExactlyInstanceOf(NestedLoopPhase.class);
        NestedLoopPhase joinPhase = (NestedLoopPhase) join.joinPhase();
        assertThat(joinPhase.blockNestedLoop).isTrue();

        assertThat(join.left()).isExactlyInstanceOf(Collect.class);
        // no table switch should have been made
        assertThat(tableName(join.left())).isEqualTo(T3.T1.name());
    }

    @Test
    public void testBlockNestedLoopWhenRightSideIsSmallerAndOneExecutionNode() throws IOException {
        // rebuild executor + cluster state with 1 node
        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T4_DEFINITION);

        e.updateTableStats(Map.of(
            T3.T1, new Stats(23, 64, Map.of()),
            T3.T4, new Stats(42, 64, Map.of())
        ));

        QueriedSelectRelation mss = e.analyze("select * from t4, t1");

        LogicalPlan operator = buildLogicalPlan(mss);
        assertThat(operator).isExactlyInstanceOf(NestedLoopJoin.class);

        Join join = buildJoin(operator);
        assertThat(join.joinPhase()).isExactlyInstanceOf(NestedLoopPhase.class);
        NestedLoopPhase joinPhase = (NestedLoopPhase) join.joinPhase();
        assertThat(joinPhase.blockNestedLoop).isTrue();

        assertThat(join.left()).isExactlyInstanceOf(Collect.class);
        // right side will be flipped to the left
        assertThat(tableName(join.left())).isEqualTo(T3.T1.name());
    }

    @Test
    public void testNoBlockNestedLoopWithOrderBy() throws IOException {
        // rebuild executor + cluster state with 1 node
        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable(T3.T1_DEFINITION)
            .addTable(T3.T4_DEFINITION);

        e.updateTableStats(Map.of(
            T3.T1, new Stats(23, 64, Map.of()),
            T3.T4, new Stats(42, 64, Map.of())
        ));

        var plannerCtx = e.getPlannerContext();

        QueriedSelectRelation mss = e.analyze("select * from t1, t4 order by t1.x");
        LogicalPlanner logicalPlanner = new LogicalPlanner(
            e.nodeCtx,
            new ForeignDataWrappers(Settings.EMPTY, clusterService, e.nodeCtx, THREAD_POOL),
            () -> clusterService.state().nodes().getMinNodeVersion()
        );
        LogicalPlan operator = logicalPlanner.plan(mss, plannerCtx);
        ExecutionPlan build = operator.build(
            mock(DependencyCarrier.class), plannerCtx, Set.of(), projectionBuilder, -1, 0, null, null, Row.EMPTY, SubQueryResults.EMPTY);

        assertThat((((NestedLoopPhase) ((Join) build).joinPhase())).blockNestedLoop).isFalse();
    }

    @Test
    public void test_extra_eval_operator_from_hash_join_reorder_works_with_fetch() throws Exception {
        // https://github.com/crate/crate/issues/18876

        resetClusterService();
        e = SQLExecutor.of(clusterService)
            .addTable(
                """
                CREATE TABLE "doc"."user_session" (
                    "event_time" TIMESTAMP WITH TIME ZONE,
                    "domain" TEXT,
                    "user_id" TEXT
                )
                """
            )
            .addView(
                new RelationName("doc", "user_session_visitortype"),
                """
                WITH first_visit AS (
                  SELECT
                  "user_id",
                  MIN("event_time") AS "first_event_time"
                  FROM "doc"."user_session"
                  GROUP BY "user_id"
                )
                SELECT
                  CASE
                    WHEN "user_session"."event_time" = "first_visit"."first_event_time"
                    THEN 'new_user'
                    ELSE 'returning_user'
                  END AS "user_type",
                  "user_session"."domain",
                  "user_session"."event_time",
                  "user_session"."user_id"
                FROM "doc"."user_session"
                JOIN first_visit
                  ON "user_session"."user_id" = "first_visit"."user_id";
                """
            );

        // Forces hash-join re-order
        e.updateTableStats(Map.of(
            new RelationName("doc", "user_session"), new Stats(100_000, 64, Map.of())
        ));

        LogicalPlan plan = e.logicalPlan(
            "select user_type, domain from doc.user_session_visitortype where domain = 'example.com' limit 1");

        // This used to have an Eval with a `CASE WHEN (event_time = first_event_time)` beneath
        // the Limit because the ReorderHashJoin rule adds a `Eval` node to retain output order
        // This resulted in an `Can't handle Symbol [SimpleReference: event_time]` error because `event_time` is not an output of the Join, but is fetched
        assertThat(plan).hasOperators(
            "Rename[user_type, domain] AS doc.user_session_visitortype",
            "  └ Eval[CASE WHEN (event_time = first_event_time) THEN 'new_user' ELSE 'returning_user' END AS user_type, domain]",
            "    └ Fetch[event_time, domain, first_event_time]",
            "      └ Limit[1;0]",
            "        └ Eval[_fetchid, first_event_time]",
            "          └ HashJoin[INNER | (user_id = user_id)]",
            "            ├ Rename[user_id, first_event_time] AS first_visit",
            "            │  └ Eval[user_id, min(event_time) AS first_event_time]",
            "            │    └ GroupHashAggregate[user_id | min(event_time)]",
            "            │      └ Collect[doc.user_session | [event_time, user_id] | true]",
            "            └ Collect[doc.user_session | [_fetchid, user_id] | (domain = 'example.com')]"
        );
    }

    @Test
    public void testPlanChainedJoinsWithWindowFunctionInOutput() {
        QueriedSelectRelation mss = e.analyze("SELECT t1.a, t2.b, row_number() OVER(ORDER BY t3.z) " +
                                              "FROM t1 t1 " +
                                              "JOIN t2 t2 on t1.a = t2.b " +
                                              "JOIN t3 t3 on t3.c = t2.b");
        LogicalPlanner logicalPlanner = new LogicalPlanner(
            e.nodeCtx,
            new ForeignDataWrappers(Settings.EMPTY, clusterService, e.nodeCtx, THREAD_POOL),
            () -> clusterService.state().nodes().getMinNodeVersion()
        );

        var plannerCtx = e.getPlannerContext();
        plannerCtx.transactionContext().sessionSettings().setHashJoinEnabled(false);

        LogicalPlan join = logicalPlanner.plan(mss, plannerCtx);
        WindowAgg windowAggOperator = (WindowAgg) ((Eval) ((RootRelationBoundary) join).source).source;
        assertThat(join.outputs()).contains(windowAggOperator.windowFunctions().getFirst());
    }

    @Test
    public void testSameOutputIsNotDeDuplicated() throws Exception {
        resetClusterService(); // drop existing tables
        SQLExecutor e = SQLExecutor.of(clusterService)
            .addTable("create table t1 (x int)")
            .addTable("create table t2 (x int)");
        String statement = "select * from (select * from t1, t2) tjoin";
        var logicalPlan = e.logicalPlan(statement);
        var expectedPlan =
            """
            Rename[x, x] AS tjoin
              └ NestedLoopJoin[CROSS]
                ├ Collect[doc.t1 | [x] | true]
                └ Collect[doc.t2 | [x] | true]
            """;
        assertThat(logicalPlan).isEqualTo(expectedPlan);

        Join join = e.plan(statement);
        assertThat(join.joinPhase().projections().getFirst().outputs()).satisfiesExactly(
            isInputColumn(0),
            isInputColumn(1));
    }

    @Test
    public void test_join_with_alias_and_order_by_alias_with_limit_creates_valid_plan() throws Exception {
        LogicalPlan plan = e.logicalPlan("""
            select users.name as usr from users, t1
            order by usr
            limit 10
            """);

        assertThat(plan).isEqualTo(
            """
            Eval[name AS usr]
              └ Limit[10;0]
                └ NestedLoopJoin[CROSS]
                  ├ OrderBy[name ASC]
                  │  └ Collect[doc.users | [name] | true]
                  └ Collect[doc.t1 | [] | true]
            """
        );
    }

    @Test
    public void testForbidJoinWhereMatchOnBothTables() throws Exception {
        assertThatThrownBy(
            () -> e.plan("select * from t1, t2 " +
                         "where match(t1.a, 'Lanistas experimentum!') or match(t2.b, 'Rationes ridetis!')"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessageEndingWith("Using constructs like `match(r1.c) OR match(r2.c)` is not supported.");
    }

    /**
     * This scenario will result having a {@link io.crate.analyze.relations.AbstractTableRelation} as a direct
     * child of the {@link QueriedSelectRelation} instead of a {@link io.crate.analyze.QueriedSelectRelation} before ANY optimization
     * and validates that the plan can be build.
     *
     */
    @Test
    public void test_subscript_inside_query_spec_of_a_join_is_part_of_the_source_outputs() {
        var logicalPlan = e.logicalPlan("select users.name" +
                                            " from users, t1" +
                                            " where t1.a = users.address['postcode']");
        var expectedPlan =
            """
            Eval[name]
              └ HashJoin[INNER | (a = address['postcode'])]
                ├ Collect[doc.users | [name, address['postcode']] | true]
                └ Collect[doc.t1 | [a] | true]
            """;
        assertThat(logicalPlan).isEqualTo(expectedPlan);

        // Same using an table alias (MSS -> AliasAnalyzedRelation -> AbstractTableRelation)
        logicalPlan = e.logicalPlan("select u.name" +
                                        " from users u, t1" +
                                        " where t1.a = u.address['postcode']");
        expectedPlan =
            """
            Eval[name]
              └ HashJoin[INNER | (a = address['postcode'])]
                ├ Rename[name, address['postcode']] AS u
                │  └ Collect[doc.users | [name, address['postcode']] | true]
                └ Collect[doc.t1 | [a] | true]
            """;
        assertThat(logicalPlan).isEqualTo(expectedPlan);
    }

    @Test
    public void test_filter_on_aliased_symbol_is_moved_below_join_if_left_join_can_be_rewritten_to_inner_join() throws Exception {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("""
                CREATE TABLE doc."metric_mini" (
                    "ts" TIMESTAMP WITH TIME ZONE,
                    "ts_production" TIMESTAMP WITH TIME ZONE
                )
            """
            )
            .addView(
                new RelationName("doc", "v1"),
                """
                    SELECT "b".ts_production AS "start"
                    FROM (
                        SELECT MAX(ts) AS max_ts FROM doc.metric_mini
                    ) last_record
                    LEFT JOIN metric_mini b ON "b".ts_production = "last_record"."max_ts"
                """
            );

        LogicalPlan plan = executor.logicalPlan(
            "SELECT * FROM v1 WHERE start >= '2021-12-01' and start <= '2021-12-01 00:59:59'");
        String expectedPlan =
            """
            Rename[start] AS doc.v1
              └ Eval[ts_production AS start]
                └ HashJoin[INNER | (ts_production = max_ts)]
                  ├ Rename[max_ts] AS last_record
                  │  └ Eval[max(ts) AS max_ts]
                  │    └ HashAggregate[max(ts)]
                  │      └ Collect[doc.metric_mini | [ts] | true]
                  └ Rename[ts_production] AS b
                    └ Collect[doc.metric_mini | [ts_production] | ((ts_production AS start >= 1638316800000) AND (ts_production AS start <= 1638320399000))]
            """;
        assertThat(plan).isEqualTo(expectedPlan);

        plan = executor.logicalPlan(
            "SELECT * FROM v1 WHERE start >= ? and start <= ?");
        expectedPlan =
            """
            Rename[start] AS doc.v1
              └ Eval[ts_production AS start]
                └ HashJoin[INNER | (ts_production = max_ts)]
                  ├ Rename[max_ts] AS last_record
                  │  └ Eval[max(ts) AS max_ts]
                  │    └ HashAggregate[max(ts)]
                  │      └ Collect[doc.metric_mini | [ts] | true]
                  └ Rename[ts_production] AS b
                    └ Collect[doc.metric_mini | [ts_production] | ((ts_production AS start >= $1) AND (ts_production AS start <= $2))]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    /**
     * Verifies a bug fix
     * See: <a href="https://github.com/crate/crate/issues/13942"/>
     */
    @Test
    public void test_can_create_execution_plan_from_join_condition_depending_on_multiple_tables() {
        LogicalPlan logicalPlan = e.logicalPlan("""
            SELECT * FROM t1 CROSS JOIN t2 INNER JOIN t3 ON t3.z = t1.x AND t3.z = t2.y
            """);
        assertThat(logicalPlan).hasOperators(
            "Eval[a, x, i, b, y, i, c, z]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [a, x, i] | true]",
            "    │  └ Collect[doc.t3 | [c, z] | true]",
            "    └ Collect[doc.t2 | [b, y, i] | true]"
        );
    }

    @Test
    public void test_can_create_execution_plan_from_join_condition_depending_on_multiple_aliased_tables() throws Exception {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("""
                CREATE TABLE IF NOT EXISTS sensor_readings (
                    "time" TIMESTAMP WITH TIME ZONE NOT NULL,
                    "sensor_id" INTEGER NOT NULL,
                    "battery_level" DOUBLE PRECISION)
            """
            );
        String statement = """
            SELECT
                time_series."time",
                sensors.sensor_id,
                readings.battery_level
            FROM generate_series(
                '2022-02-09 10:00:00',
                '2022-02-09 10:10:00',
                '1 minute'::INTERVAL
            ) time_series ("time")
            CROSS JOIN UNNEST([1]) sensors(sensor_id)
            LEFT JOIN sensor_readings readings
                ON time_series.time = readings.time AND sensors.sensor_id = readings.sensor_id
            """;
        LogicalPlan logicalPlan = executor.logicalPlan(statement);
        assertThat(logicalPlan).isEqualTo(
            """
            Eval[time, sensor_id, battery_level]
              └ HashJoin[LEFT | ((time = time) AND (sensor_id = sensor_id))]
                ├ NestedLoopJoin[CROSS]
                │  ├ Rename[time] AS time_series
                │  │  └ TableFunction[generate_series | [generate_series] | true]
                │  └ Rename[sensor_id] AS sensors
                │    └ TableFunction[unnest | [unnest] | true]
                └ Rename[battery_level, time, sensor_id] AS readings
                  └ Collect[doc.sensor_readings | [battery_level, time, sensor_id] | true]
            """
        );

        Object plan = executor.plan(statement);
        assertThat(plan).isExactlyInstanceOf(Join.class);
    }

    /**
     * <a href=https://github.com/crate/crate/issues/11404/>
     */
    @Test
    public void test_constant_expression_in_left_join_condition_is_pushed_down_to_relation() throws Exception {
        LogicalPlan logicalPlan = e.logicalPlan(
            "select doc.t1.*, doc.t2.b from doc.t1 join doc.t2 on doc.t1.x = doc.t2.y and doc.t2.b = 'abc'");

        assertThat(logicalPlan).isEqualTo(
            """
            Eval[a, x, i, b]
              └ HashJoin[INNER | (x = y)]
                ├ Collect[doc.t1 | [a, x, i] | true]
                └ Collect[doc.t2 | [b, y] | (b = 'abc')]
            """);
    }

    @Test
    public void test_rewrite_left_join_to_inner_with_subquery() {
        String statement =
            """
            SELECT *
            FROM t1
            LEFT JOIN t2 USING (i)
            WHERE t2.y IN (SELECT z FROM t3);
            """;
        LogicalPlan logicalPlan = e.logicalPlan(statement);
        assertThat(logicalPlan).isEqualTo(
            """
            MultiPhase
              └ HashJoin[INNER | (i = i)]
                ├ Collect[doc.t1 | [a, x, i] | true]
                └ Collect[doc.t2 | [b, y, i] | (y = ANY((SELECT z FROM (doc.t3))))]
              └ OrderBy[z ASC]
                └ Collect[doc.t3 | [z] | true]
            """);

        Object plan = e.plan(statement);
        assertThat(plan).isExactlyInstanceOf(Merge.class);
        assertThat(((Merge) plan).subPlan()).isExactlyInstanceOf(Join.class);
    }

    /**
     * <a href=https://github.com/crate/crate/issues/13592/>
     */
    public void test_correlated_subquery_can_access_all_tables_from_outer_query_that_joins_multiple_tables() throws IOException {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("create table a (x int, y int, z int)")
            .addTable("create table b (x int, y int, z int)")
            .addTable("create table c (x int, y int, z int)")
            .addTable("create table d (x int, y int, z int)");
        LogicalPlan logicalPlan = executor.logicalPlan(
            "select (select 1 where a.x=1 and b.x=1 and c.x=1) from a,b,c,d"
        );
        assertThat(logicalPlan).isEqualTo(
            """
            Eval[(SELECT 1 FROM (empty_row))]
              └ CorrelatedJoin[x, x, x, (SELECT 1 FROM (empty_row))]
                └ NestedLoopJoin[CROSS]
                  ├ NestedLoopJoin[CROSS]
                  │  ├ NestedLoopJoin[CROSS]
                  │  │  ├ Collect[doc.a | [x] | true]
                  │  │  └ Collect[doc.b | [x] | true]
                  │  └ Collect[doc.c | [x] | true]
                  └ Collect[doc.d | [] | true]
                └ SubPlan
                  └ Eval[1]
                    └ Limit[2;0]
                      └ Filter[(((x = 1) AND (x = 1)) AND (x = 1))]
                        └ TableFunction[empty_row | [] | true]
            """
        );
    }

    @Test
    public void test_nested_join_pair_ordering() throws Exception {
        QueriedSelectRelation relation = e.analyze(
            """
                SELECT *
                FROM
                t1
                  JOIN (t2 JOIN t3 ON t2.i = t3.z)
                  ON t1.i = t2.i
                """
        );

        JoinRelation joinRelation = (JoinRelation) relation.from().getFirst();
        assertThat(joinRelation.left().relationName().name()).isEqualTo("t1");
        JoinRelation nested = (JoinRelation) joinRelation.right();
        assertThat(nested.left().relationName().name()).isEqualTo("t2");
        assertThat(nested.right().relationName().name()).isEqualTo("t3");

    }

    @Test
    public void test_nested_joins_with_sub_query_join_pair_ordering() throws Exception {

        LogicalPlan logicalPlan = e.logicalPlan(
                """
                  SELECT *
                      FROM t1
                      JOIN t2 on (t1.i = t2.i)
                      JOIN (select 1 as foo) temp ON (temp.foo = t1.i AND t2.i = temp.foo)
                  """);

        assertThat(logicalPlan).hasOperators(
            "HashJoin[INNER | ((i = foo) AND (i = foo))]",
            "  ├ HashJoin[INNER | (i = i)]",
            "  │  ├ Collect[doc.t1 | [a, x, i] | true]",
            "  │  └ Collect[doc.t2 | [b, y, i] | true]",
            "  └ Rename[foo] AS temp",
            "    └ Eval[1 AS foo]",
            "      └ TableFunction[empty_row | [] | true]"
        );
    }

    @Test
    public void test_nested_join_pg_query_join_pair_ordering() {
        LogicalPlan logicalPlan = e.logicalPlan(
            """
                SELECT
                  c.oid,
                  a.attnum,
                  a.attname,
                  c.relname,
                  n.nspname,
                  a.attnotnull
                  OR (
                    t.typtype = 'd'
                    AND t.typnotnull
                  ),
                  a.attidentity != ''
                  OR pg_catalog.pg_get_expr(d.adbin, d.adrelid) LIKE '%nextval(%'
                FROM
                  pg_catalog.pg_class c
                  JOIN pg_catalog.pg_namespace n ON (c.relnamespace = n.oid)
                  JOIN pg_catalog.pg_attribute a ON (c.oid = a.attrelid)
                  JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid)
                  LEFT JOIN pg_catalog.pg_attrdef d ON (
                    d.adrelid = a.attrelid
                    AND d.adnum = a.attnum
                  )
                  JOIN (
                    SELECT
                      -2002935028 AS oid,
                      1 AS attnum
                    UNION ALL
                    SELECT
                      -2002935028,
                      2
                  ) vals ON (
                    c.oid = vals.oid
                    AND a.attnum = vals.attnum
                  )
                """
        );

        assertThat(logicalPlan).hasOperators(
            "Eval[oid, attnum, attname, relname, nspname, (attnotnull OR ((typtype = 'd') AND typnotnull)), ((NOT (attidentity = '')) OR (pg_catalog.pg_get_expr(adbin, adrelid) LIKE '%nextval(%'))]",
            "  └ HashJoin[INNER | ((oid = cast(oid AS REGCLASS)) AND (attnum = attnum))]",
            "    ├ HashJoin[LEFT | ((attrelid = adrelid) AND (attnum = adnum))]",
            "    │  ├ HashJoin[INNER | (atttypid = oid)]",
            "    │  │  ├ HashJoin[INNER | (attrelid = oid)]",
            "    │  │  │  ├ HashJoin[INNER | (relnamespace = oid)]",
            "    │  │  │  │  ├ Rename[oid, relname, relnamespace] AS c",
            "    │  │  │  │  │  └ Collect[pg_catalog.pg_class | [oid, relname, relnamespace] | true]",
            "    │  │  │  │  └ Rename[nspname, oid] AS n",
            "    │  │  │  │    └ Collect[pg_catalog.pg_namespace | [nspname, oid] | true]",
            "    │  │  │  └ Rename[attnum, attname, attnotnull, attidentity, attrelid, atttypid] AS a",
            "    │  │  │    └ Collect[pg_catalog.pg_attribute | [attnum, attname, attnotnull, attidentity, attrelid, atttypid] | true]",
            "    │  │  └ Rename[typtype, typnotnull, oid] AS t",
            "    │  │    └ Collect[pg_catalog.pg_type | [typtype, typnotnull, oid] | true]",
            "    │  └ Rename[adbin, adrelid, adnum] AS d",
            "    │    └ Collect[pg_catalog.pg_attrdef | [adbin, adrelid, adnum] | true]",
            "    └ Rename[oid, attnum] AS vals",
            "      └ Union[oid, attnum]",
            "        ├ Eval[-2002935028 AS oid, 1 AS attnum]",
            "        │  └ TableFunction[empty_row | [] | true]",
            "        └ Eval[-2002935028, 2]",
            "          └ TableFunction[empty_row | [] | true]"
        );

    }

    @Test
    public void test_multiple_nested_join_succeed() throws Exception {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("create table a (x int)")
            .addTable("create table b (y int)")
            .addTable("create table c (z int)");

        var stmt = """
            SELECT
              y, z
            FROM
              a
              JOIN (
                b
                JOIN (
                  c
                  JOIN a ON c.z = a.x
                ) temp1 ON b.y = temp1.x
              ) temp2 on a.x = temp2.x;
            """;

        LogicalPlan logicalPlan = executor.logicalPlan(stmt);
        assertThat(logicalPlan).hasOperators(
            "Eval[y, z]",
            "  └ HashJoin[INNER | (x = x)]",
            "    ├ Collect[doc.a | [x] | true]",
            "    └ Rename[y, z, x] AS temp2",
            "      └ HashJoin[INNER | (y = x)]",
            "        ├ Collect[doc.b | [y] | true]",
            "        └ Rename[z, x] AS temp1",
            "          └ HashJoin[INNER | (x = z)]",
            "            ├ Collect[doc.c | [z] | true]",
            "            └ Collect[doc.a | [x] | true]"
        );
    }

    @Test
    public void test_join_using_non_matching_column_types_raises_error() throws Exception {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("create table a (value int)")
            .addTable("create table b (value string)");

        assertThatThrownBy(() -> executor.analyze("SELECT * FROM a INNER JOIN b USING (value)"))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("JOIN/USING types integer and text varying cannot be matched");
    }

    @Test
    public void test_nested_joins_with_using_duplicate_columns_raises_error() throws Exception {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("CREATE TABLE j1 (x INT)")
            .addTable("CREATE TABLE j2 (x INT)")
            .addTable("CREATE TABLE j3 (x INT)");

        assertThatThrownBy(() -> executor.analyze(
            """
            SELECT *
                FROM (j2 JOIN j3 ON j2.x = j3.x)
                JOIN J1
                USING(x);
            """
        ))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("common column name x appears more than once in left table");

        assertThatThrownBy(() -> executor.analyze(
            """
            SELECT *
                FROM j1
                JOIN (j2 JOIN j3 ON j2.x = j3.x)
                USING(x);
            """
        ))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("common column name x appears more than once in right table");

    }

    @Test
    public void test_nested_joins_with_non_existing_columns_raises_error() throws Exception {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("CREATE TABLE j1 (x INT)")
            .addTable("CREATE TABLE j2 (z INT)")
            .addTable("CREATE TABLE j3 (z INT)");

        assertThatThrownBy(() -> executor.analyze(
            """
            SELECT *
                FROM (j2 JOIN j3 ON j2.z = j3.z)
                JOIN J1
                USING(x);
            """
        ))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("column x specified in USING clause does not exist in left table");

        assertThatThrownBy(() -> executor.analyze(
            """
            SELECT *
                FROM j1
                JOIN (j2 JOIN j3 ON j2.z = j3.z)
                USING(x);
            """
        ))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("column x specified in USING clause does not exist in right table");

    }

    @Test
    public void test_using_clause_specifying_multiple_columns_with_a_non_existing_column_raises_error() throws IOException {
        var executor = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("CREATE TABLE j1 (x INT, y INT)")
            .addTable("CREATE TABLE j2 (x INT)");

        assertThatThrownBy(() -> executor.analyze("SELECT * FROM j1 JOIN j2 USING(x, y)"))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("column y specified in USING clause does not exist in right table");

        // left and right sides swapped
        assertThatThrownBy(() -> executor.analyze("SELECT * FROM j2 JOIN j1 USING(x, y)"))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("column y specified in USING clause does not exist in left table");

        // column unknown from both sides
        assertThatThrownBy(() -> executor.analyze("SELECT * FROM j2 JOIN j1 USING(x, z)"))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("column z specified in USING clause does not exist in left table");
    }

    // Verifies a bug fix (and regression that was introduced with 5.2.4)
    // See https://github.com/crate/crate/issues/13808
    @Test
    public void test_nested_joins_with_explicit_and_implicit_join_condition() throws Exception {
        var executor = SQLExecutor.of(clusterService)
                .addTable("CREATE TABLE j1 (x INT)")
                .addTable("CREATE TABLE j2 (y INT)")
                .addTable("CREATE TABLE j3 (z INT)");
        LogicalPlan logicalPlan = executor.logicalPlan(
                "SELECT *" +
                " FROM j1 " +
                "   JOIN j2 ON j1.x = j2.y " +
                "   JOIN j3 ON j1.x = j3.z" +
                " WHERE j2.y = j3.z"
        );
        assertThat(logicalPlan).isEqualTo(
                """
              HashJoin[INNER | ((x = z) AND (y = z))]
                ├ HashJoin[INNER | (x = y)]
                │  ├ Collect[doc.j1 | [x] | true]
                │  └ Collect[doc.j2 | [y] | true]
                └ Collect[doc.j3 | [z] | true]
              """
        );
        // Variant with explicit and implicit join conditions swapped.
        // Due to internal ordering this behaved differently before.
        logicalPlan = executor.logicalPlan(
                "SELECT *" +
                " FROM j1 " +
                "   JOIN j2 ON j1.x = j2.y " +
                "   JOIN j3 ON j2.y = j3.z" +
                " WHERE j1.x = j3.z"
        );
        assertThat(logicalPlan).isEqualTo(
                """
              HashJoin[INNER | ((y = z) AND (x = z))]
                ├ HashJoin[INNER | (x = y)]
                │  ├ Collect[doc.j1 | [x] | true]
                │  └ Collect[doc.j2 | [y] | true]
                └ Collect[doc.j3 | [z] | true]
              """
        );
    }

    @Test
    public void test_relationnames_order_in_nested_loop_join() throws Exception {
        resetClusterService(); // drop existing tables
        var e = SQLExecutor.builder(clusterService)
            .setNumNodes(2)
            .build()
            .addTable("CREATE TABLE doc.t1 (a INT)")
            .addTable("CREATE TABLE doc.t2 (b INT)")
            .addTable("CREATE TABLE doc.t3 (c INT)");

        // optimizer_reorder_nested_loop_join moves the smaller table to the right side,
        // therefore we make t2 bigger and it becomes the top-most-left-table
        Map<RelationName, Stats> rowCountByTable = new HashMap<>();
        rowCountByTable.put(new RelationName(DocSchemaInfo.NAME, "t1"), new Stats(10, 10, Map.of()));
        rowCountByTable.put(new RelationName(DocSchemaInfo.NAME, "t2"), new Stats(200, 200, Map.of()));
        e.updateTableStats(rowCountByTable);

        QueriedSelectRelation mss = e.analyze(
            "Select * from t1 INNER JOIN t2 on t1.a = t2.b INNER JOIN T3 on t2.b = t3.c");

        var plannerCtx = e.getPlannerContext();
        plannerCtx.transactionContext().sessionSettings().setHashJoinEnabled(false);
        plannerCtx.transactionContext().sessionSettings().excludedOptimizerRules().remove(ReorderNestedLoopJoin.class);
        NestedLoopJoin result = (NestedLoopJoin) buildLogicalPlan(mss, plannerCtx);

        assertThat(result).isEqualTo(
            """
                NestedLoopJoin[INNER | (b = c)]
                  ├ Eval[a, b]
                  │  └ NestedLoopJoin[INNER | (a = b)]
                  │    ├ Collect[doc.t2 | [b] | true]
                  │    └ Collect[doc.t1 | [a] | true]
                  └ Collect[doc.t3 | [c] | true]"""
        );
        assertThat(result.relationNames().get(0).toString()).isEqualTo("doc.t2");
        assertThat(result.relationNames().get(1).toString()).isEqualTo("doc.t1");
        assertThat(result.relationNames().get(2).toString()).isEqualTo("doc.t3");
    }

    @Test
    public void test_push_constant_join_conditions_beneath_outer_joins() throws Exception {
        resetClusterService(); // drop existing tables
        var e = SQLExecutor.builder(clusterService)
            .build()
            .addTable("CREATE TABLE doc.t1 (a INT)")
            .addTable("CREATE TABLE doc.t2 (b INT)");

        QueriedSelectRelation mss = e.analyze("SELECT * FROM t1 RIGHT JOIN t2 ON t1.a = t2.b AND t1.a > 1");

        var plannerCtx = e.getPlannerContext();
        plannerCtx.transactionContext().sessionSettings().setHashJoinEnabled(false);
        var result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "NestedLoopJoin[RIGHT | (a = b)]",
            "  ├ Collect[doc.t1 | [a] | (a > 1)]",
            "  └ Collect[doc.t2 | [b] | true]"
        );
    }

    @Test
    public void test_right_outer_join_rewrite_to_left_outer_join() throws Exception {
        resetClusterService(); // drop existing tables
        var e = SQLExecutor.builder(clusterService)
            .build()
            .addTable("CREATE TABLE doc.t1 (a INT)")
            .addTable("CREATE TABLE doc.t2 (b INT)");

        QueriedSelectRelation mss = e.analyze("SELECT * FROM t1 RIGHT JOIN t2 ON t1.a = t2.b");

        var plannerCtx = e.getPlannerContext();
        var result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "Eval[a, b]",
            "  └ HashJoin[LEFT | (a = b)]",
            "    ├ Collect[doc.t2 | [b] | true]",
            "    └ Collect[doc.t1 | [a] | true]"
        );
    }

    @Test
    public void test_many_mized_implicit_and_explicit_joins() throws Exception {
        resetClusterService(); // drop existing tables
        var e = SQLExecutor.builder(clusterService)
            .build()
            .addTable("CREATE TABLE doc.t1(a integer)")
            .addTable("CREATE TABLE doc.t2(b integer)")
            .addTable("CREATE TABLE doc.t3(c integer)")
            .addTable("CREATE TABLE doc.t4(d integer)")
            .addTable("CREATE TABLE doc.t5(e integer)")
            .addTable("CREATE TABLE doc.t6(f integer)");


        QueriedSelectRelation mss = e.analyze("SELECT * FROM doc.t1 right join doc.t2 on true, doc.t3, doc.t4, doc.t5, doc.t6");
        var plannerCtx = e.getPlannerContext();
        var result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "NestedLoopJoin[CROSS]",
            "  ├ NestedLoopJoin[CROSS]",
            "  │  ├ NestedLoopJoin[CROSS]",
            "  │  │  ├ NestedLoopJoin[CROSS]",
            "  │  │  │  ├ NestedLoopJoin[RIGHT | true]",
            "  │  │  │  │  ├ Collect[doc.t1 | [a] | true]",
            "  │  │  │  │  └ Collect[doc.t2 | [b] | true]",
            "  │  │  │  └ Collect[doc.t3 | [c] | true]",
            "  │  │  └ Collect[doc.t4 | [d] | true]",
            "  │  └ Collect[doc.t5 | [e] | true]",
            "  └ Collect[doc.t6 | [f] | true]"
        );


        mss = e.analyze("SELECT * FROM doc.t1, doc.t2, doc.t3 right join doc.t4 on true, doc.t5, doc.t6");
        result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "NestedLoopJoin[CROSS]",
            "  ├ NestedLoopJoin[CROSS]",
            "  │  ├ NestedLoopJoin[CROSS]",
            "  │  │  ├ NestedLoopJoin[CROSS]",
            "  │  │  │  ├ Collect[doc.t1 | [a] | true]",
            "  │  │  │  └ Collect[doc.t2 | [b] | true]",
            "  │  │  └ NestedLoopJoin[RIGHT | true]",
            "  │  │    ├ Collect[doc.t3 | [c] | true]",
            "  │  │    └ Collect[doc.t4 | [d] | true]",
            "  │  └ Collect[doc.t5 | [e] | true]",
            "  └ Collect[doc.t6 | [f] | true]"
        );

        mss = e.analyze("SELECT * FROM doc.t1, doc.t2 right join doc.t3 on true, doc.t4 left join doc.t5 on true, doc.t6");
        result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "NestedLoopJoin[CROSS]",
            "  ├ NestedLoopJoin[CROSS]",
            "  │  ├ NestedLoopJoin[CROSS]",
            "  │  │  ├ Collect[doc.t1 | [a] | true]",
            "  │  │  └ NestedLoopJoin[RIGHT | true]",
            "  │  │    ├ Collect[doc.t2 | [b] | true]",
            "  │  │    └ Collect[doc.t3 | [c] | true]",
            "  │  └ NestedLoopJoin[LEFT | true]",
            "  │    ├ Collect[doc.t4 | [d] | true]",
            "  │    └ Collect[doc.t5 | [e] | true]",
            "  └ Collect[doc.t6 | [f] | true]"
        );

        mss = e.analyze("SELECT * FROM doc.t1, doc.t2 right join doc.t3 on true left join doc.t5 on true, doc.t6");
        result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "NestedLoopJoin[CROSS]",
            "  ├ NestedLoopJoin[CROSS]",
            "  │  ├ Collect[doc.t1 | [a] | true]",
            "  │  └ NestedLoopJoin[LEFT | true]",
            "  │    ├ NestedLoopJoin[RIGHT | true]",
            "  │    │  ├ Collect[doc.t2 | [b] | true]",
            "  │    │  └ Collect[doc.t3 | [c] | true]",
            "  │    └ Collect[doc.t5 | [e] | true]",
            "  └ Collect[doc.t6 | [f] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join() {
        QueriedSelectRelation mss = e.analyze("SELECT x, y, z FROM t1 CROSS JOIN t2 INNER JOIN t3 ON t1.x = t3.z AND t3.z = t2.y");
        var plannerCtx = e.getPlannerContext();
        var result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_with_filter() {
        QueriedSelectRelation mss = e.analyze("SELECT x, y, z FROM t1 CROSS JOIN t2 INNER JOIN t3 ON t1.x = t3.z AND t3.z = t2.y WHERE t1.x > 1");
        var plannerCtx = e.getPlannerContext();
        var result = buildLogicalPlan(mss, plannerCtx);

        assertThat(result).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | (x > 1)]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_cross_join_elimination_with_one_side_occuring_multiple_times_in_equi_join() throws Exception {
        resetClusterService(); // drop existing tables
        var e = SQLExecutor.of(clusterService)
            .addTable("create table t1 (x int)")
            .addTable("create table t2 (y int)")
            .addTable("create table t3 (z int)");

        LogicalPlan plan = e.logicalPlan(
            "SELECT * FROM t1 CROSS JOIN t2 INNER JOIN t3 ON (t1.x + t1.x) = t3.z AND t3.z = t2.y");
        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ HashJoin[INNER | (z = (x + x))]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_cross_joins_with_equi_and_non_equi_condition_between_same_tables() {
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1, t2, t3
            WHERE t1.x = t2.y
              AND t1.i > t2.i
              AND t2.y = t3.z
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ Filter[(i > i)]",
            "    │  └ HashJoin[INNER | (x = y)]",
            "    │    ├ Collect[doc.t1 | [x, i] | true]",
            "    │    └ Collect[doc.t2 | [y, i] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_cross_joins_with_not_condition() {
        LogicalPlan plan = e.logicalPlan("""
            SELECT * FROM t1, t2, t3
            WHERE t1.x = t2.y
              AND NOT (t1.a = t2.b)
              AND t2.y = t3.z;
            """);

        assertThat(plan).hasOperators(
            "HashJoin[INNER | (y = z)]",
            "  ├ Filter[(NOT (a = b))]",
            "  │  └ HashJoin[INNER | (x = y)]",
            "  │    ├ Collect[doc.t1 | [a, x, i] | true]",
            "  │    └ Collect[doc.t2 | [b, y, i] | true]",
            "  └ Collect[doc.t3 | [c, z] | true]"
        );
    }

    @Test
    public void test_cross_joins_with_or_condition() {
        // OR condition mustn't become a join condition
        LogicalPlan plan = e.logicalPlan("""
            SELECT * FROM t1, t2, t3
            WHERE (t1.x = t2.y OR t1.a = t2.b)
              AND t2.y = t3.z;
            """);

        assertThat(plan).hasOperators(
            "HashJoin[INNER | (y = z)]",
            "  ├ Filter[((x = y) OR (a = b))]",
            "  │  └ NestedLoopJoin[CROSS]",
            "  │    ├ Collect[doc.t1 | [a, x, i] | true]",
            "  │    └ Collect[doc.t2 | [b, y, i] | true]",
            "  └ Collect[doc.t3 | [c, z] | true]"
        );
    }

    @Test
    public void test_cross_joins_with_equality_on_same_table() {
        // t1.x = t1.i should be a filter on t1
        LogicalPlan plan = e.logicalPlan("""
            SELECT * FROM t1, t2, t3
            WHERE t1.x = t2.y
              AND t1.x = t1.i
              AND t2.y = t3.z;
            """);

        assertThat(plan).hasOperators(
            "HashJoin[INNER | (y = z)]",
            "  ├ HashJoin[INNER | (x = y)]",
            "  │  ├ Collect[doc.t1 | [a, x, i] | (i = x)]",
            "  │  └ Collect[doc.t2 | [b, y, i] | true]",
            "  └ Collect[doc.t3 | [c, z] | true]"
        );
    }

    @Test
    public void test_cross_joins_with_extra_operator() {
        // t1.x = t1.i should be a filter on t1
        LogicalPlan plan = e.logicalPlan("""
            SELECT * FROM t1, t2, t3
            WHERE t1.x = t2.y + 10
              AND t2.y = t3.z;
            """);

        assertThat(plan).hasOperators(
            "HashJoin[INNER | (y = z)]",
            "  ├ HashJoin[INNER | (x = (y + 10))]",
            "  │  ├ Collect[doc.t1 | [a, x, i] | true]",
            "  │  └ Collect[doc.t2 | [b, y, i] | true]",
            "  └ Collect[doc.t3 | [c, z] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_with_disconnected_join_graph() {
        // In the join graph we have: (t1) (t2 <-> t4 <-> t3)
        // In the first part of the graph, there are no conditions.
        var plan = e.logicalPlan("""
            SELECT t1.a, t2.b, t3.c, t4.id
            FROM t1, t2, t3, t4
            WHERE t2.y = t4.id
              AND t3.z = t4.id
            """);

        assertThat(plan).hasOperators(
            "Eval[a, b, c, id]",
            "  └ HashJoin[INNER | (z = id)]",
            "    ├ HashJoin[INNER | (y = id)]",
            "    │  ├ NestedLoopJoin[CROSS]",
            "    │  │  ├ Collect[doc.t1 | [a] | true]",
            "    │  │  └ Collect[doc.t2 | [b, y] | true]",
            "    │  └ Collect[doc.t4 | [id] | true]",
            "    └ Collect[doc.t3 | [c, z] | true]"
        );

        // In the join graph we have: (t1 <-> t2) (t3 <-> t5 <-> t4).
        // There are conditions in both parts.
        plan = e.logicalPlan("""
            SELECT t1.a, t2.b, t3.c, t4.id, t5.i
            FROM t1, t2, t3, t4, t5
            WHERE t1.x = t2.y
              AND t3.z = t5.i
              AND t4.id = t5.i
            """);

        assertThat(plan).hasOperators(
            "Eval[a, b, c, id, i]",
            "  └ HashJoin[INNER | (id = i)]",
            "    ├ HashJoin[INNER | (z = i)]",
            "    │  ├ NestedLoopJoin[CROSS]",
            "    │  │  ├ HashJoin[INNER | (x = y)]",
            "    │  │  │  ├ Collect[doc.t1 | [a, x] | true]",
            "    │  │  │  └ Collect[doc.t2 | [b, y] | true]",
            "    │  │  └ Collect[doc.t3 | [c, z] | true]",
            "    │  └ Collect[doc.t5 | [i] | true]",
            "    └ Collect[doc.t4 | [id] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_joins_with_4_tables() {
        var plan = e.logicalPlan("""
            SELECT *
            FROM t1, t2, t3, t4
            WHERE t1.i = t3.z
              AND t2.i = t4.id
              AND t3.z = t4.id;
            """
        );

        assertThat(plan).hasOperators(
            "Eval[a, x, i, b, y, i, c, z, id, obj, obj_array]",
            "  └ HashJoin[INNER | (i = id)]",
            "    ├ HashJoin[INNER | (z = id)]",
            "    │  ├ HashJoin[INNER | (i = z)]",
            "    │  │  ├ Collect[doc.t1 | [a, x, i] | true]",
            "    │  │  └ Collect[doc.t3 | [c, z] | true]",
            "    │  └ Collect[doc.t4 | [id, obj, obj_array] | true]",
            "    └ Collect[doc.t2 | [b, y, i] | true]"
        );
    }

    @Test
    public void test_filter_on_nested_cross_join_to_nested_inner_joins() {
        e.getSessionSettings().excludedOptimizerRules().remove(EliminateCrossJoin.class);

        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            CROSS JOIN t3
            WHERE t1.x = t2.y
              AND t1.x = t3.z
              AND t2.y = t3.z
              AND t1.x > 1
              AND t2.y > 2
              AND t3.z > 3
            """
        );

        assertThat(plan).isEqualTo(
            """
            HashJoin[INNER | ((x = z) AND (y = z))]
              ├ HashJoin[INNER | (x = y)]
              │  ├ Collect[doc.t1 | [x] | (x > 1)]
              │  └ Collect[doc.t2 | [y] | (y > 2)]
              └ Collect[doc.t3 | [z] | (z > 3)]
            """
        );

        e.getSessionSettings().excludedOptimizerRules().add(EliminateCrossJoin.class);

        plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            CROSS JOIN t3
            WHERE t1.x = t2.y
              AND t1.x = t3.z
              AND t2.y = t3.z
              AND t1.x > 1
              AND t2.y > 2
              AND t3.z > 3
            """
        );

        assertThat(plan).hasOperators(
            "HashJoin[INNER | ((x = z) AND (y = z))]",
            "  ├ HashJoin[INNER | (x = y)]",
            "  │  ├ Collect[doc.t1 | [x] | (x > 1)]",
            "  │  └ Collect[doc.t2 | [y] | (y > 2)]",
            "  └ Collect[doc.t3 | [z] | (z > 3)]"
        );
    }

    @Test
    public void test_cross_join_with_inner_join_and_left_join() {
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t3.z AND t2.y = t3.z
            LEFT JOIN t4 ON t3.z = t4.id;
            """
        );

        assertThat(plan).hasOperators(
            "HashJoin[LEFT | (z = id)]",
            "  ├ Eval[x, y, z]",
            "  │  └ HashJoin[INNER | (y = z)]",
            "  │    ├ HashJoin[INNER | (x = z)]",
            "  │    │  ├ Collect[doc.t1 | [x] | true]",
            "  │    │  └ Collect[doc.t3 | [z] | true]",
            "  │    └ Collect[doc.t2 | [y] | true]",
            "  └ Collect[doc.t4 | [id] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_join_condition_on_top() {
        // one non-deterministic function
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t3.z AND t2.y = t3.z AND random() < 0.5
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | ((y = z) AND (random() < 0.5))]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );

        // two non-deterministic functions
        plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t3.z AND t2.y = t3.z AND random() < 0.5 AND NOT gen_random_text_uuid() = 'abc'
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (((y = z) AND (random() < 0.5)) AND (NOT (gen_random_text_uuid() = 'abc')))]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_in_where_clause() {
        // one non-deterministic function
        var plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1, t2, t3
            WHERE t3.z = t2.y AND t1.x = t2.y AND random() < 0.5
            """
        );

        assertThat(plan).hasOperators(
            "Filter[(random() < 0.5)]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ HashJoin[INNER | (x = y)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t2 | [y] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );

        // two non-deterministic functions
        plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1, t2, t3
            WHERE t3.z = t2.y AND t1.x = t2.y AND random() < 0.5 AND NOT gen_random_text_uuid() = 'abc'
            """
        );

        assertThat(plan).hasOperators(
            "Filter[((random() < 0.5) AND (NOT (gen_random_text_uuid() = 'abc')))]",
            "  └ HashJoin[INNER | (y = z)]",
            "    ├ HashJoin[INNER | (x = y)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t2 | [y] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_join_condition_nested() {
        // one non-deterministic function
        var plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            JOIN t2 ON t1.x = t2.y AND random() < 0.5
            CROSS JOIN t3
            JOIN t4 ON t1.x = t4.id AND t3.z = t4.id
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z, id]",
            "  └ HashJoin[INNER | (z = id)]",
            "    ├ HashJoin[INNER | (x = id)]",
            "    │  ├ HashJoin[INNER | ((x = y) AND (random() < 0.5))]",
            "    │  │  ├ Collect[doc.t1 | [x] | true]",
            "    │  │  └ Collect[doc.t2 | [y] | true]",
            "    │  └ Collect[doc.t4 | [id] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );

        // two non-deterministic functions
        plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            JOIN t2 ON t1.x = t2.y AND random() < 0.5 AND NOT gen_random_text_uuid() = 'abc'
            CROSS JOIN t3
            JOIN t4 ON t1.x = t4.id AND t3.z = t4.id
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z, id]",
            "  └ HashJoin[INNER | (z = id)]",
            "    ├ HashJoin[INNER | (x = id)]",
            "    │  ├ HashJoin[INNER | (((x = y) AND (random() < 0.5)) AND (NOT (gen_random_text_uuid() = 'abc')))]",
            "    │  │  ├ Collect[doc.t1 | [x] | true]",
            "    │  │  └ Collect[doc.t2 | [y] | true]",
            "    │  └ Collect[doc.t4 | [id] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_only_join_condition_on_top() {
        // one non-deterministic function is the only join condition
        var plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON random() < 0.5
            WHERE t1.x = t3.z AND t2.y = t3.z
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | ((y = z) AND (random() < 0.5))]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );

        // two non-deterministic functions are the only join conditions
        plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON random() < 0.5 AND NOT gen_random_text_uuid() = 'abc'
            WHERE t1.x = t3.z AND t2.y = t3.z
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (((y = z) AND (random() < 0.5)) AND (NOT (gen_random_text_uuid() = 'abc')))]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_join_with_two_relations() {
        // one non-deterministic function, referencing two relations
        var plan = e.logicalPlan("""
            SELECT t1.x, t3.z, t2.y
            FROM t1
            CROSS JOIN t3
            JOIN t2 ON t1.x = t2.y AND t2.y = t3.z AND (random() < 0.5 OR t1.i = t2.i)
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, z, y]",
            "  └ NestedLoopJoin[INNER | ((y = z) AND ((random() < 0.5) OR (i = i)))]",
            "    ├ HashJoin[INNER | (x = y)]",
            "    │  ├ Collect[doc.t1 | [x, i] | true]",
            "    │  └ Collect[doc.t2 | [y, i] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );

        // two non-deterministic functions, one referencing two relations, one referencing none
        plan = e.logicalPlan("""
            SELECT t1.x, t3.z, t2.y
            FROM t1
            CROSS JOIN t3
            JOIN t2 ON t1.x = t2.y AND t2.y = t3.z AND (random() < 0.5 OR t1.i = t2.i) AND NOT gen_random_text_uuid() = 'abc'
            """
        );

        assertThat(plan).hasOperators(
            "Eval[x, z, y]",
            "  └ NestedLoopJoin[INNER | (((y = z) AND ((random() < 0.5) OR (i = i))) AND (NOT (gen_random_text_uuid() = 'abc')))]",
            "    ├ HashJoin[INNER | (x = y)]",
            "    │  ├ Collect[doc.t1 | [x, i] | true]",
            "    │  └ Collect[doc.t2 | [y, i] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_join_condition_of_left_join() {
        var plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t3.z AND t2.y = t3.z
            LEFT JOIN t4 ON t3.z = t4.id AND random() < 0.5
            """
        );

        assertThat(plan).hasOperators(
            "HashJoin[LEFT | ((z = id) AND (random() < 0.5))]",
            "  ├ Eval[x, y, z]",
            "  │  └ HashJoin[INNER | (y = z)]",
            "  │    ├ HashJoin[INNER | (x = z)]",
            "  │    │  ├ Collect[doc.t1 | [x] | true]",
            "  │    │  └ Collect[doc.t3 | [z] | true]",
            "  │    └ Collect[doc.t2 | [y] | true]",
            "  └ Collect[doc.t4 | [id] | true]"
        );
    }

    @Test
    public void test_eliminate_cross_join_keeps_non_deterministic_filter_in_subquery() {
        var plan = e.logicalPlan("""
            SELECT s.x, s.y, t3.z
            FROM (SELECT t1.x, t2.y FROM t1 CROSS JOIN t2 WHERE random() < 0.5) s
            JOIN t3 ON s.x = t3.z AND s.y = t3.z
            """
        );

        assertThat(plan).hasOperators(
            "HashJoin[INNER | ((z = x) AND (z = y))]",
            "  ├ Rename[x, y] AS s",
            "  │  └ Filter[(random() < 0.5)]",
            "  │    └ NestedLoopJoin[CROSS]",
            "  │      ├ Collect[doc.t1 | [x] | true]",
            "  │      └ Collect[doc.t2 | [y] | true]",
            "  └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_join_condition_referencing_one_side_is_pushed_below_join() {
        String stmt = """
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            LEFT JOIN t2 ON t1.a = t2.b
            CROSS JOIN t3
            JOIN t4 ON t1.x = t2.y AND t1.x = t3.z AND t3.z = t4.id
            """;
        String[] expectedPlan = {
            "Eval[x, y, z, id]",
            "  └ HashJoin[INNER | (z = id)]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Filter[(x = y)]",
            "    │  │  └ HashJoin[LEFT | (a = b)]",
            "    │  │    ├ Collect[doc.t1 | [x, a] | true]",
            "    │  │    └ Collect[doc.t2 | [y, b] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t4 | [id] | true]"
        };

        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(expectedPlan);

        e.getSessionSettings().excludedOptimizerRules().add(EliminateCrossJoin.class);

        plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(expectedPlan);
    }

    @Test
    public void test_join_condition_referencing_one_side_is_pushed_below_join_without_cross_join() {
        // Without a cross join, EliminateCrossJoin doesn't apply
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            JOIN t2 ON t1.a = t2.b
            JOIN t3 ON t1.x = t2.y AND t1.x = t3.z
            """);

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (x = z)]",
            "    ├ HashJoin[INNER | ((a = b) AND (x = y))]",
            "    │  ├ Collect[doc.t1 | [x, a] | true]",
            "    │  └ Collect[doc.t2 | [y, b] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_join_condition_referencing_one_side_is_pushed_above_right_join() {
        String stmt = """
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            RIGHT JOIN t2 ON t1.a = t2.b
            CROSS JOIN t3
            JOIN t4 ON t1.x = t2.y AND t1.x = t3.z AND t3.z = t4.id
            """;
        String[] expectedPlan = {
            "HashJoin[INNER | (z = id)]",
            "  ├ HashJoin[INNER | (x = z)]",
            "  │  ├ Eval[x, y]",
            "  │  │  └ Filter[(x = y)]",
            "  │  │    └ HashJoin[LEFT | (a = b)]",
            "  │  │      ├ Collect[doc.t2 | [y, b] | true]",
            "  │  │      └ Collect[doc.t1 | [x, a] | true]",
            "  │  └ Collect[doc.t3 | [z] | true]",
            "  └ Collect[doc.t4 | [id] | true]"
        };

        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(expectedPlan);

        e.getSessionSettings().excludedOptimizerRules().add(EliminateCrossJoin.class);

        plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(expectedPlan);
    }

    @Test
    public void test_join_condition_referencing_one_side_is_pushed_above_full_join() {
        String stmt = """
            SELECT t1.x, t2.y, t3.z, t4.id
            FROM t1
            FULL JOIN t2 ON t1.a = t2.b
            CROSS JOIN t3
            JOIN t4 ON t1.x = t2.y AND t1.x = t3.z AND t3.z = t4.id
            """;
        String[] expectedPlan = {
            "Eval[x, y, z, id]",
            "  └ HashJoin[INNER | (z = id)]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Filter[(x = y)]",
            "    │  │  └ NestedLoopJoin[FULL | (a = b)]",
            "    │  │    ├ Collect[doc.t1 | [x, a] | true]",
            "    │  │    └ Collect[doc.t2 | [y, b] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t4 | [id] | true]"
        };

        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(expectedPlan);

        e.getSessionSettings().excludedOptimizerRules().add(EliminateCrossJoin.class);

        plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(expectedPlan);
    }

    @Test
    public void test_join_condition_without_relations_is_pushed_down() {
        // A parameter is used, because constant expressions are normalized away by the analyzer
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y
            FROM t1
            JOIN t2 ON t1.x = t2.y AND $1::int = 1
            """);

        assertThat(plan).hasOperators(
            "HashJoin[INNER | (x = y)]",
            "  ├ Collect[doc.t1 | [x] | ($1 = 1)]",
            "  └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_inner_join_becomes_cross_join_if_all_conditions_are_pushed_down() {
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t2.y
            """);

        assertThat(plan).hasOperators(
            "NestedLoopJoin[CROSS]",
            "  ├ HashJoin[INNER | (x = y)]",
            "  │  ├ Collect[doc.t1 | [x] | true]",
            "  │  └ Collect[doc.t2 | [y] | true]",
            "  └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_join_conditions_are_pushed_to_both_sides() {
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t2.y AND t3.z > 1
            """);

        assertThat(plan).hasOperators(
            "NestedLoopJoin[CROSS]",
            "  ├ HashJoin[INNER | (x = y)]",
            "  │  ├ Collect[doc.t1 | [x] | true]",
            "  │  └ Collect[doc.t2 | [y] | true]",
            "  └ Collect[doc.t3 | [z] | (z > 1)]"
        );
    }

    @Test
    public void test_non_deterministic_join_condition_is_not_pushed_down() {
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            CROSS JOIN t2
            JOIN t3 ON t1.x = t3.z AND random() < 0.5
            """);

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ NestedLoopJoin[INNER | (random() < 0.5)]",
            "    ├ HashJoin[INNER | (x = z)]",
            "    │  ├ Collect[doc.t1 | [x] | true]",
            "    │  └ Collect[doc.t3 | [z] | true]",
            "    └ Collect[doc.t2 | [y] | true]"
        );
    }

    @Test
    public void test_join_condition_with_non_deterministic_func_pushed_down() {
        // t1.i = t2.i and (random() < 0.5 OR t1.x = t2.y) reference the same relations (t1, t2)
        // so they are pushed down as a filter. random() goes with them.
        LogicalPlan plan = e.logicalPlan("""
            SELECT t1.x, t2.y, t3.z
            FROM t1
            JOIN t2 ON t1.a = t2.b
            JOIN t3 ON t1.x = t3.z AND t1.i = t2.i AND (random() < 0.5 OR t1.x = t2.y)
            """);

        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ HashJoin[INNER | (x = z)]",
            "    ├ Filter[((i = i) AND ((random() < 0.5) OR (x = y)))]",
            "    │  └ HashJoin[INNER | (a = b)]",
            "    │    ├ Collect[doc.t1 | [x, i, a] | true]",
            "    │    └ Collect[doc.t2 | [y, i, b] | true]",
            "    └ Collect[doc.t3 | [z] | true]"
        );
    }

    @Test
    public void test_inner_join_is_not_rewritten_to_hash_join_if_no_eq_condition_refers_to_both_sides() {
        String stmt = """
            SELECT t1.x, t2.y, t3.z
            FROM t1
            JOIN t2 ON t1.a = t2.b
            JOIN t3 ON t1.i = t2.i AND t3.z > 1
            """;
        LogicalPlan plan = e.logicalPlan(stmt);
        assertThat(plan).hasOperators(
            "Eval[x, y, z]",
            "  └ NestedLoopJoin[INNER | (i = i)]",
            "    ├ HashJoin[INNER | (a = b)]",
            "    │  ├ Collect[doc.t1 | [x, i, a] | true]",
            "    │  └ Collect[doc.t2 | [y, i, b] | true]",
            "    └ Collect[doc.t3 | [z] | (z > 1)]"
        );
        // Must not fail with an IndexOutOfBoundsException when building the execution plan
        e.plan(stmt);
    }

    // https://github.com/crate/crate/issues/20965
    @Test
    public void test_subquery_in_hash_join_condition_is_bound_in_hash_symbols() {
        assertHashSymbolsAreBound("SELECT t1.x, t2.y FROM t1, t2 WHERE t1.x = t2.y + (SELECT 1)", Row.EMPTY);
    }

    // https://github.com/crate/crate/issues/20965
    @Test
    public void test_parameter_in_hash_join_condition_is_bound_in_hash_symbols() {
        assertHashSymbolsAreBound("SELECT t1.x, t2.y FROM t1 JOIN t2 ON t1.x = t2.y + ?", new Row1(1));
    }

    // https://github.com/crate/crate/issues/20961
    @Test
    public void test_outer_column_in_hash_join_condition_is_bound_in_hash_symbols() {
        QueriedSelectRelation outerRelation = e.analyze(
            "SELECT z FROM t3 WHERE EXISTS (SELECT t1.x, t2.y FROM t1, t2 WHERE t1.x = t2.y + t3.z)");
        SelectSymbol subQuery = (SelectSymbol) ((Function) outerRelation.where()).arguments().getFirst();
        assertThat(subQuery.isCorrelated()).isTrue();

        // Same as in CorrelatedJoinProjector: The outer row is bound before the plan of the subquery is built
        SubQueryResults subQueryResults = SubQueryResults.EMPTY.forCorrelation(subQuery, outerRelation.outputs());
        subQueryResults.bindOuterColumnInputRow(new Row1(1));

        LogicalPlan plan = buildLogicalPlan((QueriedSelectRelation) subQuery.relation());
        assertHashSymbolsAreBound(plan, Row.EMPTY, subQueryResults);
    }

    /**
     * Expects a hash-join between t1.x and `t2.y + placeholder`, where the placeholder's value is 1
     */
    private void assertHashSymbolsAreBound(String stmt, Row params) {
        // No RootRelationBoundary on top, it would wrap the distributed join in a Merge
        LogicalPlan plan = buildLogicalPlan(e.analyze(stmt));
        SubQueryResults subQueryResults = new SubQueryResults(
            plan.dependencies().values().stream().collect(Collectors.toMap(s -> s, _ -> 1)));
        assertHashSymbolsAreBound(plan, params, subQueryResults);
    }

    private void assertHashSymbolsAreBound(LogicalPlan plan, Row params, SubQueryResults subQueryResults) {
        // Non-distributed: The hash symbols are evaluated by the join
        Join join = (Join) plan.build(
            mock(DependencyCarrier.class), e.getPlannerContext(), Set.of(PlanHint.AVOID_DISTRIBUTED_JOIN),
            projectionBuilder, -1, 0, null, null, params, subQueryResults);
        assertThat(join.joinPhase()).isExactlyInstanceOf(HashJoinPhase.class);
        HashJoinPhase joinPhase = (HashJoinPhase) join.joinPhase();
        assertThat(joinPhase.leftJoinConditionInputs()).satisfiesExactly(isSQL("INPUT(0)"));
        assertThat(joinPhase.rightJoinConditionInputs()).satisfiesExactly(isSQL("(INPUT(0) + 1)"));

        // Distributed: The hash symbol is evaluated on the source, before the rows are distributed
        join = (Join) plan.build(
            mock(DependencyCarrier.class), e.getPlannerContext(), Set.of(),
            projectionBuilder, -1, 0, null, null, params, subQueryResults);
        var rightPhase = ((Collect) join.right()).collectPhase();
        assertThat(rightPhase.distributionInfo().distributionType()).isEqualTo(DistributionType.MODULO);
        assertThat(rightPhase.projections().getLast()).isExactlyInstanceOf(EvalProjection.class);
        assertThat(rightPhase.projections().getLast().outputs().getLast()).isSQL("(INPUT(0) + 1)");
    }
}
