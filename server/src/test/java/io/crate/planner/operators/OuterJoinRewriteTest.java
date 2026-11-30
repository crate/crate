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

import static io.crate.testing.Asserts.assertThat;

import java.io.IOException;

import org.junit.Before;
import org.junit.Test;

import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;

public class OuterJoinRewriteTest extends CrateDummyClusterServiceUnitTest {

    private SQLExecutor sqlExecutor;

    @Before
    public void setup() throws IOException {
        sqlExecutor = SQLExecutor.of(clusterService)
            .addTable("create table t1 (x int)")
            .addTable("create table t2 (x int)");
    }

    @Test
    public void testFilterAndOuterJoinIsRewrittenToHashJoinIfFilterEliminatesNullRow() {
        var plan = sqlExecutor.logicalPlan(
            "SELECT * FROM t1 LEFT JOIN t2 ON t1.x = t2.x " +
            "WHERE t2.x = '10'"
        );
        var expectedPlan =
            """
            HashJoin[INNER | (x = x)]
              ├ Collect[doc.t1 | [x] | true]
              └ Collect[doc.t2 | [x] | (x = 10)]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    /**
     * https://github.com/crate/crate/issues/20716
     * The only EQ condition of the 2nd join, `c_t1.b = c_t0.a`, refers to relations of the outer only,
     * so there are no hash symbols to build a hash join and it must remain a nested loop join.
     */
    @Test
    public void test_outer_join_is_not_rewritten_to_hash_join_if_no_eq_condition_refers_to_both_sides() throws Exception {
        sqlExecutor
            .addTable("create table c_t0 (a int, b int)")
            .addTable("create table c_t1 (a int, b int)")
            .addTable("create table c_t2 (a int, b int)");
        var plan = sqlExecutor.logicalPlan(
            """
            SELECT c_t0.a, c_t1.b, c_t2.a
            FROM c_t0
            LEFT JOIN c_t1 ON c_t0.a = c_t1.a
            LEFT JOIN c_t2 ON c_t1.b = c_t0.a AND c_t2.a > 0
            """
        );
        assertThat(plan).isEqualTo(
            """
            Eval[a, b, a]
              └ NestedLoopJoin[LEFT | (a = b)]
                ├ HashJoin[LEFT | (a = a)]
                │  ├ Collect[doc.c_t0 | [a] | true]
                │  └ Collect[doc.c_t1 | [b, a] | true]
                └ Collect[doc.c_t2 | [a] | (a > 0)]
            """
        );

        plan = sqlExecutor.logicalPlan(
            """
            SELECT c_t0.a, c_t1.b, c_t2.a
            FROM c_t0
            LEFT JOIN c_t1 ON c_t0.a = c_t1.a
            RIGHT JOIN c_t2 ON c_t1.b = c_t0.a AND c_t2.a > 0
            """
        );
        assertThat(plan).isEqualTo(
            """
            Eval[a, b, a]
              └ NestedLoopJoin[RIGHT | ((a = b) AND (a > 0))]
                ├ HashJoin[LEFT | (a = a)]
                │  ├ Collect[doc.c_t0 | [a] | true]
                │  └ Collect[doc.c_t1 | [b, a] | true]
                └ Collect[doc.c_t2 | [a] | true]
            """
        );
    }

    @Test
    public void testFilterAndOuterJoinIsNotRewrittenToInnerJoinIfFilterDoesNot() {
        var plan = sqlExecutor.logicalPlan(
            "SELECT * FROM t1 LEFT JOIN t2 ON t1.x = t2.x " +
            "WHERE coalesce(t2.x, 10) = 10"
        );
        var expectedPlan =
            """
            Filter[(coalesce(x, 10) = 10)]
              └ HashJoin[LEFT | (x = x)]
                ├ Collect[doc.t1 | [x] | true]
                └ Collect[doc.t2 | [x] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void testFilterOnLeftOuterJoinIsPartiallyPushedDownToTheLeftSide() {
        var plan = sqlExecutor.logicalPlan(
            "SELECT * FROM t1 LEFT JOIN t2 ON t1.x = t2.x " +
            "WHERE coalesce(t2.x, 10) = 10 AND t1.x > 5"
        );
        var expectedPlan =
            """
            Filter[(coalesce(x, 10) = 10)]
              └ HashJoin[LEFT | (x = x)]
                ├ Collect[doc.t1 | [x] | (x > 5)]
                └ Collect[doc.t2 | [x] | true]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }

    @Test
    public void testFilterOnRightOuterJoinIsPartiallyPushedDownToTheRightSide() {
        var plan = sqlExecutor.logicalPlan(
            "SELECT * FROM t1 RIGHT JOIN t2 ON t1.x = t2.x " +
            "WHERE coalesce(t1.x, 10) = 10 AND t2.x > 5"
        );
        assertThat(plan).hasOperators(
            "Eval[x, x]",
            "  └ Filter[(coalesce(x, 10) = 10)]",
            "    └ HashJoin[LEFT | (x = x)]",
            "      ├ Collect[doc.t2 | [x] | (x > 5)]",
            "      └ Collect[doc.t1 | [x] | true]"
        );
    }

    @Test
    public void testFilterOnFullOuterJoinIsPartiallyPushedDownToTheRightSide() {
        var plan = sqlExecutor.logicalPlan(
            "SELECT * FROM t1 FULL OUTER JOIN t2 ON t1.x = t2.x " +
            "WHERE coalesce(t1.x, 10) = 10 AND t2.x > 5"
        );
        var expectedPlan =
            """
            Filter[((coalesce(x, 10) = 10) AND (x > 5))]
              └ NestedLoopJoin[FULL | (x = x)]
                ├ Collect[doc.t1 | [x] | true]
                └ Collect[doc.t2 | [x] | (x > 5)]
            """;
        assertThat(plan).isEqualTo(expectedPlan);
    }
}
