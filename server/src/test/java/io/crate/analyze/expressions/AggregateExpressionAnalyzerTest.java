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

package io.crate.analyze.expressions;

import static io.crate.testing.Asserts.assertThat;
import static io.crate.testing.Asserts.exactlyInstanceOf;
import static io.crate.testing.Asserts.isLiteral;
import static io.crate.testing.Asserts.isReference;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.Before;
import org.junit.Test;

import io.crate.execution.engine.aggregation.impl.CountAggregation;
import io.crate.expression.symbol.Function;
import io.crate.expression.symbol.SelectSymbol;
import io.crate.metadata.SimpleReference;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;

public class AggregateExpressionAnalyzerTest extends CrateDummyClusterServiceUnitTest {

    private SQLExecutor e;

    @Before
    public void setUpExecutor() throws Exception {
        e = SQLExecutor.of(clusterService)
            .addTable("create table t (x int)");
    }

    @Test
    public void test_aggregate_function_with_filter_expression_that_contains_fields() {
        var symbol = e.asSymbol("count(*) filter (where t.x > 1)");
        assertThat(symbol).isExactlyInstanceOf(Function.class);

        var function = (Function) symbol;
        assertThat(function.filter()).isFunction("op_>", isReference("x"), isLiteral(1));
    }

    @Test
    public void test_distinct_aggregate_function_with_filter_expression() {
        String functionName = randomBoolean() ? "avg" : "mean";
        var symbol = e.asSymbol(functionName + "(distinct t.x) filter (where t.x < 1)");
        assertThat(symbol).isExactlyInstanceOf(Function.class);

        var func = (Function) symbol;
        assertThat(func.arguments()).hasSize(1);
        assertThat(func.filter()).isFunction("op_<", isReference("x"), isLiteral(1));

        var arg = (SimpleReference) func.arguments().get(0);
        assertThat(arg).hasName("x");
    }

    @Test
    public void test_filter_expression_is_normalized_if_possible() {
        var symbol = e.asSymbol("count(*) filter (where 1 = 1)");
        assertThat(symbol).isExactlyInstanceOf(Function.class);

        var function = (Function) symbol;
        assertThat(function.filter()).isLiteral(true);
    }

    @Test
    public void test_filter_is_preserved_when_count_on_literal_is_normalized_to_count_star() {
        var symbol = e.asSymbol("count(1) filter (where t.x > 1)");
        assertThat(symbol).isExactlyInstanceOf(Function.class);

        var function = (Function) symbol;
        assertThat(function.signature()).isEqualTo(CountAggregation.COUNT_STAR_SIGNATURE);
        assertThat(function.filter()).isFunction("op_>", isReference("x"), isLiteral(1));
    }

    @Test
    public void test_aggregate_function_with_filter_expression_that_contains_subquery() {
        var symbol = e.asSymbol("count(*) filter (where 1 in (select x from t))");
        assertThat(symbol).isExactlyInstanceOf(Function.class);

        var function = (Function) symbol;
        assertThat(function.filter())
            .isFunction("any_=", isLiteral(1), exactlyInstanceOf(SelectSymbol.class));
    }

    @Test
    public void test_filter_expression_cannot_be_used_with_scalar_function() {
        assertThatThrownBy(() -> e.asSymbol("ln(t.x) filter (where true)"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("Only aggregate functions allow a FILTER clause");

    }

    @Test
    public void test_filter_expression_cannot_be_used_with_table_function() {
        assertThatThrownBy(() -> e.asSymbol("generate_series(1, 2) filter (where true)"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("Only aggregate functions allow a FILTER clause");

    }

    @Test
    public void test_distinct_cannot_be_used_with_scalar_function() {
        assertThatThrownBy(() -> e.asSymbol("ln(distinct t.x)"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("DISTINCT is not supported for non-aggregate function ln");
    }

    @Test
    public void test_distinct_cannot_be_used_with_table_function() {
        assertThatThrownBy(() -> e.asSymbol("unnest(distinct [1, 2])"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("DISTINCT is not supported for non-aggregate function unnest");
    }

    @Test
    public void test_distinct_does_not_accept_more_than_one_argument() {
        assertThatThrownBy(() -> e.asSymbol("count(distinct t.x, t.x)"))
            .isExactlyInstanceOf(UnsupportedOperationException.class)
            .hasMessage("count(DISTINCT x) does not accept more than one argument");
    }
}
