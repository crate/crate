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

package io.crate.expression.operator;

import static io.crate.testing.Asserts.isFunction;
import static io.crate.testing.Asserts.isLiteral;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.Version;
import org.junit.Test;

import io.crate.common.collections.MapBuilder;
import io.crate.expression.scalar.ScalarTestCase;
import io.crate.expression.symbol.Literal;
import io.crate.lucene.GenericFunctionQuery;
import io.crate.metadata.IndexType;
import io.crate.metadata.doc.SysColumns;
import io.crate.sql.SqlFormatter;
import io.crate.testing.DataTypeTesting;
import io.crate.testing.QueryTester;
import io.crate.types.DataType;
import io.crate.types.DataTypes;
import io.crate.types.FloatVectorType;

public class EqOperatorTest extends ScalarTestCase {

    @Test
    public void testNormalizeSymbol() {
        assertNormalize("2 = 2", isLiteral(true));
    }

    @Test
    public void testEqArrayLeftSideIsNull_RightSideNull() throws Exception {
        assertEvaluateNull("[1, 10] = null");
        assertEvaluateNull("null = [1, 10]");
    }

    @Test
    public void testNormalizeEvalNestedIntArrayIsTrueIfEquals() throws Exception {
        assertNormalize("[ [1, 1], [10] ] = [ [1, 1], [10] ]", isLiteral(true));
    }

    @Test
    public void testNormalizeEvalNestedIntArrayIsFalseIfNotEquals() throws Exception {
        assertNormalize("[ [1, 1], [10] ] = [ [1], [10] ]", isLiteral(false));
    }

    @Test
    public void testNormalizeAndEvalTwoEqualArraysShouldReturnTrueLiteral() throws Exception {
        assertNormalize("[1, 1, 10] = [1, 1, 10]", isLiteral(true));
    }

    @Test
    public void testNormalizeAndEvalTwoNotEqualArraysShouldReturnFalse() throws Exception {
        assertNormalize("[1, 1, 10] = [1, 10]", isLiteral(false));
    }

    @Test
    public void testNormalizeAndEvalTwoArraysWithSameLengthButDifferentValuesShouldReturnFalse() throws Exception {
        assertNormalize("[1, 1, 10] = [1, 2, 10]", isLiteral(false));
    }

    @Test
    public void testNormalizeSymbolWithNullLiteral() {
        assertNormalize("null = null", isLiteral(null));
    }

    @Test
    public void testNormalizeSymbolWithOneNullLiteral() {
        assertNormalize("2 = null", isLiteral(null));
    }

    @Test
    public void testNormalizeSymbolNeq() {
        assertNormalize("2 = 4", isLiteral(false));
    }

    @Test
    public void testNormalizeSymbolNonLiteral() {
        assertNormalize("name = 'Arthur'", isFunction(EqOperator.NAME));
    }

    @Test
    public void testEvaluateEqOperator() {
        assertNormalize("{l=1, b=true} = {l=1, b=true}", isLiteral(true));
        assertNormalize("{l=2, b=true} = {l=1, b=true}", isLiteral(false));
        assertNormalize("{l=2, b=true} = {}", isLiteral(false));

        assertNormalize("1.2 = null", isLiteral(null));
        assertNormalize("'foo' = null", isLiteral(null));
    }

    @Test
    public void test_array_equals_empty_array_on_all_types() throws Exception {
        for (DataType<?> type : DataTypeTesting.getStorableTypesExceptArrays(random())) {
            if (type instanceof FloatVectorType) {
                continue;
            }
            // Universal values for all types, '=[]' should match 1 row for all types.
            // Also covers cases when we need to add extra generic filter to differentiate between null and empty array.
            Object[] values = new Object[] {List.of(), null};

            // ensure the test is operating on a fresh, empty cluster state (no tables)
            resetClusterService();

            String typeDefinition = SqlFormatter.formatSql(type.toColumnType(null));
            try (QueryTester tester = new QueryTester.Builder(
                THREAD_POOL,
                clusterService,
                Version.CURRENT,
                "create table \"t_" + type.getName() + "\" (xs array(" + typeDefinition + "))"
            ).indexValues("xs", values).build()) {
                List<Object> result = tester.runQuery("xs", "xs = []");
                assertThat(result)
                    .as("xs = [] should match 1 row for type " + type)
                    .hasSize(1);
                assertThat((List<?>) result.getFirst()).isEmpty();
            }
        }
    }

    @Test
    public void test_terms_query_on__id_encodes_ids() throws Exception {
        String idName = SysColumns.ID.COLUMN.name();
        Query query = EqOperator.termsQuery(idName, DataTypes.STRING, List.of("foo", "bar"), true, IndexType.PLAIN);
        assertThat(query).hasToString("_id:([7e 8a] [ff 62 61 72])");
        query = EqOperator.termsQuery(idName, DataTypes.STRING, List.of("foo", "bar"), false, IndexType.PLAIN);
        assertThat(query).hasToString("_id:([7e 8a] [ff 62 61 72])");
        query = EqOperator.termsQuery(idName, DataTypes.STRING, List.of("foo", "bar"), true, IndexType.NONE);
        assertThat(query).hasToString("_id:([7e 8a] [ff 62 61 72])");
        query = EqOperator.termsQuery(idName, DataTypes.STRING, List.of("foo", "bar"), false, IndexType.NONE);
        assertThat(query).hasToString("_id:([7e 8a] [ff 62 61 72])");
    }

    @Test
    public void test_terms_query_on_empty_object() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object)");
        builder.indexValue("obj", Map.of());
        builder.indexValue("obj", null);
        try (QueryTester tester = builder.build()) {
            Query query = tester.toQuery("obj = {}");
            assertThat(query)
                .isExactlyInstanceOf(GenericFunctionQuery.class)
                .hasToString("(obj = {})");

            assertThat(tester.runQuery("obj", "obj = {}")).containsExactly(
                Map.of()
            );
        }
    }

    @Test
    public void test_obj_eq_obj_literal_with_null_value() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object(strict) as (x int, y int))");
        Map<String, Integer> map1 = Map.of("x", 10, "y", 20);
        Map<String, Integer> map2 = Map.of("x", 42, "y", 84);
        Map<String, Integer> map3 = MapBuilder.<String, Integer>newMapBuilder()
            .put("x", 10)
            .put("y", null)
            .map();
        Map<String, Integer> map4 = MapBuilder.<String, Integer>newMapBuilder()
            .put("x", 20)
            .put("y", null)
            .map();
        builder.indexValues("obj", map1, map2, map3, map4);
        try (QueryTester tester = builder.build()) {
            Query query = tester.toQuery("obj = {x=10, y=null}");
            assertThat(query)
                .isExactlyInstanceOf(BooleanQuery.class)
                .hasToString("+obj.x:[10 TO 10] #(obj = {\"x\"=10, \"y\"=NULL})");
            assertThat(tester.runQuery("obj", "obj = {x=10, y=null}")).containsExactly(map3);
        }
    }

    @Test
    public void test_obj_eq_obj_literal_prefilter_needs_all_columns_to_drop_generic_filter() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object(strict) as (x int, y int, z int))");
        Map<String, Integer> map1 = Map.of("x", 1, "y", 2, "z", 3);
        Map<String, Integer> map2 = Map.of("x", 10, "y", 20, "z", 30);
        builder.indexValues("obj", map1, map2);
        try (QueryTester tester = builder.build()) {
            String expression = "obj = {x=10, y=20}";
            Query query = tester.toQuery(expression);
            assertThat(query)
                .isExactlyInstanceOf(BooleanQuery.class)
                .hasToString("+obj.x:[10 TO 10] +obj.y:[20 TO 20] #(obj = {\"x\"=10, \"y\"=20})");
            assertThat(tester.runQuery("obj", expression)).isEmpty();

            expression = "obj = {x=10, y=20, z=30}";
            query = tester.toQuery(expression);
            assertThat(query)
                .isExactlyInstanceOf(BooleanQuery.class)
                .hasToString("+obj.x:[10 TO 10] +obj.y:[20 TO 20] +obj.z:[30 TO 30]");
            assertThat(tester.runQuery("obj", expression)).containsExactly(map2);
        }
    }

    @Test
    public void test_obj_eq_obj_literal_does_not_query_partition_column_via_lucene() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object(strict) as (x int, p text)) partitioned by (obj['p'])",
            List.of("x")
        );
        Map<String, Object> map1 = Map.of("x", 1, "p", "x");
        Map<String, Object> map2 = Map.of("x", 2, "p", "y");
        builder.indexValues("obj", map1, map2);
        try (QueryTester tester = builder.build()) {
            String expression = "obj = {x=1, p='x'}";
            Query query = tester.toQuery(expression);
            assertThat(query)
                .isExactlyInstanceOf(BooleanQuery.class)
                .hasToString("+obj.x:[1 TO 1] #(obj = {\"x\"=1, \"p\"='x'})");
            List<Object> result = tester.runQuery("obj", expression);
            assertThat(result).containsExactly(map1);
        }
    }

    @Test
    public void test_numeric_type_equals_number_types() {
        assertEvaluate("numeric_4_2 = 1.111", false, Literal.of(new BigDecimal("1.11")));
        assertEvaluate("numeric_4_2 = 100", false, Literal.of(new BigDecimal("100.01")));
        assertEvaluate("numeric_4_2 = 100", true, Literal.of(new BigDecimal("100.00")));
        assertEvaluate(
            "double_val = numeric_4_2",
            false,
            Literal.of(1.111), Literal.of(new BigDecimal("1.11")));
    }
}
