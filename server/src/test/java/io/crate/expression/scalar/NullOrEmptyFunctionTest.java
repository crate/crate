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

package io.crate.expression.scalar;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.elasticsearch.Version;
import org.junit.Test;

import io.crate.common.collections.MapBuilder;
import io.crate.testing.QueryTester;

public class NullOrEmptyFunctionTest extends ScalarTestCase {

    private long nextOid = 123;

    @Test
    public void test_null_or_empty_on_object() throws Exception {
        assertEvaluate("null_or_empty(null::object)", true);
        assertEvaluate("null_or_empty({a = 10})", false);
        assertEvaluate("null_or_empty({})", true);
        assertEvaluate("null_or_empty({a = null})", true);
        assertEvaluate("null_or_empty({a = ''})", false);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object as (x int))"
        );
        builder.indexValues("obj", new Object[] { null, Map.of(), Map.of("x", 1), Collections.singletonMap("x", null) });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString())
                .isEqualTo("+*:* -((FieldExistsQuery [field=obj.x])~1)");
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Collections.singletonMap("x", null));

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", 1));
        }
    }

    @Test
    public void test_null_or_empty_on_nested_object() throws Exception {
        assertEvaluate("null_or_empty({a = {b = null}})", true);
        assertEvaluate("null_or_empty({a = {b = {c = null}}})", true);
        assertEvaluate("null_or_empty({a = {b = 1}})", false);
        assertEvaluate("null_or_empty({a = {}})", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object as (x object as (y int)))"
        );
        builder.indexValues("obj", new Object[] {
            null,
            Map.of(),
            Map.of("x", Map.of()),
            Map.of("x", Map.of("y", 1)),
            Map.of("x", Collections.singletonMap("y", null))
        });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString())
                .isEqualTo("+*:* -((((FieldExistsQuery [field=obj.x.y])~1))~1)");
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("x", Map.of()), Map.of("x", Collections.singletonMap("y", null)));

            assertThat(queryTester.toQuery("null_or_empty(obj['x'])").toString())
                .isEqualTo("+*:* -((FieldExistsQuery [field=obj.x.y])~1)");
            results = queryTester.runQuery("obj", "null_or_empty(obj['x'])");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("x", Map.of()), Map.of("x", Collections.singletonMap("y", null)));

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", Map.of("y", 1)));
        }
    }

    @Test
    public void test_null_or_empty_on_nested_objects_with_array_child() throws Exception {
        assertEvaluate("null_or_empty({a = {b = {c = []}}})", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object as (x object as (y object as (arr array(int)))))",
            () -> ++nextOid
        );
        builder.indexValues("obj", new Object[] {
            null,
            Map.of(),
            Map.of("x", Map.of("y", Map.of("arr", Arrays.asList(1)))),
            Map.of("x", Map.of("y", Map.of("arr", Arrays.asList((Object) null))))
        });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString())
                .isEqualTo(String.format("+*:* -((((((FieldExistsQuery [field=%s])~1))~1))~1)", queryTester.tableInfo().getReference("obj.x.y.arr").oid()));
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("x", Map.of("y", Map.of("arr", Arrays.asList((Object) null)))));

            assertThat(queryTester.toQuery("null_or_empty(obj['x'])").toString())
                .isEqualTo(String.format("+*:* -((((FieldExistsQuery [field=%s])~1))~1)", queryTester.tableInfo().getReference("obj.x.y.arr").oid()));
            results = queryTester.runQuery("obj", "null_or_empty(obj['x'])");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("x", Map.of("y", Map.of("arr", Arrays.asList((Object) null)))));

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", Map.of("y", Map.of("arr", Arrays.asList(1)))));
        }
    }


    @Test
    public void test_null_or_empty_on_object_with_nested_array() throws Exception {
        assertEvaluate("null_or_empty({a = []})", true);
        assertEvaluate("null_or_empty({a = [null]})", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj OBJECT AS (x INT[], y INT))",
            // since obj and each field in it (i.e. obj.x) are their own columns, they need their own OIDs
            () -> ++nextOid
        );


        Map<String, Object> mapAllNullOrEmpty = MapBuilder.<String, Object>newMapBuilder()
            .put("x", List.of())
            .put("y", null)
            .map();
        Map<String, Object> mapArrayWithNullAndNullInt = MapBuilder.<String, Object>newMapBuilder()
            .put("x", Arrays.asList((Object) null))
            .put("y", null)
            .map();
        Map<String, Object> mapArrayWithNullAndValuesAndNullInt = MapBuilder.<String, Object>newMapBuilder()
            .put("x", Arrays.asList(null, 1))
            .put("y", null)
            .map();

        builder.indexValues("obj", new Object[] {
            null,
            Map.of(),
            Map.of("x", List.of(1), "y", 1),
            Map.of("x", List.of(), "y", 1),
            mapAllNullOrEmpty,
            mapArrayWithNullAndNullInt,
            mapArrayWithNullAndValuesAndNullInt});
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString())
                .isEqualTo(
                    String.format(
                        "+*:* -((FieldExistsQuery [field=%s] FieldExistsQuery [field=%s])~1)",
                        queryTester.tableInfo().getReference("obj.x").oid(),
                        queryTester.tableInfo().getReference("obj.y").oid()
                    ));
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), mapAllNullOrEmpty, mapArrayWithNullAndNullInt);

            assertThat(queryTester.toQuery("null_or_empty(obj['x'])").toString())
                .isEqualTo(String.format("+*:* -FieldExistsQuery [field=%s]", queryTester.tableInfo().getReference("obj.x").oid()));
            results = queryTester.runQuery("obj", "null_or_empty(obj['x'])");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("x", List.of(), "y", 1), mapAllNullOrEmpty, mapArrayWithNullAndNullInt);

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", List.of(1), "y", 1), Map.of("x", List.of(), "y", 1), mapArrayWithNullAndValuesAndNullInt);
        }
    }


    @Test
    public void test_null_or_empty_on_object_with_nested_array_without_columnstore() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj OBJECT AS (x INT[] STORAGE WITH (columnstore = false), y INT))",
            // since obj and each field in it (i.e. obj.x) are their own columns, they need their own OIDs
            () -> ++nextOid
        );

        Map<String, Object> mapAllNullOrEmpty = MapBuilder.<String, Object>newMapBuilder()
            .put("x", List.of())
            .put("y", null)
            .map();

        Map<String, Object> mapNullAndArrayWithNull = MapBuilder.<String, Object>newMapBuilder()
            .put("x", Arrays.asList((Object) null))
            .put("y", null)
            .map();
        builder.indexValues("obj", new Object[] { null, Map.of(), Map.of("x", List.of(1), "y", 1), Map.of("x", List.of(), "y", 1), mapAllNullOrEmpty, mapNullAndArrayWithNull});
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString()).isEqualTo("null_or_empty(obj)");
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), mapAllNullOrEmpty, mapNullAndArrayWithNull);

            assertThat(queryTester.toQuery("null_or_empty(obj['x'])").toString()).isEqualTo("null_or_empty(obj['x'])");
            results = queryTester.runQuery("obj", "null_or_empty(obj['x'])");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("x", List.of(), "y", 1), mapAllNullOrEmpty, mapNullAndArrayWithNull);

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", List.of(1), "y", 1), Map.of("x", List.of(), "y", 1));
        }
    }

    @Test
    public void test_null_or_empty_on_multi_key_object() throws Exception {
        assertEvaluate("null_or_empty({a = null, b = null})", true);
        assertEvaluate("null_or_empty({a = 1, b = null})", false);
        assertEvaluate("null_or_empty({a = {}, b = null, c = []})", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object as (x int, y int))"
        );

        Map<String, Object> mapWithNull = MapBuilder.<String, Object>newMapBuilder()
            .put("x", 1)
            .put("y", null)
            .map();

        Map<String, Object> mapAllNull = MapBuilder.<String, Object>newMapBuilder()
            .put("x", null)
            .put("y", null)
            .map();

        builder.indexValues("obj", new Object[] { null, Map.of(), Map.of("x", 1, "y", 1), mapWithNull, mapAllNull });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString())
                .isEqualTo("+*:* -((FieldExistsQuery [field=obj.x] FieldExistsQuery [field=obj.y])~1)");
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), mapAllNull);

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", 1, "y", 1), mapWithNull);
        }
    }

    @Test
    public void test_null_or_empty_on_object_ignored_column_policy() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object(ignored) as (x int))"
        );
        builder.indexValues("obj", new Object[] { null, Map.of(), Map.of("x", 1), Collections.singletonMap("x", null), Map.of("z", 1) });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)")).hasToString("null_or_empty(_doc['obj'])");
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Collections.singletonMap("x", null));
            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", 1), Map.of("z", 1));
        }
    }

    @Test
    public void test_null_or_empty_on_mixed_column_policy() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object as (oo object(ignored)))"
        );

        builder.indexValues(
            "obj",
            new Object[] {
                null,
                Map.of(),
                Map.of("oo", Map.of("b", 1)),
                Map.of("oo", Collections.singletonMap("b", null)),
                Collections.singletonMap("oo", null)
            });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)")).hasToString("null_or_empty(obj)");
            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("oo", Collections.singletonMap("b", null)), Collections.singletonMap("oo", null));
            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("oo", Map.of("b", 1)));

            assertThat(queryTester.toQuery("null_or_empty(obj['oo'])")).hasToString("null_or_empty(_doc['obj']['oo'])");
            results = queryTester.runQuery("obj", "null_or_empty(obj['oo'])");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of(), Map.of("oo", Collections.singletonMap("b", null)), Collections.singletonMap("oo", null));
            results = queryTester.runQuery("obj", "not null_or_empty(obj['oo'])");
            assertThat(results).containsExactlyInAnyOrder(Map.of("oo", Map.of("b", 1)));
        }
    }

    @Test
    public void test_null_or_empty_on_object_with_no_defined_subcolumns() throws Exception {
        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (obj object(dynamic))"
        );
        builder.indexValues("obj", new Object[] { null, Map.of(), Map.of("x", 1) });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(obj)").toString())
                .isEqualTo("null_or_empty(obj)");

            List<Object> results = queryTester.runQuery("obj", "null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(null, Map.of());

            results = queryTester.runQuery("obj", "not null_or_empty(obj)");
            assertThat(results).containsExactlyInAnyOrder(Map.of("x", 1));
        }
    }


    @Test
    public void test_null_or_empty_on_array() throws Exception {
        assertEvaluate("null_or_empty(null::text[])", true);
        assertEvaluate("null_or_empty(['foo', 'bar'])", false);
        assertEvaluate("null_or_empty([])", true);
        assertEvaluate("null_or_empty([null])", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (arr integer[])"
        );
        builder.indexValues("arr", new Object[] { null, List.of(), List.of(1, 2, 3), Arrays.asList((Object) null), Arrays.asList((Object) null, 1) });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(arr)").toString())
                .isEqualTo("+*:* -FieldExistsQuery [field=arr]");
            List<Object> results = queryTester.runQuery("arr", "null_or_empty(arr)");
            assertThat(results).containsExactlyInAnyOrder(null, List.of(), Arrays.asList((Object) null));

            results = queryTester.runQuery("arr", "not null_or_empty(arr)");
            assertThat(results).containsExactlyInAnyOrder(List.of(1, 2, 3), Arrays.asList((Object) null, 1));
        }
    }

    @Test
    public void test_null_or_empty_on_nested_array() throws Exception {
        assertEvaluate("null_or_empty([[null]])", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (arr integer[][])"
        );
        builder.indexValues("arr", new Object[] { null, List.of(), List.of(List.of(1, 2, 3)), List.of(Arrays.asList((Object) null)), List.of(Arrays.asList((Object) null, 1)) });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(arr)").toString())
                .isEqualTo("+*:* -FieldExistsQuery [field=arr]");
            List<Object> results = queryTester.runQuery("arr", "null_or_empty(arr)");
            assertThat(results).containsExactlyInAnyOrder(null, List.of(), List.of(Arrays.asList((Object) null)));

            results = queryTester.runQuery("arr", "not null_or_empty(arr)");
            assertThat(results).containsExactlyInAnyOrder(List.of(List.of(1, 2, 3)), List.of(Arrays.asList((Object) null, 1)));
        }
    }

    @Test
    public void test_null_or_empty_on_array_of_objects() throws Exception {
        assertEvaluate("null_or_empty([{}])", true);

        QueryTester.Builder builder = new QueryTester.Builder(
            THREAD_POOL,
            clusterService,
            Version.CURRENT,
            "create table tbl (arr array(object as(x int)))"
        );
        builder.indexValues("arr", new Object[] { null, List.of(), List.of(Map.of()), List.of(Map.of("x", 1)), List.of(Collections.singletonMap("x", null)) });
        try (var queryTester = builder.build()) {
            assertThat(queryTester.toQuery("null_or_empty(arr)").toString())
                .isEqualTo("null_or_empty(arr)");
            List<Object> results = queryTester.runQuery("arr", "null_or_empty(arr)");
            assertThat(results).containsExactlyInAnyOrder(null, List.of(), List.of(Map.of()), List.of(Collections.singletonMap("x", null)));

            results = queryTester.runQuery("arr", "not null_or_empty(arr)");
            assertThat(results).containsExactlyInAnyOrder(List.of(Map.of("x", 1)));
        }
    }
}
