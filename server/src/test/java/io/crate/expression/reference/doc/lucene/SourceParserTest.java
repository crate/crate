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

package io.crate.expression.reference.doc.lucene;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.test.ESTestCase;
import org.junit.Test;
import org.locationtech.spatial4j.shape.Point;

import io.crate.common.collections.Maps;
import io.crate.metadata.ColumnIdent;
import io.crate.sql.tree.BitString;
import io.crate.sql.tree.ColumnPolicy;
import io.crate.types.ArrayType;
import io.crate.types.BitStringType;
import io.crate.types.DataTypes;
import io.crate.types.GeoPointType;
import io.crate.types.ObjectType;
import io.crate.types.UndefinedType;

public class SourceParserTest extends ESTestCase {

    @Test
    public void test_extract_single_value_from_json_with_multiple_columns() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        var column = ColumnIdent.of("_doc", List.of("x"));
        sourceParser.register(column, DataTypes.INTEGER);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
               {"x": 10, "y": 20}
            """));

        assertThat(result.get("x")).isEqualTo(10);
        assertThat(result.get("y")).isNull();
    }

    @Test
    public void test_unnecessary_leafs_of_object_columns_are_not_collected() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        var x = ColumnIdent.of("_doc", List.of("obj", "x"));
        var z = ColumnIdent.of("_doc", List.of("obj", "z"));
        sourceParser.register(x, DataTypes.INTEGER);
        sourceParser.register(z, DataTypes.LONG);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {"obj": {"x": 1, "y": 2, "z": 3}}
            """));

        assertThat(Maps.getByPath(result, "obj.x")).isEqualTo(1);
        assertThat(Maps.getByPath(result, "obj.y")).isNull();
        assertThat(Maps.getByPath(result, "obj.z")).isEqualTo(3L);
    }

    @Test
    public void test_full_object_is_collected_if_full_object_requested() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        var obj = ColumnIdent.of("_doc", List.of("obj"));
        var x = ColumnIdent.of("_doc", List.of("obj", "x"));
        // the order in which the columns are registered must not matter
        boolean xFirst = randomBoolean();
        if (xFirst) {
            sourceParser.register(x, DataTypes.INTEGER);
            sourceParser.register(obj, ObjectType.UNTYPED);
        } else {
            sourceParser.register(obj, ObjectType.UNTYPED);
            sourceParser.register(x, DataTypes.INTEGER);
        }

        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {"obj": {"x": 1, "y": 2}}
            """));

        assertThat(result.get("obj")).isEqualTo(Map.of("x", 1, "y", 2));
    }

    @Test
    public void test_string_encoded_numbers_will_be_parsed_by_data_type() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        sourceParser.register(ColumnIdent.of("_doc", List.of("i")), DataTypes.INTEGER);
        sourceParser.register(ColumnIdent.of("_doc", List.of("l")), DataTypes.LONG);
        sourceParser.register(ColumnIdent.of("_doc", List.of("f")), DataTypes.FLOAT);
        sourceParser.register(ColumnIdent.of("_doc", List.of("d")), DataTypes.DOUBLE);
        sourceParser.register(ColumnIdent.of("_doc", List.of("s")), DataTypes.SHORT);
        sourceParser.register(ColumnIdent.of("_doc", List.of("b")), DataTypes.BYTE);
        sourceParser.register(ColumnIdent.of("_doc", List.of("ts")), DataTypes.TIMESTAMP);
        sourceParser.register(ColumnIdent.of("_doc", List.of("tsz")), DataTypes.TIMESTAMPZ);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
            {"i": "1", "l": "2", "f": "0.12", "d": "0.23", "s": "4", "b": "5", "ts": "915757200000", "tsz": "915757200000"}
            """));

        assertThat(result.get("i")).isEqualTo(1);
        assertThat(result.get("l")).isEqualTo(2L);
        assertThat(result.get("f")).isEqualTo(0.12f);
        assertThat(result.get("d")).isEqualTo(0.23d);
        assertThat(result.get("s")).isEqualTo((short) 4);
        assertThat(result.get("b")).isEqualTo((byte) 5);
        assertThat(result.get("ts")).isEqualTo(915757200000L);
        assertThat(result.get("tsz")).isEqualTo(915757200000L);
    }

    @Test
    public void test_string_encoded_boolean_will_be_parsed_by_data_type() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        sourceParser.register(ColumnIdent.of("_doc", List.of("b")), DataTypes.BOOLEAN);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {"b": "true"}
            """));

        assertThat(result.get("b")).isEqualTo(true);
    }

    @Test
    public void test_uses_inner_type_info_to_parse_objects() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        BitStringType bitStringType = new BitStringType(4);
        ObjectType objectType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("bs", bitStringType)
            .build();
        sourceParser.register(ColumnIdent.of("_doc", List.of("o")), objectType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
            {
                "o": {
                    "bs": "CQ=="
                }
            }
            """
        ));
        assertThat(result)
            .extracting("o")
            .extracting("bs")
            .isEqualTo(BitString.ofRawBits("1001"));
    }

    @Test
    public void test_null_object_sibling_subcolumn_has_same_name() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        ObjectType innerObjectType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("target", DataTypes.FLOAT)
            .build();
        ObjectType outerObjectType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("inner_object", innerObjectType)
            .setInnerType("target", DataTypes.STRING)
            .build();
        sourceParser.register(ColumnIdent.of("_doc", List.of("outer_object")), outerObjectType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
            {
                "outer_object": {
                    "inner_object": null,
                    "target": "some text"
                }
            }
            """));

        assertThat(result)
            .extracting("outer_object")
            .extracting("inner_object")
            .isNull();

        assertThat(result)
            .extracting("outer_object")
            .extracting("target")
            .isEqualTo("some text");
    }

    @Test
    public void test_null_object_next_not_sibling_column_has_same_name() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        ObjectType objectType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("target", DataTypes.FLOAT)
            .build();
        sourceParser.register(ColumnIdent.of("_doc", List.of("obj")), objectType);
        sourceParser.register(ColumnIdent.of("_doc", List.of("target")), DataTypes.STRING);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
            {
                "obj": null,
                "target": "some text"
            }
            """));

        assertThat(result)
            .extracting("obj")
            .isNull();

        assertThat(result)
            .extracting("target")
            .isEqualTo("some text");
    }

    // tracks a bug: https://github.com/crate/crate/issues/13504
    @Test
    public void test_nested_array_access() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        // ex:
        //   CREATE TABLE test (
        //   "a" array(object as (
        //   "b" array(object as (
        //   "s" string
        //   )))));
        //   SELECT a['b'] from test; -- a['b'] is array(array(object))
        ArrayType<?> type = new ArrayType<>(new ArrayType<>(ObjectType.of(ColumnPolicy.DYNAMIC).setInnerType("s", DataTypes.STRING).build()));
        sourceParser.register(ColumnIdent.of("_doc", List.of("a", "b")), type);
        var result = sourceParser.parse(new BytesArray(
            """
            {
                "a": [
                    {
                        "b": [
                            { "s": "1" },
                            { "s": "2" },
                            { "s": "3" }
                        ]
                    }
                ]
            }
            """));
        assertThat(result).isEqualTo(
            Map.of("a",
                   List.of(Map.of("b",
                                  List.of(
                                      Map.of("s", "1"),
                                      Map.of("s", "2"),
                                      Map.of("s", "3")
                                  )
                           )
                   )
            )
        );
    }

    @Test
    public void test_nested_array_of_geotype() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        ArrayType<?> type = new ArrayType<>(new ArrayType<>(GeoPointType.INSTANCE));
        sourceParser.register(ColumnIdent.of("_doc", List.of("a")), type);
        var result = sourceParser.parse(new BytesArray("""
            { "a" : [ [ [1, 2], [1, 2], [3, 4] ], [ [5, 6], [7, 8] ] ] }
            """));
        assertThat(result.get("a")).isInstanceOf(List.class);
        List<?> first = (List<?>) ((List<?>)result.get("a")).getFirst();
        assertThat(first.getFirst()).isInstanceOf(Point.class);

    }

    // https://github.com/crate/crate/issues/13990
    @Test
    public void test_convert_empty_or_null_arrays_added_dynamically_to_nulls() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        var type = ObjectType.UNTYPED;
        sourceParser.register(ColumnIdent.of("_doc", List.of("x")), type);
        var result = sourceParser.parse(
            new BytesArray(
                """
                    {
                        "x": [null]
                    }
                    """
            ));
        var expected = new HashMap<String, Object>();
        expected.put("x", null);
        assertThat(result).isEqualTo(expected);
    }

    // https://github.com/crate/crate/issues/14451
    @Test
    public void test_nested_arrays_from_ignored_objects() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        sourceParser.register(ColumnIdent.of("_doc", List.of("obj", "x")), UndefinedType.INSTANCE);
        var result = sourceParser.parse(
            new BytesArray(
                """
                    {
                        "obj" : {
                            "x": [[1,2],[3,4]]
                        }
                    }
                    """
            ));
        assertThat(result).isEqualTo(Map.of("obj", Map.of("x", List.of(List.of(1, 2), List.of(3, 4)))));
    }

    @Test
    public void test_dropped_leaf_sub_column() {
        String deleted = "ob";
        SourceParser sourceParser = new SourceParser(
            oidOrName -> {
                return oidOrName.equals(deleted) ? null : oidOrName;
            },
            true
        );
        var ooType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("oa", DataTypes.INTEGER)
            .setInnerType("ob", DataTypes.INTEGER)
            .build();
        var oType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("a", DataTypes.INTEGER)
            .setInnerType("b", DataTypes.INTEGER)
            .setInnerType("oo", ooType)
            .build();

        sourceParser.register(ColumnIdent.of("_doc", List.of("o")), oType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {"o": {"a":1, "b":2, "oo":{"oa": 11, "ob":22, "oc":33}}}
            """));

        assertThat(Maps.getByPath(result, "o.a")).isEqualTo(1);
        assertThat(Maps.getByPath(result, "o.b")).isEqualTo(2);
        assertThat(Maps.getByPath(result, "o.oo.oa")).isEqualTo(11);
        assertThat(Maps.getByPath(result, "o.oo.ob")).isNull();
    }

    @Test
    public void test_drop_sub_column_with_children_collect_parent_column() {
        var ooType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("a", DataTypes.INTEGER)
            .setInnerType("b", DataTypes.INTEGER)
            .build();
        var oType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("oo", ooType)
            .setInnerType("a", DataTypes.INTEGER)
            .setInnerType("b", DataTypes.INTEGER)
            .build();

        String deleted = "oo";
        SourceParser sourceParser = new SourceParser(
            nameOrOid -> nameOrOid.equals(deleted) ? null : nameOrOid,
            true
        );
        // Register parent column in order to collect ony this one, ignoring any other column
        sourceParser.register(ColumnIdent.of("_doc", List.of("o")), oType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {"o": {"a" : 1, "b": 2, "oo": {"a": 11, "b": 22, "c": 3}}, "x": 4}
            """));

        assertThat(Maps.getByPath(result, "o.a")).isEqualTo(1);
        assertThat(Maps.getByPath(result, "o.b")).isEqualTo(2);
        assertThat(Maps.getByPath(result, "o.oo")).isNull();
        assertThat(Maps.getByPath(result, "x")).isNull();
    }

    @Test
    public void test_drop_sub_column_with_children_collect_all() {
        String deleted = "oo";
        SourceParser sourceParser = new SourceParser(
            nameOrOid -> nameOrOid.equals(deleted) ? null : nameOrOid,
            true
        );

        // We don't register any column to the SourceParser in order to parse the complete document
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {"o": {"a" : 1, "b": 2, "oo": {"a": 11, "b": 22, "c": 3}}, "x": 4}
            """));

        assertThat(Maps.getByPath(result, "o.a")).isEqualTo(1);
        assertThat(Maps.getByPath(result, "o.b")).isEqualTo(2);
        assertThat(Maps.getByPath(result, "o.oo")).isNull();
        assertThat(Maps.getByPath(result, "x")).isEqualTo(4);
    }

    @Test
    public void test_alter_table_drop_leaf_subcolumn_with_parent_object_array() {
        Set<String> deleted = Set.of("ob", "ot");
        SourceParser sourceParser = new SourceParser(
            nameOrOid -> deleted.contains(nameOrOid) ? null : nameOrOid,
            true
        );
        var ooType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("a", DataTypes.INTEGER)
            .setInnerType("c", DataTypes.INTEGER)
            .setInnerType("s", DataTypes.INTEGER)
            .build();
        var oType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("a", DataTypes.INTEGER)
            .setInnerType("b", DataTypes.INTEGER)
            .setInnerType("oo", new ArrayType<>(ooType))
            .setInnerType("s", DataTypes.INTEGER)
            .setInnerType("t", DataTypes.INTEGER)
            .build();

        sourceParser.register(ColumnIdent.of("_doc", List.of("o")), oType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
            {
              "o": {
                "a": 1,
                "b": 2,
                "oo": [
                  {
                    "a": 11,
                    "ob": 22,
                    "c": 33,
                    "s": 33,
                    "ot": 44
                  }
                ],
                "s": 3,
                "t": 4
              }
            }
            """));

        assertThat(Maps.getByPath(result, "o.a")).isEqualTo(1);
        assertThat(Maps.getByPath(result, "o.b")).isEqualTo(2);
        assertThat(Maps.getByPath(result, "o.s")).isEqualTo(3);
        assertThat(Maps.getByPath(result, "o.t")).isEqualTo(4);
        //noinspection unchecked
        Map<String, Object> innerObj = (Map<String, Object>) ((List<?>) Maps.getByPath(result, "o.oo")).getFirst();
        assertThat(innerObj).containsExactly(
            Map.entry("a", 11),
            Map.entry("c", 33),
            Map.entry("s", 33)
        );
    }

    @Test
    public void test_nested_dropped_columns_are_not_collected() {
        var ooType = ObjectType.of(ColumnPolicy.DYNAMIC)
                .setInnerType("a", DataTypes.INTEGER)
                .setInnerType("b", DataTypes.INTEGER)
                .build();
        var oType = ObjectType.of(ColumnPolicy.DYNAMIC)
                .setInnerType("oo", ooType)
                .setInnerType("a", DataTypes.INTEGER)
                .setInnerType("b", DataTypes.INTEGER)
                .build();

        String deleted = "oo";
        SourceParser sourceParser = new SourceParser(
            oidOrName -> oidOrName.equals(deleted) ? null : oidOrName,
            true
        );

        sourceParser.register(ColumnIdent.of("_doc", List.of("o")), oType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
                """
                    {"o": {"a" : 1, "b": 2, "oo": {"a": 11, "b": 22, "c": 3}}}
                """));

        assertThat(Maps.getByPath(result, "o.a")).isEqualTo(1);
        assertThat(Maps.getByPath(result, "o.b")).isEqualTo(2);
        assertThat(Maps.getByPath(result, "o.oo")).isNull();

    }

    @Test
    @SuppressWarnings("unchecked")
    public void test_parse_long_from_object_array() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);

        var objType = ObjectType.of(ColumnPolicy.DYNAMIC)
            .setInnerType("x", DataTypes.LONG)
            .build();
        var objArray = new ArrayType<>(objType);
        sourceParser.register(ColumnIdent.of("_doc", "os"), objArray);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
            {
                "os": [
                    {"x": 10},
                    {"x": 20}
                ]
            }
            """
        ));
        assertThat((List<Map<String, Object>>) result.get("os")).containsExactly(
            Map.of("x", 10L),
            Map.of("x", 20L)
        );
    }

    // tracks a bug: https://github.com/crate/crate/issues/20831
    @Test
    public void test_parse_unknown_keys_from_ignored_objects() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        var objectWithDeclaredColumn = ObjectType.of(ColumnPolicy.IGNORED)
            .setInnerType("k", DataTypes.INTEGER)
            .build();
        var objectWithoutDeclaredColumns = ObjectType.of(ColumnPolicy.IGNORED).build();
        sourceParser.register(ColumnIdent.of("_doc", "ai"), new ArrayType<>(objectWithDeclaredColumn));
        sourceParser.register(ColumnIdent.of("_doc", "au"), new ArrayType<>(objectWithoutDeclaredColumns));
        sourceParser.register(ColumnIdent.of("_doc", "i"), objectWithDeclaredColumn);
        sourceParser.register(ColumnIdent.of("_doc", "u"), objectWithoutDeclaredColumns);

        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {
                    "ai": [{"k": 1, "u": 2}],
                    "au": [{"k": 1, "u": 2}],
                    "i": {"k": 1, "u": 2},
                    "u": {"k": 1, "u": 2}
                }
                """
        ));

        assertThat((List<Map<String, Object>>) result.get("ai"))
            .containsExactly(Map.of("k", 1, "u", 2));
        assertThat((List<Map<String, Object>>) result.get("au"))
            .containsExactly(Map.of("k", 1, "u", 2));
        assertThat((Map<String, Object>) result.get("i"))
            .containsExactlyInAnyOrderEntriesOf(Map.of("k", 1, "u", 2));
        assertThat((Map<String, Object>) result.get("u"))
            .containsExactlyInAnyOrderEntriesOf(Map.of("k", 1, "u", 2));
    }

    @Test
    public void test_parser_uses_null_values_instead_throwing_exceptions_on_value_parsing_errors() {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), false);
        var column = ColumnIdent.of("_doc", List.of("x"));
        sourceParser.register(column, DataTypes.INTEGER);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
               {"x": "foo"}
            """));

        assertThat(result.get("x")).isNull();
    }

    @Test
    public void test_ignored_object_with_big_integral_number_is_parsed_as_bigdecimal() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        ObjectType objectType = ObjectType.of(ColumnPolicy.IGNORED).build();
        sourceParser.register(ColumnIdent.of("_doc", List.of("o")), objectType);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {
                    "o": {
                        "x": 30000000000000000000000000000000
                    }
                }
            """
        ));
        assertThat(Maps.getByPath(result, "o.x")).isInstanceOf(BigDecimal.class);
    }

    @Test
    public void test_object_key_with_same_name_as_top_level_array_doesnt_exclude_array() throws Exception {
        SourceParser sourceParser = new SourceParser(UnaryOperator.identity(), true);
        sourceParser.register(ColumnIdent.of("_doc", "a"), DataTypes.INTEGER_ARRAY);
        ObjectType objectType = ObjectType.of(ColumnPolicy.STRICT)
            .setInnerType("a", DataTypes.INTEGER)
            .build();
        sourceParser.register(ColumnIdent.of("_doc", "o"), objectType);
        sourceParser.register(ColumnIdent.of("_doc", List.of("o", "a")), DataTypes.INTEGER);
        Map<String, Object> result = sourceParser.parse(new BytesArray(
            """
                {
                    "a": [1, 2],
                    "o": {
                        "a": 10
                    }
                }
            """
        ));
        assertThat(result).containsAllEntriesOf(Map.of(
            "a", List.of(1, 2),
            "o", Map.of("a", 10)
        ));
    }
}
