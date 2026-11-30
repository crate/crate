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

package io.crate.protocols.postgres.types;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.junit.Test;

import io.crate.common.collections.MapBuilder;
import io.crate.metadata.RelationLookup;
import io.crate.metadata.RelationName;

public class JsonTypeTest extends BasePGTypeTest<Object> {

    private Map<String, Object> map = MapBuilder.<String, Object>newMapBuilder()
        .put("foo", "bar")
        .put("x", 10)
        .map();

    public JsonTypeTest() {
        super(JsonType.INSTANCE);
    }

    @Test
    public void testWriteValue() throws Exception {
        byte[] expectedBytes = new byte[]{
            0, 0, 0, 20, 123, 34, 102, 111, 111, 34, 58, 34, 98, 97, 114, 34, 44, 34, 120, 34, 58, 49, 48, 125
        };
        assertBytesWritten(map, expectedBytes, 24);
    }

    @Test
    public void testReadValue() throws Exception {
        byte[] bytes = new byte[]{
            123, 34, 102, 111, 111, 34, 58, 34, 98, 97, 114, 34, 44, 34, 120, 34, 58, 49, 48, 125
        };
        assertBytesReadBinary(bytes, map, 20);
    }

    @Test
    public void test_can_encode_list_of_scalar_values_nested_maps_and_lists() throws Exception {
        RelationLookup relationLookup = new RelationLookup() {

            @Override
            public int getDisplayRelationOid(RelationName relationName) {
                return 0;
            }

            @Override
            public @Nullable RelationName getRelationName(int displayOid) {
                return null;
            }
        };
        List<Object> value = List.of(10, "foo", Map.of("x", 1), List.of(4, 2));
        byte[] encodedJSON = JsonType.INSTANCE.encodeAsUTF8Text(value);
        Object roundtripValue = JsonType.INSTANCE.decodeUTF8Text(encodedJSON, relationLookup);
        assertThat(roundtripValue).isEqualTo(value);
        String string = new String(encodedJSON, StandardCharsets.UTF_8);
        assertThat(string).isEqualTo("[10,\"foo\",{\"x\":1},[4,2]]");
    }
}
