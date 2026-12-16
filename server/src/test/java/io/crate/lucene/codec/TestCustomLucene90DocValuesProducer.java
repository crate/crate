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

package io.crate.lucene.codec;

import static io.crate.lucene.codec.CustomLucene90DocValuesProducer.canTransformGcdBounds;
import static io.crate.lucene.codec.CustomLucene90DocValuesProducer.transformGcdBounds;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.Test;

public class TestCustomLucene90DocValuesProducer {

    @Test
    public void testCanTransformGcdBounds() {
        assertThat(canTransformGcdBounds(Long.MIN_VALUE, 9, 10, 64)).isTrue();
        assertThat(canTransformGcdBounds(11, Long.MAX_VALUE, 10, 64)).isTrue();

        long delta = -10;
        long highestSafeBound = Long.MAX_VALUE + delta;
        assertThat(canTransformGcdBounds(delta, highestSafeBound, delta, 64)).isTrue();
        assertThat(canTransformGcdBounds(delta, highestSafeBound + 1, delta, 64)).isFalse();
        assertThat(canTransformGcdBounds(highestSafeBound + 1, highestSafeBound + 1, delta, 64)).isFalse();
        assertThat(canTransformGcdBounds(delta, Long.MAX_VALUE, delta, 56)).isTrue();
        assertThat(canTransformGcdBounds(delta, Long.MAX_VALUE, delta, 64)).isFalse();

        assertThat(canTransformGcdBounds(Long.MIN_VALUE, -1, Long.MIN_VALUE, 64)).isTrue();
        assertThat(canTransformGcdBounds(0, 0, Long.MIN_VALUE, 64)).isFalse();
    }

    @Test
    public void testTransformGcdBounds() {
        assertThat(canTransformGcdBounds(-3, 0, -4, 4)).isTrue();
        assertThat(transformGcdBounds(-3, 0, 2, -4, 4)).containsExactly(1, 2);

        assertThat(canTransformGcdBounds(Long.MIN_VALUE, -2, -4, 4)).isTrue();
        assertThat(transformGcdBounds(Long.MIN_VALUE, -2, 2, -4, 4)).containsExactly(0, 1);

        assertThat(canTransformGcdBounds(1, Long.MAX_VALUE, -4, 4)).isTrue();
        assertThat(transformGcdBounds(1, Long.MAX_VALUE, 2, -4, 4)).containsExactly(3, Long.MAX_VALUE);

        assertThat(canTransformGcdBounds(Long.MIN_VALUE, -5, -4, 4)).isTrue();
        assertThat(transformGcdBounds(Long.MIN_VALUE, -5, 2, -4, 4)).isNull();

        assertThat(canTransformGcdBounds(11, 14, 10, 64)).isTrue();
        assertThat(transformGcdBounds(11, 14, 5, 10, 64)).isNull();

        assertThat(canTransformGcdBounds(Long.MIN_VALUE, 10, 10, 64)).isTrue();
        assertThat(transformGcdBounds(Long.MIN_VALUE, 10, 5, 10, 64)).containsExactly(0, 0);

        assertThat(canTransformGcdBounds(Long.MIN_VALUE, -1, Long.MIN_VALUE, 64)).isTrue();
        assertThat(transformGcdBounds(Long.MIN_VALUE, -1, 1, Long.MIN_VALUE, 64)).containsExactly(0, Long.MAX_VALUE);

        assertThat(canTransformGcdBounds(-10, Long.MAX_VALUE - 10, -10, 64)).isTrue();
        assertThat(transformGcdBounds(-10, Long.MAX_VALUE - 10, 1, -10, 64)).containsExactly(0, Long.MAX_VALUE);
    }
}
