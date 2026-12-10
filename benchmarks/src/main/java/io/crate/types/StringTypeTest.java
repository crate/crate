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

package io.crate.types;

import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(value = Scope.Benchmark)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 2)
@Fork(1)
public class StringTypeTest {

    boolean value = true;

    @Param({"ascii", "bmp", "supplementary", "mixed"})
    String input;

    String left;
    String right;

    @Setup
    public void setup() {
        switch (input) {
            case "ascii" -> {
                left = "abcdefghijklmnopqrstuvwxyz012345A";
                right = "abcdefghijklmnopqrstuvwxyz012345B";
            }
            case "bmp" -> {
                left = "abcdefghijklmnopqrstuvwxyz012345Ａ";
                right = "abcdefghijklmnopqrstuvwxyz012345Ｂ";
            }
            case "supplementary" -> {
                left = "abcdefghijklmnopqrstuvwxyz012345😀";
                right = "abcdefghijklmnopqrstuvwxyz012345😁";
            }
            case "mixed" -> {
                left = "abcdefghijklmnopqrstuvwxyz012345Ａ";
                right = "abcdefghijklmnopqrstuvwxyz012345😀";
            }
            default -> throw new IllegalArgumentException(input);
        }
    }

    @Benchmark
    public String booleanConversion() throws Exception {
        return StringType.INSTANCE.implicitCast(value);
    }

    @Benchmark
    public int stringCompareTo() {
        return left.compareTo(right);
    }

    @Benchmark
    public int codePointOrder() {
        return StringType.INSTANCE.compare(left, right);
    }
}
