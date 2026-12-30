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

package io.crate.execution.engine.aggregation.impl;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.Version;
import org.junit.Before;
import org.junit.Test;

import io.crate.data.breaker.RamAccounting;
import io.crate.expression.symbol.Literal;
import io.crate.metadata.FunctionType;
import io.crate.metadata.functions.Signature;
import io.crate.metadata.functions.Signature.Feature;
import io.crate.operation.aggregation.AggregationTestCase;
import io.crate.testing.PlainRamAccounting;
import io.crate.types.ArrayType;
import io.crate.types.DataTypes;
import io.crate.types.NumericType;

public class PercentileNumericAggregationTest extends AggregationTestCase {
    private static final Signature SINGLE_FRACTION_SIGNATURE =
        Signature.builder(PercentileAggregation.NAME, FunctionType.AGGREGATE)
            .argumentTypes(DataTypes.NUMERIC.getTypeSignature(), DataTypes.DOUBLE.getTypeSignature())
            .returnType(DataTypes.NUMERIC.getTypeSignature())
            .features(Feature.DETERMINISTIC)
            .build();

    private static final Signature ARRAY_FRACTION_SIGNATURE =
        Signature.builder(PercentileAggregation.NAME, FunctionType.AGGREGATE)
            .argumentTypes(DataTypes.NUMERIC.getTypeSignature(), DataTypes.DOUBLE_ARRAY.getTypeSignature())
            .returnType(new ArrayType<>(DataTypes.NUMERIC).getTypeSignature())
            .features(Feature.DETERMINISTIC)
            .build();

    private Object execSingleFractionPercentile(NumericType numericType, Object[][] rows) throws Exception {
        return executeAggregation(
            SINGLE_FRACTION_SIGNATURE,
            List.of(numericType, DataTypes.DOUBLE),
            DataTypes.NUMERIC,
            rows,
            true,
            List.of()
        );
    }

    private Object execArrayFractionPercentile(NumericType numericType, Object[][] rows) throws Exception {
        return executeAggregation(
            ARRAY_FRACTION_SIGNATURE,
            List.of(numericType, DataTypes.DOUBLE_ARRAY),
            new ArrayType<>(DataTypes.NUMERIC),
            rows,
            true,
            List.of()
        );
    }


    private PercentileNumericAggregation singleArgPercentile;
    private PercentileNumericAggregation arraysPercentile;

    @Before
    public void initFunctions() throws Exception {
        singleArgPercentile = (PercentileNumericAggregation) nodeCtx.functions().getQualified(
                SINGLE_FRACTION_SIGNATURE,
                List.of(DataTypes.NUMERIC, DataTypes.DOUBLE),
                DataTypes.NUMERIC
        );
        arraysPercentile = (PercentileNumericAggregation) nodeCtx.functions().getQualified(
                ARRAY_FRACTION_SIGNATURE,
                List.of(DataTypes.NUMERIC, DataTypes.DOUBLE_ARRAY),
                new ArrayType<>(DataTypes.NUMERIC)
        );
    }

    @Test
    public void test_calculates_percentile_on_numeric_column() throws Exception {
        Object[][] rows = new Object[11][];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = new Object[]{BigDecimal.valueOf(i).setScale(2), 0.5};
        }
        assertThat((BigDecimal) execSingleFractionPercentile(new NumericType(10, 2), rows)).isEqualByComparingTo("5.00");
    }

    @Test
    public void test_calculates_percentiles_on_numeric_column_with_array_fractions() throws Exception {
        Object[][] rows = new Object[11][];
        List<Double> fractions = Arrays.asList(0.5, 0.8);

        for (int i = 0; i < rows.length; i++) {
            rows[i] = new Object[]{BigDecimal.valueOf(i).setScale(2), fractions};
        }
        assertThat(execArrayFractionPercentile(new NumericType(10, 2), rows)).isEqualTo(List.of(new BigDecimal("5.00"), new BigDecimal("8.00")));
    }

    @Test
    public void test_preserves_precision_beyond_double() throws Exception {
        // 20 decimal digits in the test cases, CrateDB double has only 15 decimal digits precision
        BigDecimal a = new BigDecimal("1.00000000000000000001");
        BigDecimal b = new BigDecimal("1.00000000000000000002");
        BigDecimal c = new BigDecimal("1.00000000000000000003");

        Object[][] rows = {{a, 0.5}, {b, 0.5}, {c, 0.5}};
        assertThat(execSingleFractionPercentile(new NumericType(38, 20), rows)).isEqualTo(b);
    }

    @Test
    public void test_raises_if_no_fraction_provided() throws Exception {
        assertThatThrownBy(() -> execSingleFractionPercentile(
            new NumericType(10, 2),
            new Object[][]{ {1, null} }))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Fraction is required for percentile");
    }

    @Test
    public void test_raises_if_array_fractions_has_null() throws Exception {
        List<Double> fractions = Arrays.asList(0.5, null);
        assertThatThrownBy(() -> execArrayFractionPercentile(
            new NumericType(10, 2),
            new Object[][]{ {1, fractions} }))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Fraction is required for percentile");
    }

    @Test
    public void test_raises_if_fraction_out_of_range() throws Exception {
        assertThatThrownBy(() -> execSingleFractionPercentile(
            new NumericType(10, 2),
            new Object[][]{ {1, -1.2} }))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Fraction must be between 0 and 1, got: -1.2");

        assertThatThrownBy(() -> execSingleFractionPercentile(
            new NumericType(10, 2),
            new Object[][]{ {1, 1.2} }))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Fraction must be between 0 and 1, got: 1.2");
    }

    @Test
    public void test_raises_if_fraction_in_array_out_of_range() throws Exception {
        assertThatThrownBy(() -> execArrayFractionPercentile(
            new NumericType(10, 2),
            new Object[][]{
                {1, Arrays.asList(1.2)},
            }))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Fraction must be between 0 and 1, got: 1.2");

        assertThatThrownBy(() -> execArrayFractionPercentile(
            new NumericType(10, 2),
            new Object[][]{ {1, Arrays.asList(-1.2)} }))
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("Fraction must be between 0 and 1, got: -1.2");
    }


    @Test
    public void test_null_input_values() throws Exception {
        BigDecimal b = new BigDecimal("9007199254740995");
        BigDecimal c = new BigDecimal("9007199254740997");

        Object[][] rows = {{null, 0.9}, {b, 0.9}, {c, 0.9}};
        assertThat(execSingleFractionPercentile(new NumericType(38, 20), rows)).isEqualTo(c);

        Object[][] allNull = {{null, 0.5}, {null, 0.5}, {null, 0.5}};
        assertThat(execSingleFractionPercentile(new NumericType(38, 20), allNull)).isNull();
    }


    @Test
    public void test_empty_rows() throws Exception {
        Object result = execSingleFractionPercentile(new NumericType(38, 20), new Object[][]{});
        assertThat(result).isNull();
    }

    @Test
    public void test_iterate() throws Exception {
        PercentileNumericAggregation agg = singleArgPercentile;
        PercentileNumericAggregation.State state = agg.newState(RamAccounting.NO_ACCOUNTING, Version.CURRENT, memoryManager);
        assertThat(state.isInitialized()).isFalse();
        PercentileNumericAggregation.State iteratedState = agg.iterate(RamAccounting.NO_ACCOUNTING, memoryManager, state, Literal.of(new BigDecimal("1")), Literal.of(0.5));
        assertThat(iteratedState.isInitialized()).isTrue();
        assertThat(state.getSingleResult()).isEqualByComparingTo("1");
    }

    @Test
    public void test_return_types() throws Exception {
        assertThat(singleArgPercentile.boundSignature().returnType()).isEqualTo(DataTypes.NUMERIC);
        assertThat(arraysPercentile.boundSignature().returnType()).isEqualTo(new ArrayType<>(DataTypes.NUMERIC));
    }

    @Test
    public void test_reduce_stage() throws Exception {
        PercentileNumericAggregation agg = singleArgPercentile;
        PercentileNumericAggregation.State state1 = agg.newState(RamAccounting.NO_ACCOUNTING, Version.CURRENT, memoryManager);
        PercentileNumericAggregation.State state2 = agg.newState(RamAccounting.NO_ACCOUNTING, Version.CURRENT, memoryManager);
        state1.setFractions(0.5);
        state2.setFractions(0.5);

        state1.update(new BigDecimal("1"));
        state1.update(new BigDecimal("10"));
        state2.update(new BigDecimal("5"));

        PercentileNumericAggregation.State reducedState = agg.reduce(RamAccounting.NO_ACCOUNTING, state1, state2);
        assertThat(reducedState.getSingleResult()).isEqualByComparingTo("5");
    }

    @Test
    public void test_accounts_memory() throws Exception {
        PercentileNumericAggregation agg = singleArgPercentile;
        RamAccounting ramAccounting = new PlainRamAccounting();
        PercentileNumericAggregation.State state = agg.newState(ramAccounting, Version.CURRENT, memoryManager);
        assertThat(ramAccounting.totalBytes()).isEqualTo(PercentileNumericAggregation.State.SHALLOW_SIZE);
        assertThat(state.maxRetainedItems()).isEqualTo(0);


        Object[][] rows = new Object[11][];
        long totalSizeOfItems = 0;

        for (int i = 0; i < rows.length; i++) {
            BigDecimal value = BigDecimal.valueOf(i);
            agg.iterate(ramAccounting, memoryManager, state, Literal.of(value), Literal.of(0.5));
            totalSizeOfItems += (RamUsageEstimator.NUM_BYTES_OBJECT_REF + DataTypes.NUMERIC.valueBytes(value));
        }


        int sizeOfFractions = Double.BYTES;
        assertThat(ramAccounting.totalBytes()).isEqualTo(PercentileNumericAggregation.State.SHALLOW_SIZE + sizeOfFractions + totalSizeOfItems);
        assertThat(state.maxRetainedItems()).isEqualTo(11);
        assertThat(state.getSingleResult()).isEqualByComparingTo("5");
    }
}
