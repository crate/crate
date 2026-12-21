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

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import org.apache.datasketches.kll.KllItemsSketch;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.Version;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.jspecify.annotations.Nullable;

import io.crate.execution.engine.aggregation.AggregationFunction;
import io.crate.statistics.SketchStreamer;
import io.crate.types.ArrayType;
import io.crate.types.DataType;
import io.crate.types.DataTypes;
import io.crate.types.NumericType;
import io.crate.metadata.functions.BoundSignature;
import io.crate.metadata.functions.Signature;
import io.crate.Streamer;
import io.crate.data.Input;
import io.crate.data.breaker.RamAccounting;
import io.crate.memory.MemoryManager;

public class PercentileNumericAggregation extends AggregationFunction<PercentileNumericAggregation.State, Object> {

    private final Signature signature;
    private final BoundSignature boundSignature;
    private final NumericType valueType;

    PercentileNumericAggregation(Signature signature, BoundSignature boundSignature) {
        this.signature = signature;
        this.boundSignature = boundSignature;
        DataType<?> type = boundSignature.argTypes().get(0);

        // in `ProjectionBuilder#getAggregations()` a signature is built with argument of type: StateType
        // (when in AggregationMode: ITER_PARTIAL). In this case we need to extract and use the actual type
        // on which the PercentileNumericAggregation runs on
        if (type instanceof StateType st) {
            this.valueType = (NumericType) st.innerType;
        } else {
            this.valueType = (NumericType) type;
        }
    }

    @Override
    public Signature signature() {
        return signature;
    }

    @Override
    public BoundSignature boundSignature() {
        return boundSignature;
    }

    @Override
    public State newState(RamAccounting ramAccounting, Version minNodeInCluster, MemoryManager memoryManager) {
        ramAccounting.addBytes(State.SHALLOW_SIZE);
        return new State(KllItemsSketch.newHeapInstance(valueType, new SketchStreamer<>(valueType.streamer(), BigDecimal.class)));
    }

    @Override
    public State iterate(RamAccounting ramAccounting,
                                     MemoryManager memoryManager,
                                     State state,
                                     Input<?>... args) throws CircuitBreakingException {
        if (!state.isInitialized()) {
            Object fraction = args[1].value();
            state.setFractions(fraction);
            if (fraction instanceof List<?> fractionList) {
                ramAccounting.addBytes((long) fractionList.size() * Double.BYTES);
            } else {
                ramAccounting.addBytes(Double.BYTES);
            }
        }

        BigDecimal value = valueType.sanitizeValue(args[0].value());
        if (value != null) {
            state.update(value);
            int numRetained = state.sketch.getNumRetained();
            if (numRetained > state.maxRetainedItems) {
                long itemSize = RamUsageEstimator.NUM_BYTES_OBJECT_REF + valueType.valueBytes(value);
                // We track the largest number of items retained we have seen so far because the
                // underlying array that KllSketch stores items in is never shrunk.
                ramAccounting.addBytes((numRetained - state.maxRetainedItems) * itemSize);
                state.maxRetainedItems = numRetained;
            }

        }
        return state;
    }

    @Override
    public State reduce(RamAccounting ramAccounting, State state1, State state2) {
        State merged = state1.merge(state2);
        int numRetained = merged.sketch.getNumRetained();
        if (numRetained > merged.maxRetainedItems) {
            long itemSize = RamUsageEstimator.NUM_BYTES_OBJECT_REF + Math.max(
                // Negative numbers could use more memory than a positive number.
                // So we need to check the valueBytes of the smallest number incase it's
                // a large negative number
                valueType.valueBytes(merged.sketch.getMinItem()),
                valueType.valueBytes(merged.sketch.getMaxItem())
            );
            ramAccounting.addBytes((numRetained - merged.maxRetainedItems) * itemSize);
            merged.maxRetainedItems = numRetained;
        }
        return merged;
    }

    @Override
    public Object terminatePartial(RamAccounting ramAccounting, State state) {
        if (boundSignature.returnType() instanceof ArrayType) {
            return state.getArrayResults();
        }
        return state.getSingleResult();
    }

    @Override
    public StateType partialType() {
        return new StateType(valueType);
    }

    static final class State {
        static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(PercentileNumericAggregation.State.class);
        private double[] fractions = new double[0];
        private int maxRetainedItems = 0;

        private final KllItemsSketch<BigDecimal> sketch;

        State(KllItemsSketch<BigDecimal> sketch) {
            this.sketch = sketch;
        }

        State(StreamInput in, NumericType innerType) throws IOException {
            this.fractions = in.readDoubleArray();
            SketchStreamer<BigDecimal> streamer = new SketchStreamer<>(innerType.streamer(), BigDecimal.class);
            this.sketch = KllItemsSketch.heapify(MemorySegment.ofArray(in.readByteArray()), innerType, streamer);
        }

        public void writeTo(StreamOutput out) throws IOException {
            out.writeDoubleArray(fractions);
            out.writeByteArray(sketch.toByteArray());
        }

        public void update(BigDecimal value) {
            sketch.update(value);
        }

        public State merge(State other) {
            if (sketch.isEmpty()) {
                return other;
            }
            if (!other.sketch.isEmpty()) {
                sketch.merge(other.sketch);
            }
            return this;
        }

        @Nullable
        public List<BigDecimal> getArrayResults() {
            if (sketch.isEmpty()) {
                return null;
            }
            List<BigDecimal> result = new ArrayList<>(fractions.length);
            for (int i = 0; i < fractions.length; i++) {
                result.add(sketch.getQuantile(fractions[i]));
            }
            return result;
        }

        @Nullable
        public BigDecimal getSingleResult() {
            if (sketch.isEmpty()) {
                return null;
            }
            return sketch.getQuantile(fractions[0]);
        }

        private static double toFraction(Object value) {
            double f = DataTypes.DOUBLE.sanitizeValue(value);
            if (f < 0 || f > 1 || Double.isNaN(f)) {
                throw new IllegalArgumentException("Fraction must be between 0 and 1, got: " + f);
            }
            return f;
        }

        void setFractions(Object fraction) {
            if (fraction == null) {
                throw new IllegalArgumentException("Fraction is required for percentile");
            }
            if (fraction instanceof List<?> fractionList) {
                setFractions(fractionList);
            } else {
                this.fractions = new double[]{toFraction(fraction)};
            }
        }

        void setFractions(List<?> fractionList) {
            if (fractionList.isEmpty() || fractionList.contains(null)) {
                throw new IllegalArgumentException("Fraction is required for percentile");
            }
            double[] fractions = new double[fractionList.size()];
            for (int i = 0; i < fractionList.size(); i++) {
                fractions[i] = toFraction(fractionList.get(i));
            }
            this.fractions = fractions;
        }

        boolean isInitialized() {
            return fractions.length > 0;
        }

        int maxRetainedItems() {
            return maxRetainedItems;
        }

    }

    static final class StateType extends DataType<State> implements Streamer<State> {
        public static final int ID = 122;
        private final NumericType innerType;

        public StateType(NumericType innerType) {
            this.innerType = innerType;
        }

        public StateType(StreamInput streamInput) throws IOException {
            this.innerType = (NumericType) DataTypes.fromStream(streamInput);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            DataTypes.toStream(innerType, out);
        }

        @Override
        public int id() {
            return ID;
        }

        @Override
        public Precedence precedence() {
            return Precedence.CUSTOM;
        }

        @Override
        public String getName() {
            return "percentile_numeric_state";
        }

        @Override
        public Streamer<State> streamer() {
            return this;
        }

        @Override
        public State sanitizeValue(Object value) {
            return (State) value;
        }

        @Override
        public void writeValueTo(StreamOutput out, State state) throws IOException {
            state.writeTo(out);
        }

        @Override
        public State readValueFrom(StreamInput in) throws IOException {
            return new State(in, innerType);
        }

        @Override
        public long valueBytes(State value) {
            throw new UnsupportedOperationException("valueSize is not implemented for PercentileNumericAggregation.StateType");
        }

        @Override
        public int compare(State s1, State s2) {
            return 0;
        }
    }
}
