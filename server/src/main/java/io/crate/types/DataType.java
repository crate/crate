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

import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.jspecify.annotations.Nullable;

import io.crate.Streamer;
import io.crate.exceptions.ConversionException;
import io.crate.execution.dml.ValueIndexer;
import io.crate.metadata.ColumnIdent;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationLookup;
import io.crate.metadata.RelationName;
import io.crate.metadata.settings.SessionSettings;
import io.crate.sql.tree.ColumnDefinition;
import io.crate.sql.tree.ColumnPolicy;
import io.crate.sql.tree.ColumnType;
import io.crate.sql.tree.Expression;
import io.crate.statistics.ColumnStatsSupport;

/// Represents a type supported in CrateDB, either in-memory only or also for persistence (via [#storageSupport()]
///
/// A full data type implementation needs an implementation of this class and some extensions in:
/// - [io.crate.types.DataTypes]
/// - [io.crate.expression.symbol.LiteralValueFormatter] if the DataType uses a new value type
/// - [io.crate.protocols.postgres.types.PGTypes] and a [io.crate.protocols.types.PGType] implementation if necessary
/// - [io.crate.server.xcontent.ServerXContentExtension] for outgoing HTTP streaming
/// - [io.crate.execution.engine.sort.LuceneSort] if [#sortSupport()] returns [Sort#SORT_FIELD] and [io.crate.expression.reference.doc.lucene.NullSentinelValues]
/// - `DataTypeTesting.getDataGenerator`
/// - A test case extending `DataTypeTestCase`
/// - `SQLTransportExecutor` - `toJdbcCompatObject` and `executeAndConvertResult`
public abstract class DataType<T> implements Comparable<DataType<?>>, Writeable, Comparator<T>, Accountable {

    /**
     * Type precedence ids which help to decide when a type can be cast
     * into another type without losing information (upcasting).
     * <p>
     * Lower ordinal => Lower precedence
     * Higher ordinal => Higher precedence
     * <p>
     * Precedence list inspired by
     * <a href="https://docs.microsoft.com/en-us/sql/t-sql/data-types/data-type-precedence-transact-sql">Data type precedence (Transact-SQL)</a>.
     *
     */
    public enum Precedence {
        NOT_SUPPORTED,
        UNDEFINED,
        STRING,
        CHARACTER,
        BOOLEAN,
        BYTE,
        SHORT,
        TIMETZ,
        INTEGER,
        REGTYPE,
        REGPROC,
        REGCLASS,
        INTERVAL,
        DATE,
        TIMESTAMP_WITH_TIME_ZONE,
        TIMESTAMP,
        UUID,
        LONG,
        IP,
        FLOAT,
        DOUBLE,
        NUMERIC,
        ARRAY,
        TABLE,
        GEO_POINT,
        OBJECT,
        UNCHECKED_OBJECT,
        GEO_SHAPE,
        CUSTOM,
    }

    /// Indicates if/how ORDER BY is supported/implemented
    public enum Sort {
        /// No ORDER BY support
        NONE,

        /// Supported using [DataType#compare(Object, Object)]
        COMPARATOR,

        /// Supported using Lucene sort-fields
        /// This requires specific implementation in [io.crate.execution.engine.sort.LuceneSort];
        ///
        /// Must also support [DataType#compare(Object, Object)] to handle cases like
        /// ORDER BY on unnest([...])
        SORT_FIELD,
    }

    public abstract int id();

    /**
     * Returns the precedence of the type which determines whether the
     * type should be preferred (higher precedence) or converted (lower
     * precedence) during type conversions.
     */
    protected abstract Precedence precedence();

    public abstract String getName();

    public abstract Streamer<T> streamer();

    /**
     * Converts the {@code value} argument to the the value of the current
     * data type. The conversion succeeds only if the {@code value} to the
     * desired data type, otherwise {@link ClassCastException} is thrown.
     * <p>
     * Should be used only in the cast functions, but there are exceptions.
     *
     * @param value The value to cast to the target {@link DataType}.
     * @return The value casted the target {@link DataType}.
     * @throws ClassCastException       if the conversion between data types is not supported.
     * @throws IllegalArgumentException if the conversion is supported but the converted value
     *                                  violates pre-conditions of the target type.
     */
    public T implicitCast(Object value) throws IllegalArgumentException, ClassCastException {
        throw new UnsupportedOperationException("The cast operation for type `" + getName() + "` is not supported.");
    }

    /**
     * Must be used only in the cast functions. The explicit cast
     * falls back to the implicit cast if it is not overwritten by
     * a data type subclass.
     *
     * @param value The value to cast to the target {@link DataType}.
     * @param sessionSettings
     * @param relationLookup
     * @return The value casted the target {@link DataType}.
     */
    public T explicitCast(Object value, SessionSettings sessionSettings, RelationLookup relationLookup) throws IllegalArgumentException, ClassCastException {
        return implicitCast(value);
    }

    /**
     * Processes the value to honor SQL semantics of the type.
     * For example a String may get trimmed to the string's length.
     *
     * @param value The value of the {@link DataType<T>}.
     * @return The processed value
     */
    public T valueForInsert(T value) {
        return value;
    }

    /**
     * Fixes the {@link DataType} of the input {@code value} when its type is
     * slightly different the target {@link DataType}.
     * <p>
     * For example, to fix a type read from source  where `integer` might have
     * been stored as `bigint`. This is mostly in case for the reference
     * resolvers and column expression implementations.
     *
     * @param value The value to sanitize to the target {@link DataType}.
     * @return The value of {@link DataType}.
     * @see DataType#implicitCast(Object)
     */
    public abstract T sanitizeValue(Object value);

    /**
     * Sanitizes the value lenient, handle any exception thrown by {@link DataType#sanitizeValue(Object)}
     * and return NULL instead.
     * <p>
     * On some mapping changes, e.g. adding a new column with a concrete child type to an ignored object, the
     * replica translog or existing shards may contain entries with values that cannot be sanitized to the current
     * mapping. In this case, document processing should not fail due to a single corrupt value.
     *
     * @param value The value to sanitize to the target {@link DataType}.
     * @return The value of {@link DataType} or NULL in case of a sanitization error.
     * @see DataType#sanitizeValue(Object)
     */
    @Nullable
    public T sanitizeValueLenient(Object value) {
        try {
            return sanitizeValue(value);
        } catch (Exception e) {
            return null;
        }
    }

    public TypeSignature getTypeSignature() {
        return new TypeSignature(getName());
    }

    public List<DataType<?>> getTypeParameters() {
        return Collections.emptyList();
    }

    /**
     * Returns true if this DataType precedes the supplied DataType.
     * @param that The other type to compare against.
     * @return True if the current type precedes, false otherwise.
     */
    public boolean precedes(DataType<?> that) {
        int thisOrdinal = this.precedence().ordinal();
        int thatOrdinal = that.precedence().ordinal();
        if (thisOrdinal == thatOrdinal) {
            Integer thisPrecision = this.numericPrecision();
            Integer thatPrecision = that.numericPrecision();
            if (thisPrecision == null && thatPrecision == null) {
                Integer thisLength = this.characterMaximumLength();
                Integer thatLength = that.characterMaximumLength();
                if (thisLength == null) {
                    return true;
                }
                if (thatLength == null) {
                    return false;
                }
                return thisLength > thatLength;
            }
            if (thisPrecision == null) {
                return true;
            }
            if (thatPrecision == null) {
                return false;
            }
            return thisPrecision > thatPrecision;
        }
        return thisOrdinal > thatOrdinal;
    }

    /**
     * check whether a value of this type is convertible to <code>other</code>
     *
     * @param other the DataType to check conversion to
     * @return true or false
     */
    public boolean isConvertableTo(DataType<?> other, boolean explicitCast) {
        if (this.equals(other)) {
            return true;
        }
        Set<Integer> possibleConversions = DataTypes.ALLOWED_CONVERSIONS.get(id());
        //noinspection SimplifiableIfStatement
        if (possibleConversions == null) {
            return false;
        }
        return possibleConversions.contains(other.id());
    }

    DataType<?> merge(DataType<?> other, ColumnPolicy columnPolicy) {
        assert this.id() == other.id() || this.precedes(other) : "'this' precedes 'other' or they must be the same type";
        if (other.isConvertableTo(this, false)) {
            return this;
        }
        throw new ConversionException(other, this);
    }

    @Override
    public int hashCode() {
        return id();
    }

    public boolean valueEq(T val1, T val2) {
        return compare(val1, val2) == 0;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof DataType<?> that)) return false;

        return (id() == that.id());
    }

    /// A more lenient variant of [#equals(Object)] specifically to check if a type
    /// matches that of a function signature. Functions are registered to canonical
    /// types (`text` instead of `varchar(n)` or `numeric` instead of
    /// `numeric(x, y)`)
    public boolean equalsSignature(DataType<?> other) {
        return equals(other);
    }

    @Override
    public int compareTo(DataType<?> o) {
        return Integer.compare(id(), o.id());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
    }

    @Override
    public String toString() {
        return getName();
    }


    /**
     * Returns {@link StorageSupport} if the type can be used in DDL statements and data can be persisted to disk. Absent if storage is unsupported.
     **/
    @Nullable
    public StorageSupport<? super T> storageSupport() {
        return null;
    }

    public Sort sortSupport() {
        return Sort.SORT_FIELD;
    }

    /// Returns the {@link ClusteredByValue} used to compute the routing value if the type is used as
    /// `CLUSTERED BY` column.
    ///
    /// @throws UnsupportedOperationException if the type cannot produce a stable routing value,
    ///                                       see {@link ClusteredByValue#unsupported(DataType, String)}.
    public ClusteredByValue clusteredByValue() {
        return ClusteredByValue.TO_STRING;
    }

    /**
     * Like {@link #storageSupport()} but throws an exception if the type doesn't support storage
     */
    public final StorageSupport<? super T> storageSupportSafe() {
        StorageSupport<? super T> storageSupport = storageSupport();
        if (storageSupport == null) {
            throw new UnsupportedOperationException(
                "Type `" + getName() + "` does not support storage");
        }
        return storageSupport;
    }

    /**
     * Returns a ValueIndexer for this type
     */
    public final ValueIndexer<? super T> valueIndexer(RelationName table,
                                                      Reference ref,
                                                      Function<ColumnIdent, Reference> getRef) {
        StorageSupport<? super T> storageSupport = storageSupportSafe();
        return storageSupport.valueIndexer(table, ref, getRef);
    }


    public ColumnType<Expression> toColumnType(@Nullable Supplier<List<ColumnDefinition<Expression>>> convertChildColumn) {
        assert getTypeParameters().isEmpty()
            : "If the type parameters aren't empty, `" + getClass().getSimpleName() + "` must override `toColumnType`";
        return new ColumnType<>(getName());
    }

    public Integer characterMaximumLength() {
        return null;
    }

    @Nullable
    public Integer numericPrecision() {
        return null;
    }

    /**
     * Return the number of bytes used to represent the value
     */
    public abstract long valueBytes(@Nullable T value);

    @Override
    public long ramBytesUsed() {
        // Most DataType's are singleton instances
        return 0L;
    }

    /**
     * Adds type specific information to the provided mapping.
     * The mapping is for the cluster state's {@link IndexMetadata}
     */
    public void addMappingOptions(Map<String, Object> mapping) {
    }

    public ColumnStatsSupport<T> columnStatsSupport() {
        throw new UnsupportedOperationException("Datatype " + this + " does not support column stats");
    }

    public ColumnPolicy columnPolicy() {
        return ColumnPolicy.STRICT;
    }

    public DataType<T> withColumnPolicy(ColumnPolicy columnPolicy) {
        return this;
    }
}
