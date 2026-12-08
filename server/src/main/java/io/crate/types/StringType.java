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

import static io.crate.common.StringUtils.isBlank;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.xcontent.XContentParser;
import org.elasticsearch.common.xcontent.json.JsonXContent;
import org.jspecify.annotations.Nullable;

import io.crate.Streamer;
import io.crate.common.collections.Lists;
import io.crate.common.unit.TimeValue;
import io.crate.execution.dml.FulltextIndexer;
import io.crate.execution.dml.StringIndexer;
import io.crate.execution.dml.ValueIndexer;
import io.crate.expression.reference.doc.lucene.LuceneCollectorExpression;
import io.crate.expression.reference.doc.lucene.StringColumnReference;
import io.crate.metadata.ColumnIdent;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationLookup;
import io.crate.metadata.RelationName;
import io.crate.metadata.settings.SessionSettings;
import io.crate.sql.tree.BitString;
import io.crate.sql.tree.ColumnDefinition;
import io.crate.sql.tree.ColumnType;
import io.crate.sql.tree.Expression;
import io.crate.statistics.ColumnStatsSupport;

public class StringType extends DataType<String> implements Streamer<String> {

    public static final int ID = 4;
    public static final String NAME = "text";
    public static final StringType INSTANCE = new StringType();
    public static final String T = "t";
    public static final String F = "f";

    /**
        * The default position_increment_gap is set to 100 so that phrase
        * queries of reasonably high slop will not match across field values.
        */
    public static final int POSITION_INCREMENT_GAP = 100;

    /**
     * We cannot use {@code EqQuery<String>} because it's also used in OptimizeQueryForSearchAfter
     * where the value is {@link BytesRef} and not {@link String}.
     */
    protected static final class StringEqQuery implements EqQuery<Object> {

        private final UnaryOperator<Object> preProcess;

        StringEqQuery(UnaryOperator<Object> preprocess) {
            this.preProcess = preprocess;
        }

        @Override
        public Query termQuery(String field, Object value, boolean hasDocValues, boolean isIndexed) {
            if (isIndexed) {
                return new TermQuery(new Term(field, BytesRefs.toBytesRef(preProcess.apply(value))));
            }
            if (hasDocValues) {
                return SortedSetDocValuesField.newSlowExactQuery(
                    field, BytesRefs.toBytesRef(preProcess.apply(value)));
            }
            return null;
        }

        @Override
        public Query rangeQuery(String field,
                                Object lowerTerm,
                                Object upperTerm,
                                boolean includeLower,
                                boolean includeUpper,
                                boolean hasDocValues,
                                boolean isIndexed) {
            if (isIndexed) {
                return new TermRangeQuery(
                    field,
                    BytesRefs.toBytesRef(preProcess.apply(lowerTerm)),
                    BytesRefs.toBytesRef(preProcess.apply(upperTerm)),
                    includeLower,
                    includeUpper
                );
            }
            if (hasDocValues) {
                return SortedSetDocValuesField.newSlowRangeQuery(
                    field,
                    BytesRefs.toBytesRef(preProcess.apply(lowerTerm)),
                    BytesRefs.toBytesRef(preProcess.apply(upperTerm)),
                    includeLower,
                    includeUpper
                );
            }
            return null;
        }

        @Override
        public Query termsQuery(String field, List<Object> nonNullValues, boolean hasDocValues, boolean isIndexed) {
            if (isIndexed) {
                return new TermInSetQuery(field, nonNullValues.stream().map(
                    c -> BytesRefs.toBytesRef(preProcess.apply(c))).toList());
            }
            if (hasDocValues) {
                return SortedSetDocValuesField.newSlowSetQuery(
                    field, Lists.map(nonNullValues, c -> BytesRefs.toBytesRef(preProcess.apply(c))));
            }
            return null;
        }
    }

    private static final StorageSupport<Object> STORAGE = new StorageSupport<>(
        true,
        true,
        new StringEqQuery(UnaryOperator.identity())) {

            @Override
            @SuppressWarnings({"unchecked", "rawtypes"})
            public ValueIndexer<Object> valueIndexer(RelationName table,
                                                     Reference ref,
                                                     Function<ColumnIdent, Reference> getRef) {
                return switch (ref.indexType()) {
                    case FULLTEXT -> (ValueIndexer) new FulltextIndexer(ref);
                    case NONE, PLAIN -> (ValueIndexer) new StringIndexer(ref);
                };
            }

            @SuppressWarnings({"unchecked", "rawtypes"})
            public LuceneCollectorExpression<Object> getLuceneExpression(Reference ref,
                                                                         Predicate<Reference> isParentIgnored) {
                return (LuceneCollectorExpression) new StringColumnReference(ref.storageIdent());
            }

            public Object decode(DataType<Object> type, XContentParser parser) throws IOException {
                return parser.text();
            }
    };

    protected final int lengthLimit;

    public static StringType of(List<Integer> parameters) {
        if (parameters.size() != 1) {
            throw new IllegalArgumentException(
                "The text type can only have a single parameter value, received: " +
                parameters.size()
            );
        }
        return StringType.of(parameters.get(0));
    }

    public static StringType of(int lengthLimit) {
        if (lengthLimit <= 0) {
            throw new IllegalArgumentException(
                "The text type length must be at least 1, received: " + lengthLimit);
        }
        return new StringType(lengthLimit);
    }

    protected StringType(int lengthLimit) {
        this.lengthLimit = lengthLimit;
    }

    public StringType(StreamInput in) throws IOException {
        lengthLimit = in.readInt();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeInt(lengthLimit);
    }

    protected StringType() {
        this(Integer.MAX_VALUE);
    }

    @Override
    public int id() {
        return ID;
    }

    @Override
    public Precedence precedence() {
        return Precedence.STRING;
    }

    @Override
    public String getName() {
        return NAME;
    }

    public int lengthLimit() {
        return lengthLimit;
    }

    public boolean unbound() {
        return lengthLimit == Integer.MAX_VALUE;
    }

    @Override
    public TypeSignature getTypeSignature() {
        if (unbound()) {
            return TypeSignature.TEXT_UNBOUND;
        } else {
            return new TypeSignature(
                getName(),
                List.of(TypeSignature.of(lengthLimit())));
        }
    }

    @Override
    public List<DataType<?>> getTypeParameters() {
        if (unbound()) {
            return List.of();
        } else {
            return List.of(DataTypes.INTEGER);
        }
    }

    @Override
    public Streamer<String> streamer() {
        return this;
    }

    @Override
    public String implicitCast(Object value) throws IllegalArgumentException, ClassCastException {
        return cast(value);
    }

    protected String cast(Object value) throws IllegalArgumentException, ClassCastException {
        if (value == null) {
            return null;
        } else if (value instanceof String str) {
            return str;
        } else if (value instanceof BytesRef bytesRef) {
            return bytesRef.utf8ToString();
        } else if (value instanceof Boolean) {
            return (boolean) value ? T : F;
        } else if (value instanceof Map) {
            try {
                //noinspection unchecked
                return Strings.toString(JsonXContent.builder().map((Map<String, ?>) value));
            } catch (IOException e) {
                throw new IllegalArgumentException("Cannot cast `" + value + "` to type " + getName().toUpperCase(Locale.ENGLISH), e);
            }
        } else if (value instanceof Collection) {
            throw new IllegalArgumentException(
                String.format(Locale.ENGLISH, "Cannot cast %s to type %s", value, getName().toUpperCase(Locale.ENGLISH)));
        } else if (value.getClass().isArray()) {
            throw new IllegalArgumentException(
                String.format(Locale.ENGLISH, "Cannot cast %s to type %s",
                    Arrays.toString((Object[]) value),
                    getName().toUpperCase(Locale.ENGLISH)
                )
            );
        } else if (value instanceof TimeValue timeValue) {
            return timeValue.getStringRep();
        } else if (value instanceof Regproc regproc) {
            return regproc.name();
        } else if (value instanceof Regclass regclass) {
            return regclass.name();
        } else if (value instanceof Regtype regtype) {
            return regtype.name();
        } else if (value instanceof BitString bitString) {
            return bitString.asPrefixedBitString();
        } else {
            return value.toString();
        }
    }

    @Override
    public String explicitCast(Object value, SessionSettings sessionSettings, RelationLookup relationLookup) throws IllegalArgumentException, ClassCastException {
        if (value == null) {
            return null;
        }
        var string = cast(value);
        if (unbound() || string.length() <= lengthLimit()) {
            return string;
        } else {
            return string.substring(0, lengthLimit());
        }
    }

    @Override
    public String valueForInsert(String value) {
        if (value == null) {
            return null;
        }
        if (unbound() || value.length() <= lengthLimit) {
            return value;
        } else {
            if (isBlank(value, lengthLimit, value.length())) {
                return value.substring(0, lengthLimit);
            } else {
                if (value.length() > 20) {
                    value = value.substring(0, 20) + "...";
                }
                throw new IllegalArgumentException(
                    "'" + value + "' is too long for the text type of length: " + lengthLimit);
            }
        }
    }

    @Override
    public String sanitizeValue(Object value) {
        if (value == null) {
            return null;
        } else if (value instanceof BytesRef bytesRef) {
            return bytesRef.utf8ToString();
        } else {
            return (String) value;
        }
    }

    @Override
    public boolean isConvertableTo(DataType<?> other, boolean explicitCast) {
        if (explicitCast) {
            if (other instanceof ArrayType<?> arrayType) {
                int innerTypeId = arrayType.innerType().id();
                return switch (innerTypeId) {
                    case ID -> true;
                    case JsonType.ID -> true;
                    case ObjectType.ID -> true;
                    default -> super.isConvertableTo(other, explicitCast);
                };
            } else if (other.id() == IntervalType.ID) {
                return true;
            }
        }
        return super.isConvertableTo(other, explicitCast);
    }

    @Override
    public boolean valueEq(String val1, String val2) {
        return val1.equals(val2);
    }

    @Override
    public int compare(String val1, String val2) {
        return compareCodePointOrder(val1, val2);
    }

    private static int compareCodePointOrder(String left, String right) {
        int leftIdx = 0;
        int rightIdx = 0;
        while (leftIdx < left.length() && rightIdx < right.length()) {
            int leftCodePoint = left.codePointAt(leftIdx);
            int rightCodePoint = right.codePointAt(rightIdx);
            if (leftCodePoint != rightCodePoint) {
                return Integer.compare(leftCodePoint, rightCodePoint);
            }
            leftIdx += Character.charCount(leftCodePoint);
            rightIdx += Character.charCount(rightCodePoint);
        }
        return Integer.compare(left.length() - leftIdx, right.length() - rightIdx);
    }

    @Override
    public String readValueFrom(StreamInput in) throws IOException {
        return in.readOptionalString();
    }

    @Override
    public void writeValueTo(StreamOutput out, String v) throws IOException {
        out.writeOptionalString(v);
    }


    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        StringType that = (StringType) o;
        return lengthLimit() == that.lengthLimit();
    }

    @Override
    public boolean equalsSignature(DataType<?> other) {
        return id() == other.id();
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), lengthLimit());
    }

    @Override
    public ColumnType<Expression> toColumnType(@Nullable Supplier<List<ColumnDefinition<Expression>>> convertChildColumn) {
        if (unbound()) {
            return new ColumnType<>(getName());
        } else {
            return new ColumnType<>("varchar", List.of(lengthLimit));
        }
    }

    @Override
    public StorageSupport<Object> storageSupport() {
        return STORAGE;
    }

    @Override
    public Integer characterMaximumLength() {
        if (unbound()) {
            return null;
        } else {
            return lengthLimit();
        }
    }

    @Override
    public String toString() {
        if (unbound()) {
            return super.toString();
        }
        return "text(" + lengthLimit + ")";
    }

    @Override
    public long valueBytes(String value) {
        return RamUsageEstimator.sizeOf(value);
    }

    @Override
    public void addMappingOptions(Map<String, Object> mapping) {
        if (!unbound()) {
            mapping.put("length_limit", lengthLimit);
        }
    }

    @Override
    public ColumnStatsSupport<String> columnStatsSupport() {
        return ColumnStatsSupport.singleValued(String.class, StringType.this);
    }
}
