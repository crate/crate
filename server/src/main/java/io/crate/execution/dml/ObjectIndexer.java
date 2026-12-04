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

package io.crate.execution.dml;

import static org.elasticsearch.cluster.metadata.Metadata.OID_UNASSIGNED;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.lucene.document.StoredField;
import org.elasticsearch.Version;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.jspecify.annotations.Nullable;

import io.crate.data.Input;
import io.crate.exceptions.ConversionException;
import io.crate.expression.reference.doc.lucene.SourceParser;
import io.crate.metadata.ColumnIdent;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationName;
import io.crate.metadata.RowGranularity;
import io.crate.sql.tree.ColumnPolicy;
import io.crate.types.ArrayType;
import io.crate.types.DataType;
import io.crate.types.ObjectType;
import io.crate.types.UndefinedType;

public class ObjectIndexer implements ValueIndexer<Map<String, Object>> {

    private final ColumnIdent column;
    private final Map<String, Child> children = new HashMap<>();
    private final Function<ColumnIdent, Reference> getRef;
    private final RelationName table;
    private final Reference ref;
    private final String unknownColumnPrefix;

    private record Child(Reference reference, ValueIndexer<Object> indexer) {
        ColumnIdent ident() {
            return reference.column();
        }
    }

    @SuppressWarnings("unchecked")
    public ObjectIndexer(RelationName table,
                         Reference ref,
                         Function<ColumnIdent, Reference> getRef) {
        this.table = table;
        this.ref = ref;
        this.getRef = getRef;
        this.unknownColumnPrefix = ref.oid() != OID_UNASSIGNED ? SourceParser.UNKNOWN_COLUMN_PREFIX : "";
        this.column = ref.column();
        ObjectType objectType = (ObjectType) ArrayType.unnest(ref.valueType());
        for (var entry : objectType.innerTypes().entrySet()) {
            String innerName = entry.getKey();
            DataType<?> value = entry.getValue();
            ColumnIdent child = column.getChild(innerName);
            Reference childRef = getRef.apply(child);
            if (childRef == null) {
                // Race, either column got deleted or stale DocTableInfo?
                // Treat it as dynamic column if a value for the nested column is found
                continue;
            }
            ValueIndexer<?> indexer
                = childRef.granularity() == RowGranularity.PARTITION ? null : value.valueIndexer(table, childRef, getRef);
            children.put(innerName, new Child(childRef, (ValueIndexer<Object>) indexer));
        }
    }

    @Override
    public void indexValue(Map<String, Object> value, IndexDocumentBuilder docBuilder) throws IOException {
        TranslogWriter translogWriter = docBuilder.translogWriter();
        translogWriter.startObject();
        for (var entry : children.entrySet()) {
            String innerName = entry.getKey();
            Child child = entry.getValue();
            if (value.containsKey(innerName) == false) {
                var synth = docBuilder.getSynthetic(child.ident());
                if (synth != null) {
                    // directly modify the map so that containing types will see the value
                    // if they need to write stored fields
                    value.put(innerName, synth.value());
                }
            }
            var innerValue = value.get(innerName);
            docBuilder.checkColumnConstraint(child.ident(), innerValue);
            if (innerValue == null) {
                continue;
            }
            var valueIndexer = child.indexer;
            // valueIndexer is null for partitioned columns
            if (valueIndexer != null) {
                innerValue = child.reference.valueType().sanitizeValue(innerValue);
                docBuilder.translogWriter().writeFieldName(child.reference.storageIdentLeafName());
                valueIndexer.indexValue(innerValue, docBuilder);
                value.put(innerName, innerValue);
            }
        }
        Map<String, Object> columnsToStore = new HashMap<>();
        for (var entry : value.entrySet()) {
            String k = entry.getKey();
            Object v = entry.getValue();
            try {
                if (docBuilder.getTableVersionCreated().onOrAfter(Version.V_6_6_0)) {
                    Child child = children.get(k);
                    if (child == null) {
                        String storageIdentFoUnknownCol = this.unknownColumnPrefix + k;
                        translogWriter.writeFieldName(storageIdentFoUnknownCol);
                        translogWriter.writeValue(v);
                        columnsToStore.put(storageIdentFoUnknownCol, v);
                    } else if (v == null) {
                        String childName = child.reference.storageIdentLeafName();
                        translogWriter.writeFieldName(childName);
                        translogWriter.writeValue(null);
                        columnsToStore.put(childName, null);
                    }
                } else {
                    if (children.containsKey(k) == false) {
                        translogWriter.writeFieldName(this.unknownColumnPrefix + k);
                        translogWriter.writeValue(v);
                        columnsToStore.put(k, v);
                    } else if (v == null) {
                        translogWriter.writeFieldName(k);
                        translogWriter.writeValue(null);
                        columnsToStore.put(k, null);
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        if (docBuilder.maybeAddStoredField()) {
            if (columnsToStore.isEmpty() == false) {
                // We have unknown or null values that can't be reconstructed from doc values
                // at read time, so we need to store them explicitly
                docBuilder.addField(new StoredField(
                    ref.storageIdentLeafName(),
                    toBytes(columnsToStore, docBuilder.getTableVersionCreated()).toBytesRef()
                ));
            } else if (value.isEmpty()) {
                // A completely empty object doesn't store anything in doc values, so we need to
                // store a marker here to reconstruct it at read time and distinguish it from a
                // null value
                docBuilder.addField(new StoredField(
                    ref.storageIdentLeafName(),
                    toBytes(value, docBuilder.getTableVersionCreated()).toBytesRef()
                ));
            }
        }
        translogWriter.endObject();
    }

    // All keys in 'v' must be in storage key format
    public static BytesReference toBytes(Map<String, Object> v, Version version) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setVersion(version);
            out.writeMap(v, StreamOutput::writeString, StreamOutput::writeGenericValue);
            return out.bytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void collectSchemaUpdates(@Nullable Map<String, Object> value,
                                     Consumer<? super Reference> onDynamicColumn,
                                     Synthetics synthetics) throws IOException {
        for (var entry : children.entrySet()) {
            String innerName = entry.getKey();
            Child child = entry.getValue();
            Object innerValue = null;
            if (value == null || value.containsKey(innerName) == false) {
                Input<Object> synthetic = synthetics.get(child.ident());
                if (synthetic != null) {
                    innerValue = synthetic.value();
                }
            } else {
                innerValue = value.get(innerName);
            }
            // valueIndexer is null for partitioned columns
            if (child.indexer != null) {
                var type = child.reference.valueType();
                try {
                    innerValue = type.sanitizeValue(innerValue);
                } catch (ConversionException e) {
                    throw e;
                } catch (ClassCastException | IllegalArgumentException e) {
                    throw new ConversionException(innerValue, type);
                }

                child.indexer.collectSchemaUpdates(
                    innerValue,
                    onDynamicColumn,
                    synthetics
                );
            }
        }
        if (value != null) {
            addNewColumns(value, onDynamicColumn, synthetics);
        }
    }

    @Override
    public void updateTargets(Function<ColumnIdent, Reference> getRef) {
        ColumnIdent objectColumn = ref.column();
        Reference updatedSelf = getRef.apply(objectColumn);
        ObjectType objectType = (ObjectType) ArrayType.unnest(updatedSelf.valueType());
        for (var entry : children.entrySet()) {
            Child child = entry.getValue();
            var newChildRef = getRef.apply(child.ident());
            if (Objects.equals(child.reference, newChildRef) == false) {
                @SuppressWarnings("unchecked")
                ValueIndexer<Object> indexer = newChildRef.granularity() == RowGranularity.PARTITION
                    ? null
                    : (ValueIndexer<Object>) newChildRef.valueType().valueIndexer(table, newChildRef, getRef);

                child = new Child(newChildRef, indexer);
                entry.setValue(child);
            }
            if (child.indexer != null) {
                child.indexer.updateTargets(getRef);
            }
        }
        for (String innerColumn : objectType.innerTypes().keySet()) {
            if (!children.containsKey(innerColumn)) {
                Reference childRef = getRef.apply(objectColumn.getChild(innerColumn));
                if (childRef == null) {
                    // Map element value with NULL values weren't added by addNewColumn() on < v6.2, resulting in an NPE.
                    // To avoid that, we skip missing columns here as well.
                    continue;
                }
                @SuppressWarnings("unchecked")
                ValueIndexer<Object> childIndexer = (ValueIndexer<Object>) childRef.valueType().valueIndexer(
                    table,
                    childRef,
                    getRef
                );
                children.put(innerColumn, new Child(childRef, childIndexer));
            }
        }
    }

    @Override
    public String storageIdentLeafName() {
        return ref.storageIdentLeafName();
    }

    @SuppressWarnings("unchecked")
    private void addNewColumns(Map<String, Object> value,
                               Consumer<? super Reference> onDynamicColumn,
                               Synthetics synthetics) throws IOException {
        ColumnPolicy columnPolicy = ref.valueType().columnPolicy();
        if (columnPolicy == ColumnPolicy.IGNORED) {
            return;
        }
        boolean isStrict = columnPolicy == ColumnPolicy.STRICT;
        int position = -1;
        for (var entry : value.entrySet()) {
            String innerName = entry.getKey();
            Object innerValue = entry.getValue();
            ObjectIndexer.Child child = children.get(innerName);
            if (child != null) {
                var childType = child.reference.valueType();
                // We allow overwriting undefined typed children with new typed ones
                if (!(childType instanceof UndefinedType)) {
                    continue;
                }
            }
            // Type guessing is only required if no child exists or is undefined.
            // On a nested list of map values with different map element types, guessing would raise an exception while
            // trying to guess a common array element type (map with same inner types) even that the related map/object
            // column policy is IGNORED.
            DataType<?> type = DynamicIndexer.guessType(innerValue);
            if (type instanceof UndefinedType && child != null) {
                assert child.reference.valueType() instanceof UndefinedType
                    : "Should only be reached if the existing child is undefined";
                // Child exists already with undefined type
                continue;
            }
            if (isStrict) {
                throw new IllegalArgumentException(String.format(
                    Locale.ENGLISH,
                    "Cannot add column `%s` to strict object `%s`",
                    innerName,
                    ref.column()
                ));
            }
            Reference newColumn = DynamicIndexer.buildReference(
                table,
                column.getChild(innerName),
                type,
                position,
                OID_UNASSIGNED
            );
            position--;
            onDynamicColumn.accept(newColumn);
            var valueIndexer = (ValueIndexer<Object>) type.valueIndexer(
                table,
                newColumn,
                getRef
            );
            innerValue = type.sanitizeValue(innerValue);
            valueIndexer.collectSchemaUpdates(
                innerValue,
                onDynamicColumn,
                synthetics
            );
        }
    }
}
