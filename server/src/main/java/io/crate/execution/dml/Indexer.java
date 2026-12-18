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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.elasticsearch.Version;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.jspecify.annotations.Nullable;

import io.crate.analyze.SymbolEvaluator;
import io.crate.collections.Maps;
import io.crate.common.annotations.VisibleForTesting;
import io.crate.common.collections.Lists;
import io.crate.data.Input;
import io.crate.data.Row;
import io.crate.execution.dml.ValueIndexer.Synthetics;
import io.crate.execution.engine.collect.CollectExpression;
import io.crate.execution.engine.collect.NestableCollectExpression;
import io.crate.expression.InputFactory;
import io.crate.expression.InputFactory.Context;
import io.crate.expression.reference.Doc;
import io.crate.expression.reference.ReferenceResolver;
import io.crate.expression.symbol.DynamicReference;
import io.crate.expression.symbol.Symbol;
import io.crate.expression.symbol.Symbols;
import io.crate.metadata.ColumnIdent;
import io.crate.metadata.DocTableInfo;
import io.crate.metadata.GeneratedReference;
import io.crate.metadata.IndexReference;
import io.crate.metadata.IndexType;
import io.crate.metadata.NodeContext;
import io.crate.metadata.Reference;
import io.crate.metadata.RowGranularity;
import io.crate.metadata.TransactionContext;
import io.crate.metadata.doc.SysColumns;
import io.crate.planner.operators.SubQueryResults;
import io.crate.sql.tree.CheckConstraint;
import io.crate.sql.tree.ColumnPolicy;
import io.crate.types.ArrayType;
import io.crate.types.DataType;
import io.crate.types.DataTypes;
import io.crate.types.ObjectType;

/**
 * <p>
 *  Component to create a {@link ParsedDocument} from a {@link IndexItem}
 * </p>
 *
 * <p>Takes care of:</p>
 * <ul>
 *  <li>Validation of constraints (NOT NULL, CHECK)</li>
 *  <li>Adds DEFAULT values for _missing_ columns</li>
 *  <li>Adds GENERATED values</li>
 *  <li>Source generation</li>
 *  <li>Lucene {@link Document} and index field creation</li>
 * </ul>
 * <p>
 * This process is split into multiple steps:
 * <ol>
 * <li>Look for unknown columns via {@link #collectSchemaUpdates(IndexItem)}</li>
 * <li>Update cluster state with new columns (The user of the Indexer is
 * responsible for this)</li>
 * <li>Update reference information based on cluster state update</li>
 * <li>Create {@link ParsedDocument} via {@link #index(IndexItem)}</li>
 * </ol>
 *
 * Schema update and creation of ParsedDocument is split into two steps to be
 * able to use information from the persisted {@link Reference} from the cluster
 * state. (Mostly for the OID information)
 **/
public class Indexer {

    private final List<ValueIndexer<?>> valueIndexers;
    /**
     * target columns for INSERT and target columns for UPDATE converted to INSERT
     */
    private final List<Reference> columns;
    private final Map<ColumnIdent, Synthetic> synthetics;
    private final List<CollectExpression<IndexItem, Object>> expressions;
    private final Map<ColumnIdent, ColumnConstraint> columnConstraints = new HashMap<>();
    private final List<TableConstraint> tableConstraints;
    private final List<IndexColumn<Input<?>>> indexColumns;
    private final List<Input<?>> returnValueInputs;
    private final List<Synthetic> undeterministic = new ArrayList<>();
    private final Function<ColumnIdent, Reference> getRef;
    private final Version tableVersionCreated;
    @Nullable
    private final UpdateToInsert updateToInsert;
    private final Indexer onConflictIndexer;

    /// Indexing order for the columns;
    /// Starts out as [rootColumns][DocTableInfo#rootColumns()] but is updated
    /// after dynamic column additions;
    private List<Reference> indexOrder;


    public record IndexColumn<I>(Reference reference, List<? extends I> inputs) {
    }

    static class RefResolver implements ReferenceResolver<CollectExpression<IndexItem, Object>> {

        private final List<String> partitionValues;
        private final List<Reference> targetColumns;
        private final DocTableInfo table;
        private final SymbolEvaluator symbolEval;
        private final InputFactory inputFactory;
        private final TransactionContext txnCtx;
        private final Function<ColumnIdent, Synthetic> getSynthetic;

        private RefResolver(InputFactory inputFactory,
                            SymbolEvaluator symbolEval,
                            TransactionContext txnCtx,
                            List<String> partitionValues,
                            List<Reference> targetColumns,
                            DocTableInfo table) {
            this(inputFactory, symbolEval, txnCtx, partitionValues, targetColumns, table, _ -> null);
        }

        private RefResolver(InputFactory inputFactory,
                            SymbolEvaluator symbolEval,
                            TransactionContext txnCtx,
                            List<String> partitionValues,
                            List<Reference> targetColumns,
                            DocTableInfo table,
                            Function<ColumnIdent, Synthetic> getSynthetic) {
            this.inputFactory = inputFactory;
            this.symbolEval = symbolEval;
            this.txnCtx = txnCtx;
            this.partitionValues = partitionValues;
            this.targetColumns = targetColumns;
            this.table = table;
            this.getSynthetic = getSynthetic;
        }

        @Override
        public CollectExpression<IndexItem, Object> getImplementation(Reference ref) {

            // Here be dragons: A reference can refer to:
            //
            //  - To seqNo or primaryTerm of the IndexItem
            //
            //  - To a primary key that was already generated when resolving the routing.
            //    It must be part of `pkValues()` of the IndexItem
            //
            //  - value in the IndexItem insertValues.
            //    Example `INSERT INTO (x, y) VALUES (1, 2)
            //                          │             ▲
            //                          └─────────────┘
            //
            //  - Can be used in PARITITONED BY, in which case it's part of the partition name
            //
            //  - Can be missing from targetColumns / insertValues but have a DEFAULT clause
            //
            //  - Can be a child column, where the root is part of the targetColumns / insertValues

            ColumnIdent column = ref.column();
            if (column.equals(SysColumns.ID.COLUMN)) {
                return NestableCollectExpression.forFunction(IndexItem::id);
            } else if (column.equals(SysColumns.SEQ_NO)) {
                return NestableCollectExpression.forFunction(IndexItem::seqNo);
            } else if (column.equals(SysColumns.PRIMARY_TERM)) {
                return NestableCollectExpression.forFunction(IndexItem::primaryTerm);
            }
            int pkIndex = table.primaryKey().indexOf(column);
            if (pkIndex > -1) {
                return NestableCollectExpression.forFunction(item -> {
                    // create table t (a int generated always as c+1, b int, c int primary key);
                    // insert into t(c) values (0);
                    // update t set b=-1;
                    // when replicating the UPDATE query, 'a' needs to resolve 'c' which is PK and is not available in
                    // item.pkValues(), fall back to search targetColumns.
                    if (pkIndex < item.pkValues().size()) {
                        return ref.valueType().implicitCast(item.pkValues().get(pkIndex));
                    } else {
                        return item.insertValues()[targetColumns.indexOf(ref)];
                    }
                });
            }
            int index = targetColumns.indexOf(ref);
            if (index > -1) {
                return NestableCollectExpression.forFunction(item -> item.insertValues()[index]);
            }
            if (ref.granularity() == RowGranularity.PARTITION) {
                int pIndex = table.partitionedByColumns().indexOf(ref);
                if (pIndex > -1) {
                    String val = partitionValues.get(pIndex);
                    return NestableCollectExpression.constant(ref.valueType().implicitCast(val));
                } else {
                    return NestableCollectExpression.constant(null);
                }
            }
            if (column.isRoot()) {
                Symbol defaultExpression = ref.defaultExpression();
                if (defaultExpression == null) {
                    if (ref instanceof GeneratedReference generated) {
                        return fromGenerated(generated);
                    }
                    return NestableCollectExpression.constant(null);
                }
                return NestableCollectExpression.constant(
                    defaultExpression.accept(symbolEval, Row.EMPTY).value()
                );
            }
            // column is a sub-column of an OBJECT or ARRAY(OBJECT) column.
            ColumnIdent root = column.getRoot();
            int rootIdx = -1;
            for (int i = 0; i < targetColumns.size(); i++) {
                if (targetColumns.get(i).column().equals(root)) {
                    rootIdx = i;
                    break;
                }
            }
            final int rootIndex = rootIdx;
            if (rootIndex == -1) {
                return NestableCollectExpression.constant(null);
            }
            CollectExpression<IndexItem, Object> fromGenerated = ref instanceof GeneratedReference generated
                ? fromGenerated(generated)
                : null;
            Function<IndexItem, Object> getValue = item -> {
                Supplier<Object> generator = () -> {
                    Synthetic synthetic = getSynthetic.apply(column);
                    if (synthetic != null) {
                        return synthetic.value();
                    }
                    // No synthetic if used from createConstraintCheck, which does one time validation
                    // before creation a partition, so no caching is needed.
                    Symbol defaultExpression = ref.defaultExpression();
                    if (defaultExpression != null) {
                        return defaultExpression.accept(symbolEval, Row.EMPTY).value();
                    } else if (fromGenerated != null) {
                        fromGenerated.setNextRow(item);
                        return fromGenerated.value();
                    }
                    // Nothing to generate, absent value.
                    return null;
                };
                return getOrGenerate(item.insertValues()[rootIndex], column.path(), 0, generator);
            };
            // NestableCollectExpression.forFunction computes eagerly when setting next row.
            // We compute lazily, so that setNextRow doesn't compute anything,
            // and can be safely reset synthetics.
            return new CollectExpression<>() {

                private IndexItem item;

                @Override
                public void setNextRow(IndexItem item) {
                    this.item = item;
                }

                @Override
                public Object value() {
                    return getValue.apply(item);
                }
            };
        }

        /**
         * Similar to {@link Maps#getByPath(Object, List)} but uses {@code generator} for absent values.
         */
        @Nullable
        private static Object getOrGenerate(@Nullable Object value,
                                            List<String> path,
                                            int idx,
                                            Supplier<Object> generator) {
            if (idx == path.size()) {
                // Leaf can't have an absent value.
                // It's either explicit value (null or not-null)
                // and for absent values we don't recurse from the upper level.
                return value;
            }
            if (value instanceof Map<?, ?> map) {
                String key = path.get(idx);
                Object child = map.get(key);
                if (child == null && !map.containsKey(key)) {
                    return generator.get();
                }
                return getOrGenerate(child, path, idx + 1, generator);
            }
            if (value instanceof List<?> list) {
                ArrayList<Object> result = new ArrayList<>(list.size());
                for (Object element : list) {
                    result.add(getOrGenerate(element, path, idx, generator));
                }
                return result;
            }
            return null;
        }

        private CollectExpression<IndexItem, Object> fromGenerated(GeneratedReference generated) {
            Context<CollectExpression<IndexItem, Object>> ctx = inputFactory.ctxForRefs(txnCtx, this);
            final List<CollectExpression<IndexItem, Object>> expressions = ctx.expressions();
            final Input<?> input = ctx.add(generated.generatedExpression());
            return new CollectExpression<>() {

                @Override
                public Object value() {
                    return input.value();
                }

                @Override
                public void setNextRow(IndexItem row) {
                    for (var expr : expressions) {
                        expr.setNextRow(row);
                    }
                }
            };
        }
    }

    /**
     * For DEFAULT expressions or GENERATED columns.
     *
     * <p>Computed values are stored and reused per-row for:</p>
     * <ul>
     *  <li>Sending values of non-deterministic functions to replica</li>
     *  <li>Computing RETURNING expression, referring to GENERATED or DEFAULT columns.</li>
     * </ul>
     *
     * Cached value must be cleared per-row.
     **/
    private static class Synthetic implements Input<Object> {

        private final Reference ref;
        private final Input<?> input;
        private final ValueIndexer<Object> indexer;
        private boolean computed;
        private Object computedValue;

        public Synthetic(Reference ref,
                         Input<?> input,
                         ValueIndexer<Object> indexer) {
            this.ref = ref;
            this.input = input;
            this.indexer = indexer;
        }

        public ValueIndexer<Object> indexer() {
            return indexer;
        }

        @Override
        public Object value() {
            if (!computed) {
                computedValue = input.value();
                computed = true;
            }
            return computedValue;
        }

        public void reset() {
            this.computed = false;
            this.computedValue = null;
        }

        public boolean isComputed() {
            return this.computed;
        }
    }

    public interface ColumnConstraint {

        void verify(Object providedValue);
    }

    interface TableConstraint {

        void verify(Object[] values);
    }

    record NotNullTableConstraint(int dimensions, ColumnIdent column, Input<?> input) implements TableConstraint {

        @Override
        public void verify(Object[] values) {
            verify(input.value(), 0);
        }

        private void verify(Object value, int dimension) {
            if (value == null) {
                throw new IllegalArgumentException("\"" + column + "\" must not be null");
            } else if (dimension < dimensions) {
                if (value instanceof Iterable<?> values) {
                    int newDimension = dimension + 1;
                    for (Object v : values) {
                        verify(v, newDimension);
                    }
                } else {
                    assert false : "Expected an Iterable value but got: " + value;
                }
            }
        }
    }

    record TableCheckConstraint(
            Input<?> input,
            CheckConstraint<Symbol> checkConstraint) implements TableConstraint {

        @Override
        public void verify(Object[] values) {
            Object value = input.value();
            // SQL semantics: If a column is omitted from an INSERT/UPDATE statement,
            // CHECK constraints should not fail. Same for writing explicit `null` values.
            if (value instanceof Boolean bool) {
                if (!bool) {
                    throw new IllegalArgumentException(String.format(
                        Locale.ENGLISH,
                        "Failed CONSTRAINT %s CHECK (%s) for values: %s",
                        checkConstraint.name(),
                        checkConstraint.expressionStr(),
                        Arrays.toString(values)));
                }
            }
        }
    }

    record MultiCheck(List<ColumnConstraint> checks) implements ColumnConstraint {

        @Override
        public void verify(Object providedValue) {
            for (var check : checks) {
                check.verify(providedValue);
            }
        }

        public static ColumnConstraint merge(ColumnConstraint check1, ColumnConstraint check2) {
            if (check1 instanceof MultiCheck multiCheck) {
                multiCheck.checks.add(check2);
                return check1;
            }
            ArrayList<ColumnConstraint> checks = new ArrayList<>(2);
            checks.add(check1);
            checks.add(check2);
            return new MultiCheck(checks);
        }
    }

    record NotNull(ColumnIdent column) implements ColumnConstraint {

        public void verify(Object providedValue) {
            if (providedValue == null) {
                throw new IllegalArgumentException("\"" + column + "\" must not be null");
            }
        }
    }

    record CheckGeneratedValue(Input<?> input, GeneratedReference ref) implements ColumnConstraint {

        @SuppressWarnings("unchecked")
        @Override
        public void verify(Object providedValue) {
            DataType<Object> valueType = (DataType<Object>) ref.valueType();
            Object generatedValue = input.value();
            int compare = Comparator
                .nullsFirst(valueType)
                .compare(
                    valueType.sanitizeValue(generatedValue),
                    valueType.sanitizeValue(providedValue)
                );
            if (compare != 0) {
                throw new IllegalArgumentException(
                    "Given value " + providedValue +
                    " for generated column " + ref.column() +
                    " does not match calculation " + ref.formattedGeneratedExpression() + " = " +
                    generatedValue
                );
            }
        }
    }

    /**
     *
     */
    public Indexer(List<String> partitionValues,
                   DocTableInfo table,
                   Version shardVersionCreated,
                   TransactionContext txnCtx,
                   NodeContext nodeCtx,
                   List<Reference> targetColumns,
                   @Nullable String[] updateColumns,
                   @Nullable Symbol[] returnValues) {
        this(
            partitionValues,
            table,
            shardVersionCreated,
            txnCtx,
            nodeCtx,
            targetColumns,
            updateColumns,
            returnValues,
            false,
            false);
    }

    /// Creates an Indexer for a replica, which indexes the values streamed by the primary.
    ///
    /// The primary merges the values of default sub-columns into the streamed root objects
    /// (or omits them on purpose, e.g. for an UPDATE that doesn't assign the object),
    /// so they must not be re-generated for streamed roots.
    public static Indexer forReplica(List<String> partitionValues,
                                     DocTableInfo table,
                                     Version shardVersionCreated,
                                     TransactionContext txnCtx,
                                     NodeContext nodeCtx,
                                     List<Reference> targetColumns) {
        return new Indexer(
            partitionValues,
            table,
            shardVersionCreated,
            txnCtx,
            nodeCtx,
            targetColumns,
            null,
            null,
            false,
            true
        );
    }

    @VisibleForTesting
    public Indexer(List<String> partitionValues,
                   DocTableInfo table,
                   Version shardVersionCreated,
                   TransactionContext txnCtx,
                   NodeContext nodeCtx,
                   List<Reference> targetColumns,
                   @Nullable String[] updateColumns,
                   @Nullable Symbol[] returnValues,
                   boolean isOnConflictIndexer) {
        this(
            partitionValues,
            table,
            shardVersionCreated,
            txnCtx,
            nodeCtx,
            targetColumns,
            updateColumns,
            returnValues,
            isOnConflictIndexer,
            false);
    }

    @SuppressWarnings("unchecked")
    private Indexer(List<String> partitionValues,
                    DocTableInfo table,
                    Version shardVersionCreated,
                    TransactionContext txnCtx,
                    NodeContext nodeCtx,
                    List<Reference> targetColumns,
                    @Nullable String[] updateColumns,
                    @Nullable Symbol[] returnValues,
                    boolean isOnConflictIndexer,
                    boolean isReplica) {
        // assignedColumns are columns explicitly assigned by users; updateColumns for UPDATE and targetColumns for INSERT
        List<ColumnIdent> assignedColumns;
        // insert-on-conflict: an indexer (used to index un-conflicted rows) with a child onConflictIndexer(used to index conflicted rows)
        if (updateColumns != null && updateColumns.length > 0 && !targetColumns.isEmpty() && !isOnConflictIndexer) {
            this.onConflictIndexer = new Indexer(
                partitionValues,
                table,
                shardVersionCreated,
                txnCtx,
                nodeCtx,
                targetColumns,
                updateColumns,
                returnValues,
                true,
                false
            );
            this.updateToInsert = null;
            this.columns = targetColumns;
            assignedColumns = Lists.map(targetColumns, Reference::column);
        } else if (updateColumns != null && updateColumns.length > 0) { // update
            this.onConflictIndexer = null;
            this.updateToInsert = new UpdateToInsert(
                nodeCtx,
                txnCtx,
                table,
                updateColumns,
                targetColumns
            );
            this.columns = this.updateToInsert.columns();
            assignedColumns = this.updateToInsert.updateColumns();
        } else { // insert
            this.onConflictIndexer = null;
            this.updateToInsert = null;
            this.columns = targetColumns;
            assignedColumns = Lists.map(targetColumns, Reference::column);
        }
        this.indexOrder = table.rootColumns();
        this.synthetics = new HashMap<>();
        boolean writeOids = table.versionCreated().onOrAfter(DocTableInfo.COLUMN_OID_VERSION);
        this.getRef = table::getReference;
        InputFactory inputFactory = new InputFactory(nodeCtx);
        SymbolEvaluator symbolEval = new SymbolEvaluator(txnCtx, nodeCtx, SubQueryResults.EMPTY);
        var referenceResolver = new RefResolver(inputFactory, symbolEval, txnCtx, partitionValues, columns, table, synthetics::get);
        Context<CollectExpression<IndexItem, Object>> ctxForRefs = inputFactory.ctxForRefs(
            txnCtx,
            referenceResolver
        );
        this.valueIndexers = new ArrayList<>(columns.size());
        int position = -1;
        for (var ref : columns) {
            ValueIndexer<?> valueIndexer;
            if (ref instanceof DynamicReference) {
                if (table.columnPolicy() == ColumnPolicy.STRICT) {
                    throw new IllegalArgumentException(String.format(
                        Locale.ENGLISH,
                        "Cannot add column `%s` to table `%s` with column policy `strict`",
                        ref.column(),
                        table.ident()
                    ));
                }
                valueIndexer = new DynamicIndexer(ref.relation(), ref.column(), position, getRef, writeOids);
                position--;
            } else {
                valueIndexer = ref.valueType().valueIndexer(
                    table.ident(),
                    ref,
                    getRef
                );
            }
            this.valueIndexers.add(valueIndexer);
            addGeneratedToVerify(columnConstraints, table, ctxForRefs, ref);
        }
        this.tableConstraints = new ArrayList<>(table.checkConstraints().size());
        addNotNullConstraints(
            tableConstraints,
            columnConstraints,
            table,
            columns,
            ctxForRefs
        );
        for (var constraint : table.checkConstraints()) {
            Symbol expression = constraint.expression();
            Input<?> input = ctxForRefs.add(expression);
            tableConstraints.add(new TableCheckConstraint(input, constraint));
        }

        boolean isUpdate = updateColumns != null && updateColumns.length > 0 && targetColumns.isEmpty();

        for (var ref : table.defaultExpressionColumns()) {
            if (targetColumns.contains(ref) || ref.granularity() == RowGranularity.PARTITION) {
                continue;
            }
            ColumnIdent column = ref.column();
            // never re-generate default root columns for UPDATE
            // default sub-columns may need to be re-generated if one of their parents is assigned,
            // i.e. update t set o={}, where o has default sub-cols
            if (isUpdate && (column.isRoot() || assignedColumns.stream().noneMatch(column::isChildOf))) {
                continue;
            }
            // the primary already merged the default sub-column values into the streamed root objects
            if (isReplica && !column.isRoot() && Symbols.hasColumn(targetColumns, column.getRoot())) {
                continue;
            }

            createParentSynthetics(table, columns, column, getRef);

            Input<?> input = table.primaryKey().contains(column)
                ? ctxForRefs.add(ref)
                : ctxForRefs.add(ref.defaultExpression());
            ValueIndexer<Object> valueIndexer = (ValueIndexer<Object>) ref.valueType().valueIndexer(
                table.ident(),
                ref,
                getRef
            );
            // DEFAULT doesn't need expressions as it doesn't depend on other columns.
            Synthetic synthetic = new Synthetic(ref, input, valueIndexer);
            this.synthetics.put(column, synthetic);

            if (!ref.defaultExpression().isDeterministic()) {
                undeterministic.add(synthetic);
            }
        }
        for (var ref : table.generatedColumns()) {
            if (ref.granularity() == RowGranularity.PARTITION) {
                continue;
            }

            // never generate generated columns if assigned
            if (assignedColumns.contains(ref.column())) {
                continue;
            }

            createParentSynthetics(table, columns, ref.column(), getRef);

            Input<?> input = ctxForRefs.add(ref.generatedExpression());
            ValueIndexer<Object> valueIndexer = (ValueIndexer<Object>) ref.valueType().valueIndexer(
                table.ident(),
                ref,
                getRef
            );
            Synthetic synthetic = new Synthetic(ref, input, valueIndexer);
            this.synthetics.put(ref.column(), synthetic);

            if (!ref.isDeterministic()) {
                undeterministic.add(synthetic);
            }
        }
        this.indexColumns = buildIndexColumns(table.indexColumns(), table::getReference, ctxForRefs::add);
        if (returnValues == null) {
            this.returnValueInputs = null;
        } else {
            Function<Reference, Input<?>> returnValueInput = ref -> {
                // Using Synthetic if available, it caches results to ensure non-deterministic functions yield the same result
                // across indexing and return values
                Synthetic synthetic = synthetics.get(ref.column());
                if (synthetic == null) {
                    return ctxForRefs.add(ref);
                } else {
                    return synthetic;
                }
            };
            Context<Input<?>> ctxForReturnValues = inputFactory.ctxForRefs(
                txnCtx,
                ref -> {
                    ColumnIdent column = ref.column();
                    if (column.getRoot().equals(SysColumns.DOC)) {
                        Input<Map<String, Object>> docInput = docInput(table, returnValueInput);
                        if (column.isRoot()) {
                            return docInput;
                        }
                        return () -> Maps.getByPath(docInput.value(), column.path());
                    }
                    return returnValueInput.apply(ref);
                }
            );
            this.returnValueInputs = new ArrayList<>(returnValues.length);
            for (Symbol returnValue : returnValues) {
                this.returnValueInputs.add(ctxForReturnValues.add(returnValue));
            }
        }
        this.expressions = ctxForRefs.expressions();
        this.tableVersionCreated = shardVersionCreated;
    }

    public static <I> List<IndexColumn<I>> buildIndexColumns(Collection<IndexReference> indexReferences,
                                                             Function<ColumnIdent, Reference> getRef,
                                                             Function<Reference, ? extends I> createInput) {
        List<IndexColumn<I>> indexColumns = new ArrayList<>(indexReferences.size());
        for (var ref : indexReferences) {
            ArrayList<I> indexInputs = new ArrayList<>(ref.columns().size());

            for (var sourceRef : ref.columns()) {
                Reference reference = getRef.apply(sourceRef.column());
                assert reference.equals(sourceRef) : "refs must match";

                I input = createInput.apply(sourceRef);
                indexInputs.add(input);
            }
            if (ref.indexType() != IndexType.NONE) {
                indexColumns.add(new IndexColumn<>(ref, indexInputs));
            }
        }
        return indexColumns;
    }

    /**
     * Builds an input for the {@link SysColumns#DOC} column, used in {@code RETURNING _doc}.
     * Contains all non-null root column values, including generated, default and dynamically added ones.
     */
    private Input<Map<String, Object>> docInput(DocTableInfo table, Function<Reference, Input<?>> createInput) {
        Map<String, Input<?>> inputs = new LinkedHashMap<>();
        // target columns may contain dynamically added root columns, not yet part of the table
        for (Reference ref : Lists.concat(table.rootColumns(), columns)) {
            ColumnIdent column = ref.column();
            if (column.isRoot() && !column.isSystemColumn()) {
                inputs.computeIfAbsent(column.name(), _ -> createInput.apply(ref));
            }
        }
        return () -> {
            Map<String, Object> doc = new LinkedHashMap<>();
            inputs.forEach((name, input) -> {
                Object value = input.value();
                if (value != null) {
                    doc.put(name, value);
                }
            });
            return doc;
        };
    }

    /**
     * To ensure default or generated expressions of object children are evaluated
     * it's necessary to ensure the parent has values (or is present in the insert)
     * This is because of how the index routine works:
     * Processing objects is recursive, it skips null values -> it needs root synthetics as entry points
     */
    @SuppressWarnings("unchecked")
    private void createParentSynthetics(DocTableInfo table,
                                        List<Reference> targetColumns,
                                        ColumnIdent column,
                                        Function<ColumnIdent, Reference> getRef) {
        for (ColumnIdent parent : column.parents()) {
            if (synthetics.containsKey(parent) || Symbols.hasColumn(targetColumns, parent)) {
                continue;
            }
            Reference parentRef = table.getReference(parent);
            assert parentRef != null
                : "Must be able to retrieve Reference for parent of a `defaultExpressionColumn`";

            int dimensions = ArrayType.dimensions(parentRef.valueType());
            if (dimensions > 0) {
                break;
            }
            Input<?> input = HashMap::new;
            ValueIndexer<Object> valueIndexer = (ValueIndexer<Object>) parentRef.valueType().valueIndexer(
                table.ident(),
                parentRef,
                getRef
            );
            // Parent synthetic doesn't need expressions as it doesn't depend on other columns (it's an empty map).
            Synthetic synthetic = new Synthetic(parentRef, input, valueIndexer);
            this.synthetics.put(parent, synthetic);
        }
    }

    /**
     * Trigger resolving of columns and update indexers if needed.
     * Should be only triggered when new columns were detected by {@link #collectSchemaUpdates(IndexItem)}
     * and added to the cluster state.
     * Also updates the indexing order to the root columns of {@code newTable}.
     *
     * @param newTable The table info based on the current cluster state, including the newly added columns.
     */
    public void updateTargets(DocTableInfo newTable) {
        Function<ColumnIdent, Reference> getRef = newTable::getReference;
        var it = columns.iterator();
        var idx = 0;
        while (it.hasNext()) {
            var oldRef = it.next();
            if (oldRef.oid() == OID_UNASSIGNED) {
                // try to resolve the column again, new reference may have been added to or dropped of the table or
                // the reference may be invalid
                Reference newRef = getRef.apply(oldRef.column());
                if (newRef == null) {
                    // column can be of an undetermined type, e.g. `[]` (array with undefined inner type)
                    valueIndexers.get(idx).updateTargets(getRef);
                    idx++;
                    continue;
                }
                if (oldRef.equals(newRef) == false) {
                    columns.set(idx, newRef);
                    valueIndexers.set(idx, newRef.valueType().valueIndexer(
                        newRef.relation(),
                        newRef,
                        getRef
                    ));
                }
            } else if (DataTypes.isArrayOfNulls(oldRef.valueType())) {
                // null arrays may be upgraded to arrays of a defined type
                Reference newRef = getRef.apply(oldRef.column());
                if (newRef == null) {
                    continue;
                }
                if (newRef.valueType().id() == ArrayType.ID) {
                    columns.set(idx, newRef);
                    valueIndexers.set(idx, newRef.valueType().valueIndexer(newRef.relation(), newRef, getRef));
                }
            } else if (ArrayType.unnest(oldRef.valueType()).id() == ObjectType.ID) {
                // object types in 'columns' may be outdated - missing newly added child types
                Reference newRef = getRef.apply(oldRef.column());
                if (!newRef.equals(oldRef)) {
                    columns.set(idx, newRef);
                    valueIndexers.get(idx).updateTargets(getRef);
                }
            } else {
                valueIndexers.get(idx).updateTargets(getRef);
            }
            idx++;
        }

        for (var entry : synthetics.entrySet()) {
            ColumnIdent column = entry.getKey();
            if (!column.isRoot()) {
                continue;
            }
            Synthetic synthetic = entry.getValue();
            ValueIndexer<Object> indexer = synthetic.indexer();
            indexer.updateTargets(getRef);
        }

        if (onConflictIndexer == null) {
            indexOrder = newTable.rootColumns();
        } else {
            Map<ColumnIdent, Reference> indexOrderForInsertOnConflict = newTable.rootColumns().stream()
                .collect(Collectors.toMap(Reference::column, Function.identity(), (a, _) -> a, LinkedHashMap::new));

            // extend indexOrder with dynamically added columns from conflicted rows
            onConflictIndexer.columns.forEach(r -> {
                indexOrderForInsertOnConflict.putIfAbsent(r.column(), r);
            });
            indexOrder = new ArrayList<>(indexOrderForInsertOnConflict.values());
            onConflictIndexer.indexOrder = indexOrder;
        }
    }

    private static void addNotNullConstraints(List<TableConstraint> tableConstraints,
                                              Map<ColumnIdent, ColumnConstraint> columnConstraints,
                                              DocTableInfo table,
                                              List<Reference> targetColumns,
                                              Context<CollectExpression<IndexItem, Object>> ctxForRefs) {
        for (var column : table.notNullColumns()) {
            Reference ref = table.getReference(column);
            DataType<?> readType = table.getReadType(column);
            assert ref != null : "Column in #notNullColumns must be available via table.getReference";
            int arrayProjectionDimensions = ArrayType.dimensions(readType) - ArrayType.dimensions(ref.valueType());
            if (targetColumns.contains(ref)) {
                columnConstraints.merge(ref.column(), new NotNull(column), MultiCheck::merge);
            } else if (ref instanceof GeneratedReference generated) {
                Input<?> input = ctxForRefs.add(generated.generatedExpression());
                tableConstraints.add(new NotNullTableConstraint(arrayProjectionDimensions, column, input));
            } else {
                Input<?> input = ctxForRefs.add(ref);
                tableConstraints.add(new NotNullTableConstraint(arrayProjectionDimensions, column, input));
            }
        }
    }

    private static void addGeneratedToVerify(Map<ColumnIdent, ColumnConstraint> columnConstraints,
                                             DocTableInfo table,
                                             Context<?> ctxForRefs,
                                             Reference ref) {
        if (ref instanceof GeneratedReference generated && generated.isDeterministic()) {
            Input<?> input = ctxForRefs.add(generated.generatedExpression());
            columnConstraints.put(ref.column(), new CheckGeneratedValue(input, generated));
        }
        if (ref.valueType() instanceof ObjectType objectType) {
            for (var entry : objectType.innerTypes().entrySet()) {
                String innerName = entry.getKey();
                ColumnIdent innerColumn = ref.column().getChild(innerName);
                Reference reference = table.getReference(innerColumn);
                if (reference == null) {
                    continue;
                }
                addGeneratedToVerify(columnConstraints, table, ctxForRefs, reference);
            }
        }
    }


    /**
     * Looks for new columns in the values of the given IndexItem and returns them.
     */
    @SuppressWarnings("unchecked")
    public List<Reference> collectSchemaUpdates(IndexItem item) throws IOException {
        LinkedHashMap<ColumnIdent, Reference> newColumns = new LinkedHashMap<>();
        Consumer<? super Reference> onDynamicColumn = ref -> {
            ColumnIdent column = ref.column();
            column.validForCreate();
            Reference prev = newColumns.put(column, ref);
            // For `array(object)` we can detect the same new column many times
            // Need to use the most specific type and ensure they're compatible:
            if (prev != null) {
                DataType<?> prevType = prev.valueType();
                DataType<?> newType = ref.valueType();
                DataType<?> highestType;
                try {
                    highestType = DataTypes.merge(prevType, newType);
                } catch (IllegalArgumentException ex) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ENGLISH,
                            "Column `%s` present in payload many times with incompatible types `%s` and `%s`",
                            column,
                            prevType,
                            newType
                        ),
                        ex
                    );
                }
                if (!highestType.equals(newType)) {
                    newColumns.put(column, ref.withValueType(highestType));
                }
            }
        };

        for (var expression : expressions) {
            expression.setNextRow(item);
        }

        Object[] values = item.insertValues();
        Synthetics syntheticsLookup = synthetics::get;
        for (int i = 0; i < values.length; i++) {
            Reference reference = columns.get(i);
            Object value = values[i];
            // No granularity check since PARTITIONED BY columns cannot be added dynamically.
            if (value == null) {
                continue;
            }
            ValueIndexer<Object> valueIndexer = (ValueIndexer<Object>) valueIndexers.get(i);
            Object sanitizedValue = reference.valueType().sanitizeValue(value);
            valueIndexer.collectSchemaUpdates(sanitizedValue, onDynamicColumn, syntheticsLookup);
        }
        // Generated columns can result in new columns. For example: details object generated always as {\"a1\" = {\"b1\" = 'test'}},
        for (var entry : synthetics.entrySet()) {
            ColumnIdent column = entry.getKey();
            if (!column.isRoot()) {
                continue;
            }
            Synthetic synthetic = entry.getValue();
            ValueIndexer<Object> indexer = synthetic.indexer();
            Object value = synthetic.value();
            if (value == null) {
                continue;
            }
            indexer.collectSchemaUpdates(
                value,
                onDynamicColumn,
                syntheticsLookup
            );
        }
        return newColumns.values().stream().toList();
    }

    /**
     * Create a {@link ParsedDocument} from {@link IndexItem}
     *
     * This must be called after any new columns (found via
     * {@link #collectSchemaUpdates(IndexItem)}) have been added to the cluster
     * state.
     */
    @VisibleForTesting
    @SuppressWarnings("unchecked")
    ParsedDocument index(IndexItem item, List<Reference> indexOrder) throws IOException {
        assert item.insertValues().length <= valueIndexers.size()
            : "Number of values must be less than or equal the number of targetColumns/valueIndexers";

        for (var expression : expressions) {
            expression.setNextRow(item);
        }
        for (Synthetic synthetic : synthetics.values()) {
            synthetic.reset();
        }

        TranslogWriter translogWriter = new XContentTranslogWriter();
        IndexDocumentBuilder docBuilder = new IndexDocumentBuilder(
            translogWriter,
            synthetics::get,
            columnConstraints,
            tableVersionCreated
        );
        Object[] values = item.insertValues();

        for (Reference ref : indexOrder) {
            int idx = columns.indexOf(ref);
            // for insert-on-conflict columns.size() > values.length is possible to be able to process both INSERT and UPDATE rows
            if (idx >= 0 && idx < values.length) {
                Object value = valueForInsert(ref.valueType(), values[idx]);
                // Mutate values to ensure replica request can use the converted/sanitized value
                values[idx] = value;
                ColumnConstraint check = columnConstraints.get(ref.column());
                if (check != null) {
                    check.verify(value);
                }
                if (ref.granularity() == RowGranularity.PARTITION) {
                    continue;
                }
                if (value != null) {
                    ValueIndexer<Object> valueIndexer = (ValueIndexer<Object>) valueIndexers.get(idx);
                    translogWriter.writeFieldName(valueIndexer.storageIdentLeafName());
                    valueIndexer.indexValue(value, docBuilder);
                    continue;
                }
            }
            ColumnIdent column = ref.column();
            if (!column.isRoot()) {
                continue;
            }
            Synthetic synthetic = synthetics.get(column);
            if (synthetic != null) {
                Object value = synthetic.value();
                if (value == null) {
                    continue;
                }
                ValueIndexer<Object> indexer = synthetic.indexer();
                translogWriter.writeFieldName(indexer.storageIdentLeafName());
                indexer.indexValue(value, docBuilder);
            }
        }

        addIndexColumns(indexColumns, docBuilder);

        for (var constraint : tableConstraints) {
            constraint.verify(item.insertValues());
        }

        return docBuilder.build(item.id());
    }

    public ParsedDocument index(IndexItem item) throws IOException {
        return index(item, indexOrder);
    }

    public IndexItem updateToInsert(Doc doc, @Nullable Symbol[] updateAssignments, Object[] excluded) {
        return updateToInsert.convert(doc, updateAssignments, excluded);
    }

    /**
     * Doesn't add fields for NULL values.
     */
    private static void addIndexColumns(List<IndexColumn<Input<?>>> indexColumns,
                                        IndexDocumentBuilder docBuilder) {
        for (var indexColumn : indexColumns) {
            String fqn = indexColumn.reference.storageIdent();
            for (var input : indexColumn.inputs) {
                Object value = input.value();
                if (value == null) {
                    continue;
                }
                if (value instanceof Iterable<?> it) {
                    for (Object val : it) {
                        if (val == null) {
                            continue;
                        }
                        Field field = new Field(fqn, val.toString(), FulltextIndexer.FIELD_TYPE);
                        docBuilder.addField(field);
                    }
                } else {
                    Field field = new Field(fqn, value.toString(), FulltextIndexer.FIELD_TYPE);
                    docBuilder.addField(field);
                }
            }
        }
    }

    private static <T> T valueForInsert(DataType<T> valueType, Object value) {
        return valueType.valueForInsert(valueType.sanitizeValue(value));
    }

    @Nullable
    public Object[] returnValues(IndexItem item) {
        if (this.returnValueInputs == null) {
            return null;
        }
        expressions.forEach(x -> x.setNextRow(item));
        Object[] result = new Object[this.returnValueInputs.size()];
        for (int i = 0; i < result.length; i++) {
            result[i] = this.returnValueInputs.get(i).value();
        }
        return result;
    }

    public static Consumer<IndexItem> createConstraintCheck(DocTableInfo table,
                                                            List<String> partitionValues,
                                                            TransactionContext txnCtx,
                                                            NodeContext nodeCtx,
                                                            List<Reference> targetColumns) {
        var symbolEval = new SymbolEvaluator(txnCtx, nodeCtx, SubQueryResults.EMPTY);
        InputFactory inputFactory = new InputFactory(nodeCtx);
        var referenceResolver = new RefResolver(inputFactory, symbolEval, txnCtx, partitionValues, targetColumns, table);
        Context<CollectExpression<IndexItem, Object>> ctxForRefs = inputFactory.ctxForRefs(
            txnCtx,
            referenceResolver
        );
        Map<ColumnIdent, ColumnConstraint> columnConstraints = new HashMap<>();
        for (var ref : targetColumns) {
            addGeneratedToVerify(columnConstraints, table, ctxForRefs, ref);
        }
        List<TableConstraint> tableConstraints = new ArrayList<>(table.checkConstraints().size());
        addNotNullConstraints(
            tableConstraints, columnConstraints, table, targetColumns, ctxForRefs);

        for (var constraint : table.checkConstraints()) {
            Symbol expression = constraint.expression();
            Input<?> input = ctxForRefs.add(expression);
            tableConstraints.add(new TableCheckConstraint(input, constraint));
        }
        return indexItem -> {
            for (var expression : ctxForRefs.expressions()) {
                expression.setNextRow(indexItem);
            }
            Object[] values = indexItem.insertValues();
            for (int i = 0; i < values.length; i++) {
                Reference reference = targetColumns.get(i);
                Object value = valueForInsert(reference.valueType(), values[i]);
                ColumnConstraint check = columnConstraints.get(reference.column());
                if (check != null) {
                    check.verify(value);
                }
                if (reference.granularity() == RowGranularity.PARTITION) {
                    continue;
                }
                if (value == null) {
                    continue;
                }
            }
            for (var constraint : tableConstraints) {
                constraint.verify(values);
            }
        };
    }

    public List<Reference> columns() {
        return columns;
    }

    public List<Reference> insertColumns() {
        if (undeterministic.isEmpty()) {
            return columns;
        }
        List<Reference> newColumns = new ArrayList<>(columns);
        for (var synthetic : undeterministic) {
            if (synthetic.ref.column().isRoot()) {
                if (newColumns.contains(synthetic.ref) == false) {
                    newColumns.add(synthetic.ref);
                }
            } else {
                var rootIdent = synthetic.ref.column().getRoot();
                int rootIndex = Reference.indexOf(newColumns, rootIdent);
                if (rootIndex == -1) {
                    // Synthetic is a generated/default sub-column with root not listed in the insert/upsert targets.
                    // We need to add the root to replica targets
                    // since we will generate object value in addGeneratedValues().
                    Reference rootRef = getRef.apply(rootIdent);
                    assert rootRef != null : "Root must exist in the table";
                    newColumns.add(rootRef);
                }
            }
        }
        return newColumns;
    }

    public Object[] addGeneratedValues(IndexItem item) {
        Object[] insertValues = item.insertValues();
        if (onConflictIndexer() == null && undeterministic.isEmpty()) {
            return insertValues;
        }
        assert onConflictIndexer() == null || new HashSet<>(onConflictIndexer().insertColumns().stream().map(Reference::column).toList())
            .containsAll(insertColumns().stream().map(Reference::column).toList()) : "onConflictIndexer().insertColumns() is a superset of this.insertColumns()";
        List<Reference> insertColumns = onConflictIndexer() == null ? insertColumns() : onConflictIndexer().insertColumns();
        List<Object> extendedValues = new ArrayList<>(insertValues.length);
        Collections.addAll(extendedValues, insertValues);
        for (int i = insertValues.length; i < insertColumns.size(); i++) {
            extendedValues.add(null);
        }

        // insert-on-conflict: insert path may need to insert a value so the column must be streamed then update path must stream the correct value
        if (onConflictIndexer() != null) {
            for (var synthetic : synthetics.values()) {
                Reference ref = synthetic.ref;
                if (ref.column().isRoot() && ref.defaultExpression() != null && ref.defaultExpression().isDeterministic() && synthetic.isComputed()) {
                    int idx = insertColumns.indexOf(ref);
                    assert idx >= 0 && idx < extendedValues.size() : "We know how many values are to be streamed: insertColumns()";
                    extendedValues.set(idx, synthetic.computedValue);
                }
            }
        }
        for (var synthetic : undeterministic) {
            // synthetic columns not yet computed imply 'null' were indexed, do not generated values for them
            if (!synthetic.isComputed()) {
                continue;
            }
            ColumnIdent column = synthetic.ref.column();
            Object value = synthetic.value();
            if (column.isRoot()) {
                int idx = Reference.indexOf(insertColumns, column);
                assert idx >= 0 && idx < extendedValues.size() : "We know how many values are to be streamed: insertColumns()";
                extendedValues.set(idx, value);
            } else {
                int valueIdx = Reference.indexOf(insertColumns, column.getRoot());
                Map<String, Object> root;
                assert valueIdx >= 0 && valueIdx < extendedValues.size() : "We know how many values are to be streamed: insertColumns()";
                root = castMapUnchecked(extendedValues.get(valueIdx));
                if (root == null) {
                    if (Reference.indexOf(this.columns, column.getRoot()) >= 0) {
                        // When a null is assigned to a parent object, do not generate nondeterministic children
                        continue;
                    } else {
                        // when the parent object is omitted in an insert stmt, generated the parent
                        root = new HashMap<>();
                        extendedValues.set(valueIdx, root);
                    }
                }
                ColumnIdent child = column.shiftRight();
                // We don't override value if it exists.
                // It's needed when:
                // - users explicitly provide the whole object (including generated sub-column), then we take user provided value.
                // - when upsert/update takes existing value from the existing document, it needs to take the whole object as is.
                Maps.mergeInto(
                    root,
                    child.name(),
                    child.path(),
                    value,
                    Map::putIfAbsent,
                    false // i.e., a user may want to set null to an object column with non-deterministic sub-cols
                );
            }
        }
        return extendedValues.toArray();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMapUnchecked(Object value) {
        return (Map<String, Object>) value;
    }

    public Indexer onConflictIndexer() {
        return this.onConflictIndexer;
    }

    public boolean hasReturnValues() {
        return returnValueInputs != null;
    }
}
