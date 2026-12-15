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

import static io.crate.execution.dml.IndexerTest.getIndexer;
import static io.crate.execution.dml.IndexerTest.item;
import static io.crate.testing.Asserts.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.Weight;
import org.elasticsearch.Version;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.xcontent.XContentBuilder;
import org.elasticsearch.common.xcontent.json.JsonXContent;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.jspecify.annotations.Nullable;
import org.junit.Test;

import io.crate.Streamer;
import io.crate.execution.dml.Indexer;
import io.crate.execution.dml.IndexerTest;
import io.crate.execution.engine.fetch.ReaderContext;
import io.crate.execution.engine.sort.LuceneSort;
import io.crate.execution.engine.sort.NullValueOrder;
import io.crate.expression.reference.doc.lucene.CollectorContext;
import io.crate.expression.reference.doc.lucene.LuceneCollectorExpression;
import io.crate.expression.reference.doc.lucene.LuceneReferenceResolver;
import io.crate.expression.reference.doc.lucene.StoredRowLookup;
import io.crate.metadata.ColumnIdent;
import io.crate.metadata.CoordinatorTxnCtx;
import io.crate.metadata.DocTableInfo;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationLookup;
import io.crate.metadata.RelationName;
import io.crate.metadata.RowGranularity;
import io.crate.metadata.SimpleReference;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.DataTypeTesting;
import io.crate.testing.IndexEnv;
import io.crate.testing.SQLExecutor;
import io.crate.types.DataType.Sort;


public abstract class DataTypeTestCase<T> extends CrateDummyClusterServiceUnitTest {

    protected record DataDef<T>(DataType<T> type, String definition, Supplier<T> data) {
        static <S> DataDef<S> fromType(DataType<S> type) {
            return new DataDef<>(type, type.getTypeSignature().toString(), DataTypeTesting.getDataGenerator(type));
        }
    }

    protected abstract DataDef<T> getDataDef();

    @Test
    public void test_can_write_using_xcontent() throws Exception {
        DataDef<T> dataDef = getDataDef();
        T sampelValue = dataDef.data().get();

        try (var builder = new XContentBuilder(JsonXContent.JSON_XCONTENT, new ByteArrayOutputStream())) {
            builder.value(sampelValue);
        }
    }

    @Test
    public void test_reference_resolver() throws Exception {
        DataDef<T> dataDef = getDataDef();
        doReferenceResolveTest(dataDef.type, dataDef.definition, dataDef.data.get());
    }

    @Test
    public void test_reference_resolver_index_off() throws Exception {
        DataDef<T> dataDef = getDataDef();
        doReferenceResolveTest(dataDef.type, dataDef.definition + " INDEX OFF", dataDef.data.get());
    }

    @Test
    public void test_reference_resolver_docvalues_off() throws Exception {
        DataDef<T> dataDef = getDataDef();
        doReferenceResolveTest(dataDef.type, dataDef.definition + " STORAGE WITH (columnstore=false)", dataDef.data.get());
    }

    @Test
    public void test_reference_resolver_index_and_docvalues_off() throws Exception {
        DataDef<T> dataDef = getDataDef();
        doReferenceResolveTest(dataDef.type, dataDef.definition + " INDEX OFF STORAGE WITH (columnstore=false)", dataDef.data.get());
    }

    protected boolean supportsArrays() {
        return true;
    }

    @Test
    public void test_reference_resolver_with_list() throws Exception {
        DataDef<T> dataDef = getDataDef();
        assumeTrue("Data type " + dataDef.type + " cannot be stored in an array", supportsArrays());
        DataType<List<T>> arrayType = new ArrayType<>(dataDef.type);
        int valueCount = randomIntBetween(1, 6);
        List<T> values = new ArrayList<>();
        for (int i = 0; i < valueCount; i++) {
            values.add(dataDef.data.get());
        }
        doReferenceResolveTest(arrayType, "array(" + dataDef.definition + ")", values);
    }

    @SuppressWarnings("unchecked")
    protected <D> void doReferenceResolveTest(DataType<D> type, String definition, D data) throws Exception {

        StorageSupport<? super D> storageSupport = type.storageSupport();
        assumeTrue("Data type " + type + " does not support storage", storageSupport != null);

        var sqlExecutor = SQLExecutor.of(clusterService)
            .addTable("create table tbl (id int, x " + definition + ")");

        DocTableInfo table = sqlExecutor.resolveTableInfo("tbl");
        Reference reference = table.getReference(ColumnIdent.of("x"));
        assertThat(reference).isNotNull();

        try (var indexEnv = new IndexEnv(
                sqlExecutor.nodeCtx,
                THREAD_POOL,
                table,
                clusterService.state(),
                Version.CURRENT)) {

            Indexer indexer = getIndexer(sqlExecutor, table.ident().name(), "x");
            ParsedDocument doc = indexer.index(item(data));
            IndexWriter writer = indexEnv.writer();
            writer.addDocument(doc.doc().getFields());
            writer.commit();

            LuceneReferenceResolver luceneReferenceResolver = indexEnv.luceneReferenceResolver();
            LuceneCollectorExpression<?> docValueImpl = luceneReferenceResolver.getImplementation(reference);
            assertThat(docValueImpl).isNotNull();

            IndexSearcher indexSearcher;
            try {
                indexSearcher = new IndexSearcher(DirectoryReader.open(writer));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }

            List<LeafReaderContext> leaves = indexSearcher.getTopReaderContext().leaves();
            assertThat(leaves).hasSize(1);
            LeafReaderContext leafReader = leaves.getFirst();

            Weight weight = indexSearcher.createWeight(
                MatchAllDocsQuery.INSTANCE,
                ScoreMode.COMPLETE_NO_SCORES,
                1.0f
            );

            Scorer scorer = weight.scorer(leafReader);
            CollectorContext collectorContext = new CollectorContext(1, () -> StoredRowLookup.create(Version.CURRENT, table, List.of()));
            ReaderContext readerContext = new ReaderContext(leafReader);
            DocIdSetIterator iterator = scorer.iterator();
            int nextDoc = iterator.nextDoc();

            docValueImpl.startCollect(collectorContext);
            docValueImpl.setNextReader(readerContext);
            docValueImpl.setNextDocId(nextDoc);

            var value = docValueImpl.value();
            if (value instanceof List<?> l) {
                assertListEquals((List<T>) l, (List<T>) data);
            } else {
                assertEquals((T) docValueImpl.value(), (T) data);
            }
        }
    }

    protected void assertEquals(T actual, T expected) {
        assertThat(actual).isEqualTo(expected);
    }

    protected void assertListEquals(List<T> actual, List<T> expected) {
        assertThat(actual).hasSize(expected.size());
        for (int i = 0; i < actual.size(); i++) {
            assertEquals(actual.get(i), expected.get(i));
        }
    }

    @Test
    public void test_translog_streaming_roundtrip() throws Exception {
        DataDef<T> dataDef = getDataDef();
        assumeTrue("Data type " + dataDef.type + " does not support storage", dataDef.type.storageSupport() != null);
        var sqlExecutor = SQLExecutor.of(clusterService)
            .addTable("create table tbl (id int, x " + dataDef.definition + ")");

        DocTableInfo table = sqlExecutor.resolveTableInfo("tbl");
        Reference reference = table.getReference(ColumnIdent.of("x"));
        assertThat(reference).isNotNull();

        Indexer indexer = getIndexer(sqlExecutor, table.ident().name(), "x");
        ParsedDocument doc = indexer.index(item(dataDef.data.get()));
        IndexerTest.assertTranslogParses(doc, table);
    }

    @Test
    public void test_type_streaming_roundtrip() throws Exception {
        DataType<T> type = getDataDef().type();
        BytesStreamOutput out = new BytesStreamOutput();
        DataTypes.toStream(type, out);

        StreamInput in = out.bytes().streamInput();
        DataType<?> fromStream = DataTypes.fromStream(in);
        assertThat(fromStream.id()).isEqualTo(type.id());
        assertThat(fromStream.characterMaximumLength()).isEqualTo(type.characterMaximumLength());
        assertThat(fromStream.numericPrecision()).isEqualTo(type.numericPrecision());
    }

    @Test
    public void test_value_streaming_roundtrip() throws Exception {
        DataType<T> type = getDataDef().type();
        Supplier<T> dataGenerator = DataTypeTesting.getDataGenerator(type);
        T value = dataGenerator.get();

        Streamer<T> streamer = type.streamer();
        BytesStreamOutput out = new BytesStreamOutput();
        streamer.writeValueTo(out, value);
        streamer.writeValueTo(out, null);

        StreamInput in = out.bytes().streamInput();
        assertThat(streamer.readValueFrom(in)).usingComparator(type).isEqualTo(value);
        assertThat(streamer.readValueFrom(in)).isNull();
    }

    @Test
    public void test_sort_support() throws Exception {
        // Basic sanity check that the sortSupport indication is correct
        // See also TransportSQLActionTest.test_types_with_storage_can_be_inserted_and_queried
        // for an integration level test for storable types.
        DataType<T> type = getDataDef().type();
        Sort sortSupport = type.sortSupport();
        switch (sortSupport) {
            case COMPARATOR -> {
                Supplier<T> dataGenerator = DataTypeTesting.getDataGenerator(type);
                T value = dataGenerator.get();
                assertThat(type.compare(value, value)).isEqualTo(0);
            }
            case SORT_FIELD -> {
                var ref = new SimpleReference(
                    new RelationName("doc", "tbl"),
                    ColumnIdent.of("x"),
                    RowGranularity.DOC,
                    type,
                    1,
                    null
                );
                SortField mappedSortField = LuceneSort.mappedSortField(ref, false, NullValueOrder.FIRST);
                assertThat(mappedSortField).isNotNull();

                // Must additionally support Comparator for cases like order by on unnest
                Supplier<T> dataGenerator = DataTypeTesting.getDataGenerator(type);
                T value = dataGenerator.get();
                assertThat(type.compare(value, value)).isEqualTo(0);
            }
            case NONE -> {
                // All good
            }
            default -> {
                fail("Unexpected Sort value");
            }
        }
    }

    @Test
    public void test_supports_casting_null_to_type() throws Exception {
        DataType<T> type = getDataDef().type();
        var sessionSettings = CoordinatorTxnCtx.systemTransactionContext().sessionSettings();
        T explicitCast = type.explicitCast(null, sessionSettings, new RelationLookup() {

            @Override
            public int getDisplayRelationOid(RelationName relationName) {
                return Metadata.OID_UNASSIGNED;
            }

            @Override
            public @Nullable RelationName getRelationName(int displayOid) {
                return null;
            }

        });
        assertThat(explicitCast).isNull();
        assertThat(type.implicitCast(null)).isNull();
    }

    @Test
    public void test_routing_value_is_stable() throws Exception {
        DataType<T> type = getDataDef().type();
        assumeTrue("Data type " + type + " does not support CLUSTERED BY", supportsClusteredBy(type));
        ClusteredByValue clusteredByValue = type.clusteredByValue();
        T value = DataTypeTesting.getDataGenerator(type).get();
        String routing = clusteredByValue.toRoutingValue(value);

        Streamer<T> streamer = type.streamer();
        BytesStreamOutput out = new BytesStreamOutput();
        streamer.writeValueTo(out, value);
        T streamedValue = streamer.readValueFrom(out.bytes().streamInput());
        assertThat(clusteredByValue.toRoutingValue(streamedValue)).isEqualTo(routing);
        assertThat(clusteredByValue.toRoutingValue(type.implicitCast(value))).isEqualTo(routing);
    }

    private static boolean supportsClusteredBy(DataType<?> type) {
        try {
            type.clusteredByValue();
            return true;
        } catch (UnsupportedOperationException e) {
            return false;
        }
    }
}
