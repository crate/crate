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

package io.crate.parquet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

import org.elasticsearch.common.settings.Settings;

import dev.hardwood.InputFile;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ParquetFileReader;
import io.crate.data.Input;
import io.crate.data.Row;
import io.crate.data.RowN;
import io.crate.metadata.FunctionType;
import io.crate.metadata.Functions;
import io.crate.metadata.NodeContext;
import io.crate.metadata.TransactionContext;
import io.crate.metadata.functions.BoundSignature;
import io.crate.metadata.functions.Signature;
import io.crate.metadata.tablefunctions.TableFunctionImplementation;
import io.crate.opendal.SharedAsyncExecutor;
import io.crate.role.Role;
import io.crate.role.Roles;
import io.crate.types.DataTypes;
import io.crate.types.ObjectType;
import io.crate.types.RowType;

public class ParquetMetadataTableFunc extends TableFunctionImplementation<String> {

    private static final String NAME = "parquet_metadata";
    private static final RowType RETURN_TYPE = RowType.of(
        new RowType.Column("row_group_idx", DataTypes.INTEGER),
        new RowType.Column("row_group_num_rows", DataTypes.LONG),
        new RowType.Column("row_group_bytes", DataTypes.LONG),
        new RowType.Column("column_idx", DataTypes.INTEGER),
        new RowType.Column("path_in_schema", DataTypes.STRING),
        new RowType.Column("type", DataTypes.STRING),
        new RowType.Column("num_values", DataTypes.LONG),
        new RowType.Column("compression", DataTypes.STRING),
        new RowType.Column("total_compressed_size", DataTypes.LONG),
        new RowType.Column("total_uncompressed_size", DataTypes.LONG),
        new RowType.Column("key_value_metadata", ObjectType.UNTYPED),
        new RowType.Column("stats_distinct_count", DataTypes.LONG),
        new RowType.Column("stats_null_count", DataTypes.LONG)
    );

    public static void register(Functions.Builder builder) {
        Signature signature = Signature.builder(NAME, FunctionType.TABLE)
            .argumentTypes(DataTypes.STRING.getTypeSignature())
            .returnType(RETURN_TYPE.getTypeSignature())
            .build();
        builder.add(signature, ParquetMetadataTableFunc::new);
    }

    private ParquetMetadataTableFunc(Signature signature, BoundSignature boundSignature) {
        super(signature, boundSignature);
    }

    @Override
    public RowType returnType() {
        return RETURN_TYPE;
    }

    @Override
    public boolean hasLazyResultSet() {
        return true;
    }

    @Override
    @SafeVarargs
    public final Iterable<Row> evaluate(TransactionContext txnCtx, NodeContext nodeContext, Input<String>... args) {
        String uri = args[0].value();
        if (uri == null) {
            throw new NullPointerException("URI argument to parquet_metadata must not be null");
        }
        Roles roles = nodeContext.roles();
        Role user = roles.getUser(txnCtx.sessionSettings().userName());
        try (var sharedAsyncExecutor = SharedAsyncExecutor.getInstance(Settings.EMPTY)) {
            List<InputFile> inputFiles = ParquetForeignDataWrapper.urisToInputFiles(
                sharedAsyncExecutor.asyncExecutor(),
                user,
                List.of(uri),
                Settings.EMPTY
            );
            try (ParquetFileReader reader = ParquetFileReader.openAll(inputFiles)) {
                FileMetaData fileMetaData = reader.getFileMetaData();
                ArrayList<Row> result = new ArrayList<>();
                int rowIdx = 0;
                for (var rowGroup : fileMetaData.rowGroups()) {
                    List<ColumnChunk> columns = rowGroup.columns();
                    int columnIdx = 0;
                    for (var column : columns) {
                        ColumnMetaData metaData = column.metaData();
                        Statistics statistics = metaData.statistics();
                        Long distinctCount = null;
                        Long nullCount = null;
                        if (statistics != null) {
                            distinctCount = statistics.distinctCount();
                            nullCount = statistics.nullCount();
                        }
                        PhysicalType type = metaData.type();
                        CompressionCodec codec = metaData.codec();
                        RowN row = new RowN(
                            rowIdx,
                            rowGroup.numRows(),
                            rowGroup.totalByteSize(),
                            columnIdx,
                            metaData.pathInSchema().toString(),
                            type.toString(),
                            metaData.numValues(),
                            codec.name(),
                            metaData.totalCompressedSize(),
                            metaData.totalUncompressedSize(),
                            metaData.keyValueMetadata(),
                            distinctCount,
                            nullCount
                        );
                        result.add(row);
                        columnIdx++;
                    }
                    rowIdx++;
                }
                return result;
            }
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }
}
