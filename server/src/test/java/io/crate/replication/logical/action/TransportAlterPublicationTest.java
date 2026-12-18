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

package io.crate.replication.logical.action;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.List;

import org.elasticsearch.Version;
import org.elasticsearch.action.admin.cluster.snapshots.restore.TableOrPartition;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.junit.Test;

import io.crate.exceptions.PartitionUnknownException;
import io.crate.exceptions.RelationUnknown;
import io.crate.metadata.PartitionName;
import io.crate.metadata.RelationName;
import io.crate.replication.logical.metadata.Publication;
import io.crate.sql.tree.AlterPublication;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;

public class TransportAlterPublicationTest extends CrateDummyClusterServiceUnitTest {

    private static TableOrPartition target(String table) {
        return new TableOrPartition(RelationName.fromIndexName(table), null);
    }

    @Test
    public void test_unknown_table_raises_exception() {
        var pub = new Publication("owner", false, List.of());
        var metadata = new Metadata.Builder(Metadata.OID_UNASSIGNED).build();
        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.SET,
            List.of(target("t1"))
        );

        assertThatThrownBy(() -> TransportAlterPublication.updatePublication(request, metadata, pub))
            .isExactlyInstanceOf(RelationUnknown.class);
    }

    @Test
    public void test_set_tables_on_existing_publication() throws Exception {
        var oldPublication = new Publication("owner", false, List.of(target("t1")));

        SQLExecutor.of(clusterService)
            .addTable("create table t2 (x int)");
        Metadata metadata = clusterService.state().metadata();

        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.SET,
            List.of(target("t2"))
        );

        var newPublication = TransportAlterPublication.updatePublication(request, metadata, oldPublication);
        assertThat(newPublication).isNotEqualTo(oldPublication);
        assertThat(newPublication.tables()).containsExactly(RelationName.fromIndexName("t2"));
    }

    @Test
    public void test_add_table_on_existing_publication() throws Exception {
        var oldPublication = new Publication("owner", false, List.of(target("t1")));
        SQLExecutor.of(clusterService)
            .addTable("create table t2 (x int)");
        Metadata metadata = clusterService.state().metadata();
        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.ADD,
            List.of(target("t2"))
        );

        var newPublication = TransportAlterPublication.updatePublication(request, metadata, oldPublication);
        assertThat(newPublication).isNotEqualTo(oldPublication);
        assertThat(newPublication.tables()).containsExactlyInAnyOrder(
            RelationName.fromIndexName("t1"), RelationName.fromIndexName("t2"));
    }

    @Test
    public void test_drop_table_from_existing_publication() throws Exception {
        var oldPublication = new Publication(
            "owner",
            false,
            List.of(target("t1"), target("t2"))
        );
        SQLExecutor.of(clusterService)
            .addTable("create table t1 (x int)")
            .addTable("create table t2 (x int)");
        Metadata metadata = clusterService.state().metadata();
        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.DROP,
            List.of(target("t2"))
        );

        var newPublication = TransportAlterPublication.updatePublication(request, metadata, oldPublication);
        assertThat(newPublication).isNotEqualTo(oldPublication);
        assertThat(newPublication.tables()).containsExactly(RelationName.fromIndexName("t1"));
    }

    @Test
    public void test_missing_partition_is_rejected_for_add_and_set_but_can_be_removed() throws Exception {
        SQLExecutor.of(clusterService)
            .addTable("CREATE TABLE t1 (id int, p int) PARTITIONED BY (p)", List.of("1"));
        var relation = new RelationName("doc", "t1");
        var missing = new TableOrPartition(relation, new PartitionName(relation, List.of("2")).ident());
        var publication = new Publication("owner", false, List.of(missing));
        var metadata = clusterService.state().metadata();

        for (var operation : List.of(AlterPublication.Operation.ADD, AlterPublication.Operation.SET)) {
            var request = new TransportAlterPublication.Request("pub1", operation, List.of(missing));
            assertThatThrownBy(() -> TransportAlterPublication.updatePublication(request, metadata, publication))
                .isExactlyInstanceOf(PartitionUnknownException.class);
        }
        var request = new TransportAlterPublication.Request("pub1", AlterPublication.Operation.DROP, List.of(missing));
        assertThat(TransportAlterPublication.updatePublication(request, metadata, publication).targets()).isEmpty();
    }

    @Test
    public void test_streaming_partition_targets() throws IOException {
        var target = new TableOrPartition(new RelationName("doc", "t1"), "04132");
        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.ADD,
            List.of(target)
        );
        var out = new BytesStreamOutput();
        out.setVersion(Version.V_6_5_0);
        request.writeTo(out);

        var in = out.bytes().streamInput();
        in.setVersion(Version.V_6_5_0);
        var streamed = new TransportAlterPublication.Request(in);

        assertThat(streamed).usingRecursiveComparison().isEqualTo(request);
    }

    @Test
    public void test_streaming_table_targets_to_older_version() throws IOException {
        var target = new TableOrPartition(new RelationName("doc", "t1"), null);
        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.ADD,
            List.of(target)
        );
        var out = new BytesStreamOutput();
        out.setVersion(Version.V_6_4_0);
        request.writeTo(out);

        var in = out.bytes().streamInput();
        in.setVersion(Version.V_6_4_0);
        var streamed = new TransportAlterPublication.Request(in);

        assertThat(streamed).usingRecursiveComparison().isEqualTo(request);
    }

    @Test
    public void test_cannot_stream_partition_targets_to_older_version() {
        var request = new TransportAlterPublication.Request(
            "pub1",
            AlterPublication.Operation.ADD,
            List.of(new TableOrPartition(new RelationName("doc", "t1"), "04132"))
        );
        var out = new BytesStreamOutput();
        out.setVersion(Version.V_6_4_0);

        assertThatThrownBy(() -> request.writeTo(out))
            .isExactlyInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Cannot write partition publication target to a node before");
    }
}
