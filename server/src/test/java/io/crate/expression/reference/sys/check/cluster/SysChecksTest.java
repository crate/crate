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

package io.crate.expression.reference.sys.check.cluster;

import static io.crate.testing.TestingHelpers.createNodeContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.junit.Test;

import io.crate.expression.reference.sys.check.SysCheck.Severity;
import io.crate.metadata.DocTableInfo;
import io.crate.metadata.NodeContext;
import io.crate.metadata.PartitionName;
import io.crate.metadata.RelationName;
import io.crate.metadata.Schemas;
import io.crate.metadata.doc.DocSchemaInfo;
import io.crate.metadata.table.SchemaInfo;
import io.crate.replication.logical.LogicalReplicationProvider;
import io.crate.replication.logical.UnavailableLogicalReplicationProvider;
import io.crate.replication.logical.metadata.ConnectionInfo;
import io.crate.replication.logical.metadata.Publication;
import io.crate.replication.logical.metadata.PublicationsMetadata;
import io.crate.replication.logical.metadata.Subscription;
import io.crate.replication.logical.metadata.SubscriptionsMetadata;

public class SysChecksTest extends ESTestCase {

    private final Schemas schemas = mock(Schemas.class);
    private final SchemaInfo docSchemaInfo = mock(DocSchemaInfo.class);
    private final DocTableInfo docTableInfo = mock(DocTableInfo.class);
    private final ClusterService clusterService = mock(ClusterService.class);

    @SuppressWarnings("unchecked")
    @Test
    public void testNumberOfPartitionCorrectPartitioning() {
        NodeContext nodeContext = createNodeContext(schemas, List.of());
        NumberOfPartitionsSysCheck numberOfPartitionsSysCheck = new NumberOfPartitionsSysCheck(
            nodeContext,
            clusterService);

        when(schemas.iterator()).thenReturn(List.of(docSchemaInfo).iterator());
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        when(docSchemaInfo.getTables()).thenReturn(List.of(docTableInfo, docTableInfo));
        when(docTableInfo.isPartitioned()).thenReturn(true);

        List<PartitionName> partitionsFirst = buildPartitions(500);
        List<PartitionName> partitionsSecond = buildPartitions(100);
        when(docTableInfo.getPartitionNames(any())).thenReturn(partitionsFirst, partitionsSecond);

        assertThat(numberOfPartitionsSysCheck.id()).isEqualTo(2);
        assertThat(numberOfPartitionsSysCheck.severity()).isEqualTo(Severity.MEDIUM);
        assertThat(numberOfPartitionsSysCheck.isValid()).isTrue();
    }

    @Test
    public void testNumberOfPartitionsWrongPartitioning() {
        NodeContext nodeContext = createNodeContext(schemas, List.of());
        NumberOfPartitionsSysCheck numberOfPartitionsSysCheck = new NumberOfPartitionsSysCheck(
            nodeContext,
            clusterService);
        List<PartitionName> partitions = buildPartitions(1001);

        when(schemas.iterator()).thenReturn(List.of(docSchemaInfo).iterator());
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        when(docSchemaInfo.getTables()).thenReturn(List.of(docTableInfo));
        when(docTableInfo.isPartitioned()).thenReturn(true);
        when(docTableInfo.getPartitionNames(any())).thenReturn(partitions);

        assertThat(numberOfPartitionsSysCheck.id()).isEqualTo(2);
        assertThat(numberOfPartitionsSysCheck.severity()).isEqualTo(Severity.MEDIUM);
        assertThat(numberOfPartitionsSysCheck.isValid()).isFalse();
    }

    @Test
    public void test_logical_replication_check_with_extension() {
        var underTest = new LogicalReplicationSysCheck(clusterService, mock(LogicalReplicationProvider.class));

        when(clusterService.state()).thenReturn(stateWith(PublicationsMetadata.TYPE, publications()));
        assertThat(underTest.isValid()).isTrue();

        when(clusterService.state()).thenReturn(stateWith(SubscriptionsMetadata.TYPE, subscriptions()));
        assertThat(underTest.isValid()).isTrue();

        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        assertThat(underTest.isValid()).isTrue();
    }

    @Test
    public void test_logical_replication_check_without_extension() {
        var underTest = new LogicalReplicationSysCheck(clusterService, new UnavailableLogicalReplicationProvider());

        when(clusterService.state()).thenReturn(stateWith(PublicationsMetadata.TYPE, publications()));
        assertThat(underTest.isValid()).isFalse();

        when(clusterService.state()).thenReturn(stateWith(SubscriptionsMetadata.TYPE, subscriptions()));
        assertThat(underTest.isValid()).isFalse();

        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        assertThat(underTest.isValid()).isTrue();
    }

    private static PublicationsMetadata publications() {
        return new PublicationsMetadata(Map.of(
            "pub1",
            new Publication("crate", true, List.of())
        ));
    }

    private static SubscriptionsMetadata subscriptions() {
        return new SubscriptionsMetadata(Map.of(
            "sub1",
            new Subscription(
                "crate",
                ConnectionInfo.fromURL("crate://localhost"),
                List.of("pub1"),
                Settings.EMPTY,
                Map.of())
        ));
    }

    private static ClusterState stateWith(String customType, Metadata.Custom custom) {
        Metadata metadata = Metadata.builder(ClusterState.EMPTY_STATE.metadata())
            .putCustom(customType, custom)
            .build();
        return ClusterState.builder(ClusterState.EMPTY_STATE).metadata(metadata).build();
    }

    private List<PartitionName> buildPartitions(int size) {
        List<PartitionName> partitions = new ArrayList<>();

        for (int i = 0; i < size; i++) {
            partitions.add(new PartitionName(new RelationName("doc", "partition-" + i), Collections.emptyList()));
        }

        return partitions;
    }

}
