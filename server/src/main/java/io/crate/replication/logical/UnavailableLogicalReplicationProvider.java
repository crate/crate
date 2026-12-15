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

package io.crate.replication.logical;

import java.util.concurrent.CompletableFuture;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.threadpool.ThreadPool;

import io.crate.exceptions.UnsupportedFeatureException;
import io.crate.replication.logical.action.CreatePublicationRequest;
import io.crate.replication.logical.action.CreateSubscriptionRequest;
import io.crate.replication.logical.action.DropPublicationRequest;
import io.crate.replication.logical.action.DropSubscriptionRequest;
import io.crate.replication.logical.action.GetFileChunkAction;
import io.crate.replication.logical.action.GetStoreMetadataAction;
import io.crate.replication.logical.action.PublicationsStateAction;
import io.crate.replication.logical.action.ReleasePublisherResourcesAction;
import io.crate.replication.logical.action.ShardChangesAction;
import io.crate.replication.logical.action.TransportAlterPublication;
import io.crate.replication.logical.metadata.Subscription;
import io.crate.replication.logical.repository.PublisherRestoreService;
import io.crate.role.Roles;

final class UnavailableLogicalReplicationProvider implements LogicalReplicationProvider {

    @Override
    public ClusterState createPublication(ClusterState currentState, CreatePublicationRequest request, Roles roles) {
        throw unavailable();
    }

    @Override
    public ClusterState alterPublication(ClusterState currentState, TransportAlterPublication.Request request) {
        throw unavailable();
    }

    @Override
    public ClusterState dropPublication(ClusterState currentState, DropPublicationRequest request) {
        throw unavailable();
    }

    @Override
    public CompletableFuture<AcknowledgedResponse> createSubscription(CreateSubscriptionRequest request,
                                                                      ClusterState state,
                                                                      Roles roles,
                                                                      LogicalReplicationService logicalReplicationService,
                                                                      ClusterService clusterService) {
        throw unavailable();
    }

    @Override
    public ClusterState updateSubscription(ClusterState currentState, String subscriptionName, Subscription subscription) {
        throw unavailable();
    }

    @Override
    public ClusterState dropSubscription(ClusterState currentState, DropSubscriptionRequest request) {
        throw unavailable();
    }

    @Override
    public PublicationsStateAction.Response publicationsState(ClusterState state,
                                                              PublicationsStateAction.Request request,
                                                              Roles roles) {
        throw unavailable();
    }

    @Override
    public void shardChanges(ShardChangesAction.Request request,
                             ShardId shardId,
                             IndicesService indicesService,
                             ClusterService clusterService,
                             ThreadPool threadPool,
                             ActionListener<ShardChangesAction.Response> listener) {
        throw unavailable();
    }

    @Override
    public void storeMetadata(GetStoreMetadataAction.Request request,
                              PublisherRestoreService publisherRestoreService,
                              ActionListener<GetStoreMetadataAction.Response> listener) {
        throw unavailable();
    }

    @Override
    public GetFileChunkAction.Response fileChunk(GetFileChunkAction.Request request,
                                                 ShardId shardId,
                                                 IndicesService indicesService,
                                                 PublisherRestoreService publisherRestoreService) {
        throw unavailable();
    }

    @Override
    public AcknowledgedResponse releasePublisherResources(ReleasePublisherResourcesAction.Request request,
                                                          ShardId shardId,
                                                          PublisherRestoreService publisherRestoreService) {
        throw unavailable();
    }

    private static UnsupportedFeatureException unavailable() {
        return new UnsupportedFeatureException("Logical replication is not available in this distribution");
    }
}
