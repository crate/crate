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

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.AckedClusterStateUpdateTask;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.MissingHistoryOperationsException;
import org.elasticsearch.index.seqno.RetentionLease;
import org.elasticsearch.index.seqno.SeqNoStats;
import org.elasticsearch.index.shard.GlobalCheckpointListeners.GlobalCheckpointListener;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.threadpool.ThreadPool;

import io.crate.common.annotations.VisibleForTesting;
import io.crate.exceptions.RelationAlreadyExists;
import io.crate.exceptions.RelationUnknown;
import io.crate.metadata.RelationMetadata;
import io.crate.metadata.RelationName;
import io.crate.replication.logical.action.CreatePublicationRequest;
import io.crate.replication.logical.action.CreateSubscriptionRequest;
import io.crate.replication.logical.action.DropPublicationRequest;
import io.crate.replication.logical.action.DropSubscriptionAction;
import io.crate.replication.logical.action.DropSubscriptionRequest;
import io.crate.replication.logical.action.GetFileChunkAction;
import io.crate.replication.logical.action.GetStoreMetadataAction;
import io.crate.replication.logical.action.PublicationsStateAction;
import io.crate.replication.logical.action.ReleasePublisherResourcesAction;
import io.crate.replication.logical.action.ShardChangesAction;
import io.crate.replication.logical.action.TransportAlterPublication;
import io.crate.replication.logical.action.UpdateSubscriptionAction;
import io.crate.replication.logical.exceptions.MissingShardOperationsException;
import io.crate.replication.logical.exceptions.PublicationAlreadyExistsException;
import io.crate.replication.logical.exceptions.PublicationUnknownException;
import io.crate.replication.logical.exceptions.SubscriptionAlreadyExistsException;
import io.crate.replication.logical.exceptions.SubscriptionUnknownException;
import io.crate.replication.logical.metadata.Publication;
import io.crate.replication.logical.metadata.PublicationsMetadata;
import io.crate.replication.logical.metadata.Subscription;
import io.crate.replication.logical.metadata.SubscriptionsMetadata;
import io.crate.replication.logical.repository.PublisherRestoreService;
import io.crate.role.Role;
import io.crate.role.Roles;

public class LogicalReplicationProviderImpl implements LogicalReplicationProvider {

    private static final String CREATE_SUBSCRIPTION_SOURCE = "create-subscription";

    // Loggers keep the names of the actions the code was moved from, so existing log settings still apply
    // todo remove
    private static final Logger PUBLICATIONS_STATE_LOGGER = LogManager.getLogger(PublicationsStateAction.class);
    private static final Logger SHARD_CHANGES_LOGGER = LogManager.getLogger(ShardChangesAction.TransportAction.class);
    private static final Logger STORE_METADATA_LOGGER = LogManager.getLogger(GetStoreMetadataAction.TransportAction.class);
    private static final Logger RELEASE_RESOURCES_LOGGER = LogManager.getLogger(ReleasePublisherResourcesAction.TransportAction.class);

    @Override
    public ClusterState createPublication(ClusterState currentState, CreatePublicationRequest request, Roles roles) {
        Metadata currentMetadata = currentState.metadata();
        Metadata.Builder mdBuilder = Metadata.builder(currentMetadata);

        var oldMetadata = (PublicationsMetadata) mdBuilder.getCustom(PublicationsMetadata.TYPE);
        if (oldMetadata != null && oldMetadata.publications().containsKey(request.name())) {
            throw new PublicationAlreadyExistsException(request.name());
        }

        // Ensure publication owner exists
        if (roles.findUser(request.owner()) == null) {
            throw new IllegalStateException(
                String.format(
                    Locale.ENGLISH, "Publication '%s' cannot be created as the user '%s' owning the publication has been dropped.",
                    request.name(),
                    request.owner()
                )
            );
        }

        // Ensure tables exists
        for (var relation : request.tables()) {
            RelationMetadata.Table table = currentMetadata.getRelation(relation);
            if (table == null) {
                throw new RelationUnknown(relation);
            }
        }

        // create a new instance of the metadata, to guarantee the cluster changed action.
        var newMetadata = PublicationsMetadata.newInstance(oldMetadata);
        newMetadata.publications().put(
            request.name(),
            new Publication(request.owner(), request.isForAllTables(), request.tables())
        );
        assert !newMetadata.equals(oldMetadata) : "must not be equal to guarantee the cluster change action";
        mdBuilder.putCustom(PublicationsMetadata.TYPE, newMetadata);

        return ClusterState.builder(currentState).metadata(mdBuilder).build();
    }

    @Override
    public ClusterState alterPublication(ClusterState currentState, TransportAlterPublication.Request request) {
        Metadata currentMetadata = currentState.metadata();
        Metadata.Builder mdBuilder = Metadata.builder(currentMetadata);

        PublicationsMetadata oldMetadata = (PublicationsMetadata) mdBuilder.getCustom(PublicationsMetadata.TYPE);
        if (oldMetadata == null) {
            throw new PublicationUnknownException(request.name());
        } else {
            var publication = oldMetadata.publications().get(request.name());
            if (publication != null) {
                var newPublication = updatePublication(request, currentMetadata, publication);

                PublicationsMetadata newMetadata = PublicationsMetadata.newInstance(oldMetadata);
                newMetadata.publications().put(request.name(), newPublication);
                assert !newMetadata.equals(oldMetadata) : "must not be equal to guarantee the cluster change action";
                mdBuilder.putCustom(PublicationsMetadata.TYPE, newMetadata);

                return ClusterState.builder(currentState).metadata(mdBuilder).build();
            } else {
                throw new PublicationUnknownException(request.name());
            }
        }
    }

    @Override
    public ClusterState dropPublication(ClusterState currentState, DropPublicationRequest request) {
        Metadata currentMetadata = currentState.metadata();
        Metadata.Builder mdBuilder = Metadata.builder(currentMetadata);

        PublicationsMetadata oldMetadata = (PublicationsMetadata) mdBuilder.getCustom(PublicationsMetadata.TYPE);
        if (oldMetadata == null && request.ifExists() == false) {
            throw new PublicationUnknownException(request.name());
        } else if (oldMetadata != null) {
            if (oldMetadata.publications().containsKey(request.name())) {

                PublicationsMetadata newMetadata = PublicationsMetadata.newInstance(oldMetadata);
                newMetadata.publications().remove(request.name());
                assert !newMetadata.equals(oldMetadata) : "must not be equal to guarantee the cluster change action";
                mdBuilder.putCustom(PublicationsMetadata.TYPE, newMetadata);

                return ClusterState.builder(currentState).metadata(mdBuilder).build();
            } else if (request.ifExists() == false) {
                throw new PublicationUnknownException(request.name());
            }
        }

        return currentState;
    }

    @Override
    public CompletableFuture<AcknowledgedResponse> createSubscription(CreateSubscriptionRequest request,
                                                                      ClusterState state,
                                                                      Roles roles,
                                                                      LogicalReplicationService logicalReplicationService,
                                                                      ClusterService clusterService) {
        // Ensure subscription owner exists
        if (roles.findUser(request.owner()) == null) {
            throw new IllegalStateException(
                String.format(
                    Locale.ENGLISH, "Subscription '%s' cannot be created as the user '%s' owning the subscription has been dropped.",
                    request.name(),
                    request.owner()
                )
            );
        }

        return logicalReplicationService.getPublicationState(
                request.name(),
                request.publications(),
                request.connectionInfo()
            )
            .thenCompose(
                response -> {
                    if (response.unknownPublications().isEmpty() == false) {
                        throw new PublicationUnknownException(response.unknownPublications().get(0));
                    }

                    // Published tables can have metadata or documents which subscriber with a lower version might not process.
                    // We check published tables version and not publisher cluster's MinNodeVersion.
                    // Publisher cluster can have a higher version but contain old tables, restored from a snapshot,
                    // in this case subscription works fine.

                    Metadata metadata = state.metadata();
                    Metadata publisherMetadata = response.metadata();
                    for (RelationMetadata.Table table : publisherMetadata.relations(RelationMetadata.Table.class)) {
                        if (metadata.getRelation(table.name()) != null) {
                            var message = String.format(
                                Locale.ENGLISH,
                                "Subscription '%s' cannot be created as included relation '%s' already exists",
                                request.name(),
                                table.name()
                            );
                            throw new RelationAlreadyExists(table.name(), message);

                        }
                        checkVersionCompatibility(
                            table.name().fqn(),
                            state.nodes().getMinNodeVersion(),
                            table.settings()
                        );

                        for (Settings settings : publisherMetadata.getIndices(table.name(), List.of(), false, IndexMetadata::getSettings)) {
                            checkVersionCompatibility(
                                table.name().fqn(),
                                state.nodes().getMinNodeVersion(),
                                settings
                            );
                        }
                    }
                    return submitClusterStateTask(clusterService, request, response);
                }
            );
    }

    private static void checkVersionCompatibility(String tableFqn, Version subscriberMinNodeVersion, Settings settings) {
        Version publishedTableVersion = settings.getAsVersion(IndexMetadata.SETTING_VERSION_CREATED, null);
        assert publishedTableVersion != null : "All published tables must have version created setting";
        if (subscriberMinNodeVersion.beforeMajorMinor(publishedTableVersion)) {
            throw new IllegalStateException(String.format(
                Locale.ENGLISH,
                "One of the published tables has version higher than subscriber's minimal node version." +
                " Table=%s, Table-Version=%s, Local-Minimal-Version: %s",
                tableFqn,
                publishedTableVersion,
                subscriberMinNodeVersion
            ));
        }
    }

    private static CompletableFuture<AcknowledgedResponse> submitClusterStateTask(ClusterService clusterService,
                                                                                  CreateSubscriptionRequest request,
                                                                                  PublicationsStateAction.Response publicationsStateResponse) {

        AckedClusterStateUpdateTask<AcknowledgedResponse> task = new AckedClusterStateUpdateTask<>(request) {
            @Override
            public ClusterState execute(ClusterState currentState) throws Exception {
                Metadata currentMetadata = currentState.metadata();
                Metadata.Builder mdBuilder = Metadata.builder(currentMetadata);

                var oldMetadata = (SubscriptionsMetadata) mdBuilder.getCustom(SubscriptionsMetadata.TYPE);
                if (oldMetadata != null && oldMetadata.subscription().containsKey(request.name())) {
                    throw new SubscriptionAlreadyExistsException(request.name());
                }

                HashMap<RelationName, Subscription.RelationState> relations = new HashMap<>();
                Metadata publisherMetadata = publicationsStateResponse.metadata();
                for (RelationMetadata.Table table : publisherMetadata.relations(RelationMetadata.Table.class)) {
                    relations.put(
                        table.name(),
                        new Subscription.RelationState(Subscription.State.INITIALIZING, null)
                    );
                }

                Subscription subscription = new Subscription(
                    request.owner(),
                    request.connectionInfo(),
                    request.publications(),
                    request.settings(),
                    relations
                );


                var newMetadata = SubscriptionsMetadata.newInstance(oldMetadata);
                newMetadata.subscription().put(request.name(), subscription);
                assert !newMetadata.equals(oldMetadata) : "must not be equal to guarantee the cluster change action";
                mdBuilder.putCustom(SubscriptionsMetadata.TYPE, newMetadata);

                return ClusterState.builder(currentState).metadata(mdBuilder).build();
            }

            @Override
            protected AcknowledgedResponse newResponse(boolean acknowledged) {
                return new AcknowledgedResponse(acknowledged);
            }
        };

        clusterService.submitStateUpdateTask(CREATE_SUBSCRIPTION_SOURCE, task);
        return task.completionFuture();
    }

    @Override
    public ClusterState updateSubscription(ClusterState currentState, String subscriptionName, Subscription subscription) {
        return UpdateSubscriptionAction.update(currentState, subscriptionName, subscription);
    }

    @Override
    public ClusterState dropSubscription(ClusterState currentState, DropSubscriptionRequest request) {
        Metadata currentMetadata = currentState.metadata();
        Metadata.Builder mdBuilder = Metadata.builder(currentMetadata);

        SubscriptionsMetadata oldMetadata = (SubscriptionsMetadata) mdBuilder.getCustom(SubscriptionsMetadata.TYPE);
        if (oldMetadata != null && oldMetadata.subscription().containsKey(request.name())) {

            SubscriptionsMetadata newMetadata = SubscriptionsMetadata.newInstance(oldMetadata);
            var subscription = newMetadata.subscription().remove(request.name());
            assert !newMetadata.equals(oldMetadata) : "must not be equal to guarantee the cluster change action";
            mdBuilder.putCustom(SubscriptionsMetadata.TYPE, newMetadata);

            return DropSubscriptionAction.removeSubscriptionSetting(subscription.relations().keySet(), currentState, mdBuilder);
        } else if (request.ifExists() == false) {
            throw new SubscriptionUnknownException(request.name());
        }

        return currentState;
    }

    // todo check dependency on PublicationsStateAction
    @Override
    public PublicationsStateAction.Response publicationsState(ClusterState state,
                                                              PublicationsStateAction.Request request,
                                                              Roles roles) {
        // Ensure subscribing user was not dropped after remote connection was established on another side.
        // Subscribing users must be checked on a publisher side as they belong to the publishing cluster.
        Role subscriber = roles.findUser(request.subscribingUserName());
        if (subscriber == null) {
            throw new IllegalStateException(
                String.format(
                    Locale.ENGLISH, "Cannot build publication state, subscribing user '%s' was not found.",
                    request.subscribingUserName()
                )
            );
        }

        PublicationsMetadata publicationsMetadata = state.metadata().custom(PublicationsMetadata.TYPE);
        if (publicationsMetadata == null) {
            PUBLICATIONS_STATE_LOGGER.trace("No publications found on remote cluster.");
            throw new IllegalStateException("Cannot build publication state, no publications found");
        }

        Metadata.Builder metadataBuilder = Metadata.builder(state.metadata().currentMaxTableOid());
        List<String> unknownPublications = new ArrayList<>();
        for (var publicationName : request.publications()) {
            var publication = publicationsMetadata.publications().get(publicationName);
            if (publication == null) {
                unknownPublications.add(publicationName);
                continue;
            }

            // Publication owner cannot be null as we ensure that users who own publication cannot be dropped.
            // Also, before creating publication or subscription we check that owner was not dropped right before creation.
            Role publicationOwner = roles.findUser(publication.owner());
            publication.resolveCurrentRelations(
                state,
                roles,
                publicationOwner,
                subscriber,
                publicationName,
                metadataBuilder
            );
        }
        return new PublicationsStateAction.Response(metadataBuilder.build(), unknownPublications);
    }

    // todo check dependency on ShardChangesAction
    @Override
    public void shardChanges(ShardChangesAction.Request request,
                             ShardId shardId,
                             IndicesService indicesService,
                             ClusterService clusterService,
                             ThreadPool threadPool,
                             ActionListener<ShardChangesAction.Response> listener) {
        var indexShard = indicesService.indexServiceSafe(shardId.getIndex()).getShard(shardId.id());
        final SeqNoStats seqNoStats = indexShard.seqNoStats();
        if (seqNoStats.getGlobalCheckpoint() < request.fromSeqNo()) {
            // There are no new operations to sync. Do a long poll and wait for GlobalCheckpoint to advance. If
            // the checkpoint doesn't advance by the timeout this throws an ESTimeoutException which the caller
            // should catch and start a new poll.

            if (SHARD_CHANGES_LOGGER.isTraceEnabled()) {
                SHARD_CHANGES_LOGGER.trace("[{}] Waiting for globalCheckpoint to advance from {} to {}",
                             shardId,
                             seqNoStats.getGlobalCheckpoint(),
                             request.fromSeqNo()
                );
            }

            indexShard.addGlobalCheckpointListener(
                request.fromSeqNo(),
                new GlobalCheckpointListener() {

                    @Override
                    public Executor executor() {
                        return threadPool.executor(ThreadPool.Names.LISTENER);
                    }

                    @Override
                    public void accept(long globalCheckpoint, Exception e) {
                        if (globalCheckpoint != UNASSIGNED_SEQ_NO) {
                            // At this point indexShard.lastKnownGlobalCheckpoint  has advanced but it may not yet have been synced
                            // to the translog, which means we can't return those changes. Return to the caller to retry.
                            // TODO: Figure out a better way to wait for the global checkpoint to be synced to the translog
                            if (globalCheckpoint < request.fromSeqNo()) {
                                assert globalCheckpoint >
                                    indexShard.getLastSyncedGlobalCheckpoint() : "Checkpoint didn't advance at all";
                                listener.onFailure(new ElasticsearchTimeoutException("global checkpoint not synced."));
                                return;
                            }
                            readShardChangesAsync(request, shardId, indicesService, clusterService, threadPool, listener);
                        } else {
                            assert e != null : "Exception expected if globalCheckout != " + UNASSIGNED_SEQ_NO;
                            if (e instanceof TimeoutException) {
                                SHARD_CHANGES_LOGGER.trace("Waiting for advanced globalCheckpoint timed out", e);
                                var latestSeqNoStats = indexShard.seqNoStats();
                                var indexService = indicesService.indexServiceSafe(shardId.getIndex());
                                var response = new ShardChangesAction.Response(
                                    List.of(),
                                    request.fromSeqNo(),
                                    indexShard.getMaxSeqNoOfUpdatesOrDeletes(),
                                    latestSeqNoStats.getGlobalCheckpoint(),
                                    indexService.getMetadata().getVersion()
                                );
                                listener.onResponse(response);
                            } else {
                                listener.onFailure(e);
                            }
                        }
                    }
                },
                ShardChangesAction.TransportAction.WAIT_FOR_NEW_OPS_TIMEOUT
            );

        } else {
            readShardChangesAsync(request, shardId, indicesService, clusterService, threadPool, listener);
        }
    }

    private static void readShardChangesAsync(ShardChangesAction.Request request,
                                              ShardId shardId,
                                              IndicesService indicesService,
                                              ClusterService clusterService,
                                              ThreadPool threadPool,
                                              ActionListener<ShardChangesAction.Response> listener) {
        threadPool.executor(ThreadPool.Names.SEARCH).execute(
            ActionRunnable.supply(listener, () -> readShardChanges(request, shardId, indicesService, clusterService))
        );
    }

    private static ShardChangesAction.Response readShardChanges(ShardChangesAction.Request request,
                                                                ShardId shardId,
                                                                IndicesService indicesService,
                                                                ClusterService clusterService) throws IOException {
        var indexService = indicesService.indexServiceSafe(shardId.getIndex());
        var indexShard = indexService.getShard(shardId.id());
        var seqNoStats = indexShard.seqNoStats();
        // At this point globalCheckpoint is at least fromSeqNo
        long toSeqNo = Math.min(seqNoStats.getGlobalCheckpoint(), request.toSeqNo());
        long fromSeqNo = request.fromSeqNo();

        List<Translog.Operation> ops = new ArrayList<>();

        // TODO: read changes from translog, see org.opensearch.replication.seqno.RemoteClusterTranslogService

        if (SHARD_CHANGES_LOGGER.isTraceEnabled()) {
            SHARD_CHANGES_LOGGER.info("[{}] Fetching changes from lucene for {} - from:{}, to:{}",
                        shardId,
                        request.shardId(),
                        request.fromSeqNo(),
                        toSeqNo
            );
        }
        var source = "logical-replication";
        try (Translog.Snapshot snapshot = indexShard.newChangesSnapshot(source, fromSeqNo, toSeqNo, true, false)) {
            var op = snapshot.next();
            while (op != null) {
                ops.add(op);
                op = snapshot.next();
            }
        } catch (MissingHistoryOperationsException e) {
            final Collection<RetentionLease> retentionLeases = indexShard.getRetentionLeases().leases();
            final String message = "Operations are no longer available for replicating. " +
                                   "Existing retention leases [" + retentionLeases + "]; maybe increase the retention lease period setting " +
                                   "[" + IndexSettings.INDEX_SOFT_DELETES_RETENTION_LEASE_PERIOD_SETTING.getKey() + "]?";
            RelationMetadata relation = clusterService.state().metadata().getRelation(shardId.getIndexUUID());
            RelationName relationName = relation == null
                ? RelationName.fromIndexName(shardId.getIndexName())
                : relation.name();
            throw new MissingShardOperationsException(relationName, message);
        }

        return new ShardChangesAction.Response(
            ops,
            fromSeqNo,
            indexShard.getMaxSeqNoOfUpdatesOrDeletes(),
            seqNoStats.getGlobalCheckpoint(),
            indexService.getMetadata().getVersion()
        );
    }

    // todo check dependency on GetStoreMetadataAction
    @Override
    public void storeMetadata(GetStoreMetadataAction.Request request,
                              PublisherRestoreService publisherRestoreService,
                              ActionListener<GetStoreMetadataAction.Response> listener) {
        if (STORE_METADATA_LOGGER.isTraceEnabled()) {
            STORE_METADATA_LOGGER.trace("Processing request: " + request.toString());
        }
        publisherRestoreService.createRestoreContext(
            request.restoreUUID(),
            request,
            context -> listener.onResponse(new GetStoreMetadataAction.Response(context.metadataSnapshot())),
            listener::onFailure
        );
    }

    @Override
    public GetFileChunkAction.Response fileChunk(GetFileChunkAction.Request request,
                                                 ShardId shardId,
                                                 IndicesService indicesService,
                                                 PublisherRestoreService publisherRestoreService) throws IOException {
        var indexShard = indicesService.indexServiceSafe(shardId.getIndex()).getShard(shardId.id());
        var store = indexShard.store();
        var buffer = new byte[request.length()];
        var bytesRead = 0;

        store.incRef();
        var fileMetadata = request.storeFileMetadata();
        try (var currentInput = publisherRestoreService.openInputStream(
            request.restoreUUID(), request, fileMetadata.name(), fileMetadata.length())) {
            var offset = request.offset();
            if (offset < fileMetadata.length()) {
                currentInput.skip(offset);
                bytesRead = currentInput.read(buffer);
            }
        } finally {
            store.decRef();
        }

        return new GetFileChunkAction.Response(
            request.storeFileMetadata(),
            request.offset(),
            new BytesArray(buffer, 0, bytesRead)
        );
    }

    @Override
    public AcknowledgedResponse releasePublisherResources(ReleasePublisherResourcesAction.Request request,
                                                          ShardId shardId,
                                                          PublisherRestoreService publisherRestoreService) {
        if (RELEASE_RESOURCES_LOGGER.isDebugEnabled()) {
            RELEASE_RESOURCES_LOGGER.debug("Releasing resources for {} with restore-id as {}", shardId, request.restoreUUID());
        }
        publisherRestoreService.removeRestoreContext(request.restoreUUID());
        return new AcknowledgedResponse(true);
    }

    @VisibleForTesting
    static Publication updatePublication(TransportAlterPublication.Request request,
                                         Metadata currentMetadata,
                                         Publication oldPublication) {
        // Ensure tables exists
        for (var relation : request.tables()) {
            if (currentMetadata.getRelation(relation) == null) {
                throw new RelationUnknown(relation);
            }
        }

        HashSet<RelationName> tables = new HashSet<>();
        switch (request.operation()) {
            case SET -> tables = new HashSet<>(request.tables());
            case ADD -> {
                tables.addAll(oldPublication.tables());
                tables.addAll(request.tables());
            }
            case DROP -> oldPublication.tables().stream()
                .filter(relationName -> request.tables().contains(relationName) == false)
                .forEach(tables::add);
            default ->
                throw new UnsupportedOperationException(
                    "Alter publication operation '" + request.operation() + "' is not supported"
                );
        }
        return new Publication(oldPublication.owner(), oldPublication.isForAllTables(), new ArrayList<>(tables));
    }
}
