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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;

import org.elasticsearch.Version;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.AckedClusterStateUpdateTask;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;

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
import io.crate.replication.logical.action.PublicationsStateAction;
import io.crate.replication.logical.action.TransportAlterPublication;
import io.crate.replication.logical.action.UpdateSubscriptionAction;
import io.crate.replication.logical.exceptions.PublicationAlreadyExistsException;
import io.crate.replication.logical.exceptions.PublicationUnknownException;
import io.crate.replication.logical.exceptions.SubscriptionAlreadyExistsException;
import io.crate.replication.logical.exceptions.SubscriptionUnknownException;
import io.crate.replication.logical.metadata.Publication;
import io.crate.replication.logical.metadata.PublicationsMetadata;
import io.crate.replication.logical.metadata.Subscription;
import io.crate.replication.logical.metadata.SubscriptionsMetadata;
import io.crate.role.Roles;

public class LogicalReplicationProviderImpl implements LogicalReplicationProvider {

    private static final String CREATE_SUBSCRIPTION_SOURCE = "create-subscription";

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
