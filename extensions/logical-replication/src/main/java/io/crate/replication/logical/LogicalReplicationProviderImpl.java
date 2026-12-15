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
import java.util.HashSet;
import java.util.Locale;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;

import io.crate.common.annotations.VisibleForTesting;
import io.crate.exceptions.RelationUnknown;
import io.crate.metadata.RelationMetadata;
import io.crate.metadata.RelationName;
import io.crate.replication.logical.action.CreatePublicationRequest;
import io.crate.replication.logical.action.DropPublicationRequest;
import io.crate.replication.logical.action.TransportAlterPublication;
import io.crate.replication.logical.exceptions.PublicationAlreadyExistsException;
import io.crate.replication.logical.exceptions.PublicationUnknownException;
import io.crate.replication.logical.metadata.Publication;
import io.crate.replication.logical.metadata.PublicationsMetadata;
import io.crate.role.Roles;

public class LogicalReplicationProviderImpl implements LogicalReplicationProvider {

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
