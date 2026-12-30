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

import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;

import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;

import io.crate.replication.logical.action.CreatePublicationRequest;
import io.crate.replication.logical.action.CreateSubscriptionRequest;
import io.crate.role.Roles;

/// Implements the logic behind some of the logical replication actions.
/// The implementation is loaded via a [ServiceLoader].
/// If the distribution doesn't contain an implementation, then the [UnavailableLogicalReplicationProvider] is used.
public interface LogicalReplicationProvider {

    static LogicalReplicationProvider load() {
        return ServiceLoader.load(LogicalReplicationProvider.class)
            .findFirst()
            .orElseGet(UnavailableLogicalReplicationProvider::new);
    }

    CompletableFuture<AcknowledgedResponse> createPublication(CreatePublicationRequest request,
                                                              Roles roles,
                                                              ClusterService clusterService);

    CompletableFuture<AcknowledgedResponse> createSubscription(CreateSubscriptionRequest request,
                                                               ClusterState state,
                                                               Roles roles,
                                                               LogicalReplicationService logicalReplicationService,
                                                               ClusterService clusterService);
}
