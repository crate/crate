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

import org.elasticsearch.cluster.ClusterState;

import io.crate.exceptions.UnsupportedFeatureException;
import io.crate.replication.logical.action.CreatePublicationRequest;
import io.crate.replication.logical.action.DropPublicationRequest;
import io.crate.replication.logical.action.TransportAlterPublication;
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

    private static UnsupportedFeatureException unavailable() {
        return new UnsupportedFeatureException("Logical replication is not available in this distribution");
    }
}
