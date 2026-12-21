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

import java.io.IOException;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.TransportMasterNodeAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import io.crate.common.exceptions.Exceptions;
import io.crate.replication.logical.LogicalReplicationProvider;
import io.crate.replication.logical.LogicalReplicationService;
import io.crate.role.Roles;

public class TransportCreateSubscription extends TransportMasterNodeAction<CreateSubscriptionRequest, AcknowledgedResponse> {

    public static final Action ACTION = new Action();
    private final LogicalReplicationService logicalReplicationService;
    private final Roles roles;
    private final LogicalReplicationProvider logicalReplicationProvider;

    public static class Action extends ActionType<AcknowledgedResponse> {
        private static final String NAME = "internal:crate:replication/logical/subscription/create";

        private Action() {
            super(NAME);
        }
    }

    @Inject
    public TransportCreateSubscription(TransportService transportService,
                                       ClusterService clusterService,
                                       LogicalReplicationService logicalReplicationService,
                                       ThreadPool threadPool,
                                       Roles roles,
                                       LogicalReplicationProvider logicalReplicationProvider) {
        super(ACTION.name(),
              transportService,
              clusterService,
              threadPool,
              CreateSubscriptionRequest::new);
        this.logicalReplicationService = logicalReplicationService;
        this.roles = roles;
        this.logicalReplicationProvider = logicalReplicationProvider;
    }

    @Override
    protected String executor() {
        return ThreadPool.Names.SAME;
    }

    @Override
    protected AcknowledgedResponse read(StreamInput in) throws IOException {
        return new AcknowledgedResponse(in);
    }

    @Override
    protected void masterOperation(CreateSubscriptionRequest request,
                                   ClusterState state,
                                   ActionListener<AcknowledgedResponse> listener) throws Exception {
        logicalReplicationProvider.createSubscription(request, state, roles, logicalReplicationService, clusterService)
            .whenComplete(
                (acknowledgedResponse, err) -> {
                    if (err == null) {
                        listener.onResponse(acknowledgedResponse);
                    } else {
                        listener.onFailure(Exceptions.toException(err));
                    }
                }
            );
    }

    @Override
    protected ClusterBlockException checkBlock(CreateSubscriptionRequest request, ClusterState state) {
        return state.blocks().globalBlockedException(ClusterBlockLevel.METADATA_WRITE);
    }
}
