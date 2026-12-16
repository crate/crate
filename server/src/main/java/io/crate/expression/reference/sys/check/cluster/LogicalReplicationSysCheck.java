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

import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.inject.Singleton;

import io.crate.expression.reference.sys.check.AbstractSysCheck;
import io.crate.replication.logical.LogicalReplicationProvider;
import io.crate.replication.logical.UnavailableLogicalReplicationProvider;
import io.crate.replication.logical.metadata.PublicationsMetadata;
import io.crate.replication.logical.metadata.SubscriptionsMetadata;

@Singleton
public class LogicalReplicationSysCheck extends AbstractSysCheck {

    private static final int ID = 7;
    private static final String DESCRIPTION =
        "Publications or subscriptions exist, but logical replication is not available in this distribution." +
        " Existing ones keep working, but new ones can't be created.";

    private final ClusterService clusterService;
    private final LogicalReplicationProvider logicalReplicationProvider;

    @Inject
    public LogicalReplicationSysCheck(ClusterService clusterService,
                                      LogicalReplicationProvider logicalReplicationProvider) {
        super(ID, DESCRIPTION, Severity.LOW);
        this.clusterService = clusterService;
        this.logicalReplicationProvider = logicalReplicationProvider;
    }

    @Override
    public boolean isValid() {
        if (!(logicalReplicationProvider instanceof UnavailableLogicalReplicationProvider)) {
            return true;
        }
        Metadata metadata = clusterService.state().metadata();
        PublicationsMetadata publications = metadata.custom(PublicationsMetadata.TYPE);
        SubscriptionsMetadata subscriptions = metadata.custom(SubscriptionsMetadata.TYPE);
        return (publications == null || publications.publications().isEmpty())
            && (subscriptions == null || subscriptions.subscription().isEmpty());
    }
}
