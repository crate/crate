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

package io.crate.replication.logical.plugin;

import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.inject.AbstractModule;
import org.elasticsearch.common.inject.multibindings.MapBinder;

import io.crate.replication.logical.action.DropSubscriptionAction;
import io.crate.replication.logical.action.GetFileChunkAction;
import io.crate.replication.logical.action.GetStoreMetadataAction;
import io.crate.replication.logical.action.PublicationsStateAction;
import io.crate.replication.logical.action.ReleasePublisherResourcesAction;
import io.crate.replication.logical.action.ReplayChangesAction;
import io.crate.replication.logical.action.ShardChangesAction;
import io.crate.replication.logical.action.TransportAlterPublication;
import io.crate.replication.logical.action.TransportCreatePublication;
import io.crate.replication.logical.action.TransportCreateSubscription;
import io.crate.replication.logical.action.TransportDropPublication;
import io.crate.replication.logical.action.UpdateSubscriptionAction;

/**
 * Adds the logical replication actions to the ActionType -> TransportAction map built by
 * {@link org.elasticsearch.action.ActionModule}.
 */
public class LogicalReplicationModule extends AbstractModule {

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void bind(MapBinder<ActionType, TransportAction> binder,
                      ActionType actionType,
                      Class transportAction) {
        bind(transportAction).asEagerSingleton();
        binder.addBinding(actionType).to(transportAction).asEagerSingleton();
    }

    @Override
    protected void configure() {
        @SuppressWarnings("rawtypes")
        MapBinder<ActionType, TransportAction> binder = MapBinder.newMapBinder(binder(), ActionType.class, TransportAction.class);

        bind(binder, TransportCreatePublication.ACTION, TransportCreatePublication.class);
        bind(binder, TransportAlterPublication.ACTION, TransportAlterPublication.class);
        bind(binder, TransportDropPublication.ACTION, TransportDropPublication.class);
        bind(binder, TransportCreateSubscription.ACTION, TransportCreateSubscription.class);
        bind(binder, PublicationsStateAction.INSTANCE, PublicationsStateAction.TransportAction.class);
        bind(binder, UpdateSubscriptionAction.INSTANCE, UpdateSubscriptionAction.TransportAction.class);
        bind(binder, DropSubscriptionAction.INSTANCE, DropSubscriptionAction.TransportAction.class);
        bind(binder, ReleasePublisherResourcesAction.INSTANCE, ReleasePublisherResourcesAction.TransportAction.class);
        bind(binder, GetFileChunkAction.INSTANCE, GetFileChunkAction.TransportAction.class);
        bind(binder, GetStoreMetadataAction.INSTANCE, GetStoreMetadataAction.TransportAction.class);
        bind(binder, ShardChangesAction.INSTANCE, ShardChangesAction.TransportAction.class);
        bind(binder, ReplayChangesAction.INSTANCE, ReplayChangesAction.TransportAction.class);
    }
}
