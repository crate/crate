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

import static org.elasticsearch.cluster.AbstractNamedDiffable.readDiffFrom;

import java.util.Collection;
import java.util.List;

import org.elasticsearch.cluster.NamedDiff;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.inject.Module;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.xcontent.NamedXContentRegistry;
import org.elasticsearch.common.xcontent.ParseField;
import org.elasticsearch.plugins.Plugin;

import io.crate.replication.logical.metadata.PublicationsMetadata;
import io.crate.replication.logical.metadata.SubscriptionsMetadata;

public class LogicalReplicationPlugin extends Plugin {

    @Override
    public Collection<Module> createGuiceModules() {
        return List.of(new LogicalReplicationModule());
    }

    @Override
    @SuppressWarnings("deprecation")
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        return List.of(
            new NamedWriteableRegistry.Entry(
                Metadata.Custom.class,
                PublicationsMetadata.TYPE,
                PublicationsMetadata::new
            ),
            new NamedWriteableRegistry.Entry(
                NamedDiff.class,
                PublicationsMetadata.TYPE,
                in -> readDiffFrom(Metadata.Custom.class, PublicationsMetadata.TYPE, in)
            ),
            new NamedWriteableRegistry.Entry(
                Metadata.Custom.class,
                SubscriptionsMetadata.TYPE,
                SubscriptionsMetadata::new
            ),
            new NamedWriteableRegistry.Entry(
                NamedDiff.class,
                SubscriptionsMetadata.TYPE,
                in -> readDiffFrom(Metadata.Custom.class, SubscriptionsMetadata.TYPE, in)
            )
        );
    }

    @Override
    @SuppressWarnings("deprecation")
    public List<NamedXContentRegistry.Entry> getNamedXContent() {
        return List.of(
            new NamedXContentRegistry.Entry(
                Metadata.Custom.class,
                new ParseField(PublicationsMetadata.TYPE),
                PublicationsMetadata::fromXContent
            ),
            new NamedXContentRegistry.Entry(
                Metadata.Custom.class,
                new ParseField(SubscriptionsMetadata.TYPE),
                SubscriptionsMetadata::fromXContent
            )
        );
    }
}
