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
import java.util.List;

import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.single.shard.SingleShardRequest;
import org.elasticsearch.action.support.single.shard.TransportSingleShardAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.routing.ShardsIterator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.inject.Singleton;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.jspecify.annotations.Nullable;

import io.crate.common.unit.TimeValue;
import io.crate.replication.logical.LogicalReplicationProvider;

public class ShardChangesAction extends ActionType<ShardChangesAction.Response> {

    public static final String NAME = "internal:crate:replication/logical/shard/changes";
    public static final ShardChangesAction INSTANCE = new ShardChangesAction();

    public ShardChangesAction() {
        super(NAME);
    }

    @Override
    public Writeable.Reader<Response> getResponseReader() {
        return Response::new;
    }

    @Singleton
    public static class TransportAction extends TransportSingleShardAction<Request, Response> {

        public static final TimeValue WAIT_FOR_NEW_OPS_TIMEOUT = TimeValue.timeValueMinutes(1);

        private final IndicesService indicesService;
        private final LogicalReplicationProvider logicalReplicationProvider;

        @Inject
        public TransportAction(ThreadPool threadPool,
                               ClusterService clusterService,
                               TransportService transportService,
                               IndicesService indicesService,
                               LogicalReplicationProvider logicalReplicationProvider) {
            super(NAME,
                  threadPool,
                  clusterService,
                  transportService,
                  Request::new,
                  ThreadPool.Names.SEARCH);
            this.indicesService = indicesService;
            this.logicalReplicationProvider = logicalReplicationProvider;
            TransportActionProxy.registerProxyAction(transportService, NAME, Response::new);
        }

        @Override
        protected Response shardOperation(Request request, ShardId shardId) throws IOException {
            // todo check if still needed
            throw new UnsupportedOperationException();
        }

        @Override
        protected void asyncShardOperation(Request request,
                                           ShardId shardId,
                                           ActionListener<Response> listener) throws IOException {
            logicalReplicationProvider.shardChanges(request, shardId, indicesService, clusterService, threadPool, listener);
        }

        @Override
        protected Writeable.Reader<Response> getResponseReader() {
            return Response::new;
        }

        @Nullable
        @Override
        protected ShardsIterator shards(ClusterState state, Request request) {
            return shardRoutingTable(state, request.shardId, request.senderVersion)
                .activeInitializingShardsRandomIt();
        }
    }

    public static class Request extends SingleShardRequest {

        private final ShardId shardId;
        private final long fromSeqNo;
        private final long toSeqNo;
        private final Version senderVersion;

        public Request(ShardId shardId, long fromSeqNo, long toSeqNo) {
            super(shardId.getIndex());
            this.shardId = shardId;
            this.fromSeqNo = fromSeqNo;
            this.toSeqNo = toSeqNo;
            senderVersion = Version.CURRENT;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.shardId = new ShardId(in);
            this.fromSeqNo = in.readLong();
            this.toSeqNo = in.readVLong();
            this.senderVersion = in.getVersion();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            shardId.writeTo(out);
            out.writeLong(fromSeqNo);
            out.writeVLong(toSeqNo);
        }

        public ShardId shardId() {
            return shardId;
        }

        public long fromSeqNo() {
            return fromSeqNo;
        }

        public long toSeqNo() {
            return toSeqNo;
        }

        @Override
        public String toString() {
            return "Request{shardId=" + shardId + ", fromSeqNo=" + fromSeqNo + ", toSeqNo=" + toSeqNo + "}";
        }
    }

    public static class Response extends TransportResponse {

        private final List<Translog.Operation> changes;
        private final long fromSeqNo;
        private final long maxSeqNoOfUpdatesOrDeletes;
        private final long lastSyncedGlobalCheckpoint;
        private final long version;

        public Response(List<Translog.Operation> changes,
                        long fromSeqNo,
                        long maxSeqNoOfUpdatesOrDeletes,
                        long lastSyncedGlobalCheckpoint,
                        long version) {
            this.changes = changes;
            this.fromSeqNo = fromSeqNo;
            this.maxSeqNoOfUpdatesOrDeletes = maxSeqNoOfUpdatesOrDeletes;
            this.lastSyncedGlobalCheckpoint = lastSyncedGlobalCheckpoint;
            this.version = version;
        }

        public Response(StreamInput in) throws IOException {
            changes = in.readList(Translog.Operation::readOperation);
            fromSeqNo = in.readVLong();
            maxSeqNoOfUpdatesOrDeletes = in.readLong();
            lastSyncedGlobalCheckpoint = in.readLong();
            version = in.readVLong();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(changes, Translog.Operation::writeOperation);
            out.writeVLong(fromSeqNo);
            out.writeLong(maxSeqNoOfUpdatesOrDeletes);
            out.writeLong(lastSyncedGlobalCheckpoint);
            out.writeVLong(version);
        }

        public List<Translog.Operation> changes() {
            return changes;
        }

        public long fromSeqNo() {
            return fromSeqNo;
        }

        public long maxSeqNoOfUpdatesOrDeletes() {
            return maxSeqNoOfUpdatesOrDeletes;
        }

        public long lastSyncedGlobalCheckpoint() {
            return lastSyncedGlobalCheckpoint;
        }

        public long version() {
            return version;
        }
    }
}
