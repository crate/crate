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

package io.crate.protocols.http;

import org.jspecify.annotations.Nullable;

import io.crate.protocols.http.CircuitBreakingRejectionHandler.RequestRejected;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpContentDecompressor;

/// Drops the decoder of a request once it's rejected by the {@link CircuitBreakingRejectionHandler},
/// so the connection can be kept open for the next request.
///
/// The decoder keeps the compressed input it couldn't decompress when the breaker tripped.
/// Discard it, to be able to process the next request on the same connection.
public class RejectableHttpContentDecompressor extends HttpContentDecompressor {

    @Nullable
    private EmbeddedChannel decoder;

    public RejectableHttpContentDecompressor(int maxAllocation) {
        super(maxAllocation);
    }

    @Override
    protected EmbeddedChannel newContentDecoder(String contentEncoding) throws Exception {
        decoder = super.newContentDecoder(contentEncoding);
        return decoder;
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof RequestRejected && decoder != null) {
            EmbeddedChannel rejected = decoder;
            decoder = null;
            try {
                // Releases the left-over input. Finishing a closed decoder again, is a no-op.
                rejected.finishAndReleaseAll();
            } catch (Exception e) {
                // The input is incomplete, or the allocation of the output is rejected. Discard the output.
            }
        }
        super.userEventTriggered(ctx, evt);
    }
}
