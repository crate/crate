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

import org.elasticsearch.common.breaker.CircuitBreakingException;

import io.crate.common.exceptions.Exceptions;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;

/// Rejects a request with {@code 429 Too Many Requests} if a {@link CircuitBreakingException} is raised
/// while it's decoded, e.g. by {@link AccountingByteBufAllocator} while the content is decompressed.
///
/// Consists of two handlers sharing the state of the current request:
/// - this handler, added after the {@link RejectableHttpContentDecompressor}, which catches the exception
///   and responds.
/// - the {@link #gate()}, added right before the {@link RejectableHttpContentDecompressor}, which discards
///   the rest of a rejected request, so that it isn't decompressed.
///
/// Once a request is rejected, {@link RequestRejected} is fired through the decompressor and the handlers
/// further down, which release the partially decoded request.
public class CircuitBreakingRejectionHandler extends ChannelInboundHandlerAdapter {

    /// Fired once a request is rejected. Handlers holding a partial request must release it.
    public enum RequestRejected {
        INSTANCE
    }

    private enum State {
        ACCEPTING,
        /// The request was rejected, its remaining content is discarded and the connection kept open.
        DISCARDING,
        /// The request was rejected and the connection is being closed.
        CLOSING
    }

    private final Gate gate = new Gate();
    private State state = State.ACCEPTING;
    private boolean keepAlive = false;
    /// True while the gate passes a message on to the decompressor.
    /// An exception raised meanwhile comes from decompressing the current request.
    private boolean decompressing = false;

    /// The handler to add right before the {@link RejectableHttpContentDecompressor}.
    public ChannelHandler gate() {
        return gate;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (state != State.ACCEPTING) {
            // Decompressed content of the rejected request, received while it was rejected
            ReferenceCountUtil.release(msg);
            return;
        }
        ctx.fireChannelRead(msg);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        if (state == State.CLOSING) {
            // the output dropped by the trip is missing (e.g. a CRC mismatch). The channel is closing anyway.
            return;
        }
        Throwable e = Exceptions.firstCause(cause, CircuitBreakingException.class);
        if (e == null) {
            ctx.fireExceptionCaught(cause);
            return;
        }
        if (state == State.DISCARDING) {
            // Tripped somewhere else while discarding, the request was already answered
            state = State.CLOSING;
            ctx.close();
            rejectAllocations(ctx);
            return;
        }
        // Only a trip while decompressing leaves the HTTP framing intact
        boolean keepConnection = decompressing && keepAlive;
        state = keepConnection ? State.DISCARDING : State.CLOSING;

        FullHttpResponse response = Responses.contentResponse(
            HttpResponseStatus.TOO_MANY_REQUESTS,
            ctx.alloc(),
            e.getMessage() + "\n"
        );
        HttpUtil.setKeepAlive(response, keepConnection);
        ctx.writeAndFlush(response).addListener(
            keepConnection ? ChannelFutureListener.CLOSE_ON_FAILURE : ChannelFutureListener.CLOSE
        );

        // Only after writing the response, which may need heap buffers, e.g. with the JDK's SSL engine
        rejectAllocations(ctx);
        try {
            // The decompressor finishes decoding the rejected request, which must not be accounted
            (gate.ctx == null ? ctx : gate.ctx).fireUserEventTriggered(RequestRejected.INSTANCE);
        } finally {
            if (keepConnection && ctx.alloc() instanceof AccountingByteBufAllocator allocator) {
                allocator.accept();
            }
        }
    }

    private static void rejectAllocations(ChannelHandlerContext ctx) {
        if (ctx.alloc() instanceof AccountingByteBufAllocator allocator) {
            allocator.reject();
        }
    }

    private final class Gate extends ChannelInboundHandlerAdapter {

        private ChannelHandlerContext ctx;

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            this.ctx = ctx;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (state == State.CLOSING) {
                ReferenceCountUtil.release(msg);
                return;
            }
            if (state == State.DISCARDING) {
                if (msg instanceof HttpContent content && !(msg instanceof HttpRequest)) {
                    content.release();
                    if (msg instanceof LastHttpContent) {
                        state = State.ACCEPTING;
                    }
                    return;
                }
                // The next request started without the end of the rejected one, e.g. on a decoding failure
                state = State.ACCEPTING;
            }
            if (msg instanceof HttpRequest request) {
                keepAlive = HttpUtil.isKeepAlive(request);
            }
            decompressing = true;
            try {
                ctx.fireChannelRead(msg);
            } finally {
                decompressing = false;
            }
            if (state == State.DISCARDING && msg instanceof LastHttpContent) {
                // Rejected while decompressing the end of the request, nothing left to discard
                state = State.ACCEPTING;
            }
        }
    }
}
