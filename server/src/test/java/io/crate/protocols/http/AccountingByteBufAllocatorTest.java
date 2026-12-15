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

package io.crate.protocols.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;

import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.junit.After;
import org.junit.Test;

import io.crate.netty.AccountedByteBuf.AccountedHeapByteBuf;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;

public class AccountingByteBufAllocatorTest {

    private static final int DECOMPRESSED_SIZE = 256 * 1024;

    private ChildMemoryCircuitBreaker breaker;
    private EmbeddedChannel channel;

    private void setUp() {
        setUp(-1);
    }

    private void setUp(long limit) {
        breaker = new ChildMemoryCircuitBreaker(
            new BreakerSettings("in_flight_requests", limit),
            new NoneCircuitBreakerService()
        );
        channel = newChannel();
    }

    private EmbeddedChannel newChannel() {
        CircuitBreakingRejectionHandler rejectionHandler = new CircuitBreakingRejectionHandler();
        EmbeddedChannel channel = new EmbeddedChannel(
            rejectionHandler.gate(),
            new RejectableHttpContentDecompressor(0),
            rejectionHandler,
            new RejectableHttpObjectAggregator(Integer.MAX_VALUE)
        );
        channel.config().setAllocator(new AccountingByteBufAllocator(channel.alloc(), () -> breaker));
        return channel;
    }

    private AccountingByteBufAllocator allocator() {
        return new AccountingByteBufAllocator(PooledByteBufAllocator.DEFAULT, () -> breaker);
    }

    @Test
    public void test_heap_buffers_are_accounted_until_released() {
        setUp();
        ByteBuf buf = allocator().heapBuffer(100);
        assertThat(buf).isInstanceOf(AccountedHeapByteBuf.class);
        assertThat(breaker.getUsed()).isEqualTo(buf.capacity());

        buf.release();
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    @Test
    public void test_direct_buffers_are_not_accounted() {
        setUp();
        ByteBuf buf = allocator().directBuffer(100);
        assertThat(buf).isNotInstanceOf(AccountedHeapByteBuf.class);
        assertThat(breaker.getUsed()).isEqualTo(0L);
        buf.release();
    }

    @Test
    public void test_unaccounted_returns_the_delegate() {
        setUp();
        ByteBufAllocator unaccounted = AccountingByteBufAllocator.unaccounted(allocator());
        assertThat(unaccounted).isSameAs(PooledByteBufAllocator.DEFAULT);
        assertThat(AccountingByteBufAllocator.unaccounted(unaccounted)).isSameAs(unaccounted);

        ByteBuf buf = unaccounted.heapBuffer(100);
        assertThat(buf).isNotInstanceOf(AccountedHeapByteBuf.class);
        assertThat(breaker.getUsed()).isEqualTo(0L);
        buf.release();
    }

    @Test
    public void test_growth_is_accounted_and_returned_on_release() {
        setUp();
        ByteBuf buf = allocator().heapBuffer(16);
        buf.writeBytes(new byte[1000]);
        assertThat(buf.capacity()).isGreaterThanOrEqualTo(1000);
        assertThat(breaker.getUsed()).isEqualTo(buf.capacity());

        buf.ensureWritable(10_000, true);
        assertThat(breaker.getUsed()).isEqualTo(buf.capacity());

        buf.release();
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    @Test
    public void test_growth_through_a_duplicate_is_accounted() {
        setUp();
        ByteBuf buf = allocator().heapBuffer(16);
        ByteBuf duplicate = buf.duplicate();
        duplicate.writeZero(1000);
        assertThat(breaker.getUsed()).isEqualTo(buf.capacity());

        buf.release();
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    @Test
    public void test_buffer_is_released_if_the_allocation_trips_the_breaker() {
        setUp(10);
        assertThatThrownBy(() -> allocator().heapBuffer(100))
            .isInstanceOf(CircuitBreakingException.class);
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    @Test
    public void test_bytes_are_returned_on_release_if_growth_trips_the_breaker() {
        setUp(1000);
        ByteBuf buf = allocator().heapBuffer(16);
        assertThatThrownBy(() -> buf.writeZero(10_000))
            .isInstanceOf(CircuitBreakingException.class);
        assertThat(breaker.getUsed()).isEqualTo(16L);

        buf.release();
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    @After
    public void releaseChannel() {
        if (channel != null) {
            channel.finishAndReleaseAll();
        }
    }



    @Test
    public void test_gzip_content_is_accounted_until_the_aggregated_request_is_released() throws Exception {
        setUp();
        assertAccountedUntilReleased(HttpHeaderValues.GZIP, gzip(spaces(DECOMPRESSED_SIZE)));
    }

    @Test
    public void test_x_gzip_content_is_accounted_until_the_aggregated_request_is_released() throws Exception {
        setUp();
        assertAccountedUntilReleased(HttpHeaderValues.X_GZIP, gzip(spaces(DECOMPRESSED_SIZE)));
    }

    @Test
    public void test_deflate_content_is_accounted_until_the_aggregated_request_is_released() throws Exception {
        setUp();
        assertAccountedUntilReleased(HttpHeaderValues.DEFLATE, deflate(spaces(DECOMPRESSED_SIZE)));
    }

    @Test
    public void test_x_deflate_content_is_accounted_until_the_aggregated_request_is_released() throws Exception {
        setUp();
        assertAccountedUntilReleased(HttpHeaderValues.X_DEFLATE, deflate(spaces(DECOMPRESSED_SIZE)));
    }

    @Test
    public void test_concurrent_requests_trip_on_their_combined_usage_and_only_the_tripping_one_is_rejected()
            throws Exception {
        // Each request fits on its own, two in flight at the same time don't
        setUp(DECOMPRESSED_SIZE * 3 / 2);
        HttpContent[] first = chunks(gzip(spaces(DECOMPRESSED_SIZE)), 4);
        HttpContent[] second = chunks(gzip(spaces(DECOMPRESSED_SIZE)), 4);
        EmbeddedChannel otherChannel = newChannel();
        try {
            // The aggregator holds the decompressed content of the first three chunks
            channel.writeInbound(request(HttpHeaderValues.GZIP));
            channel.writeInbound(first[0], first[1], first[2]);
            long usedByFirst = breaker.getUsed();
            assertThat(usedByFirst).isGreaterThanOrEqualTo(DECOMPRESSED_SIZE / 2);

            otherChannel.writeInbound(request(HttpHeaderValues.GZIP));
            otherChannel.writeInbound((Object[]) second);
            otherChannel.checkException();
            FullHttpResponse response = otherChannel.readOutbound();
            assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
            response.release();
            assertThat(otherChannel.isOpen()).isTrue();
            assertThat((Object) otherChannel.readInbound()).isNull();
            for (HttpContent chunk : second) {
                assertThat(chunk.refCnt()).isEqualTo(0);
            }
            // Only the bytes of the rejected request are returned
            assertThat(breaker.getUsed()).isEqualTo(usedByFirst);

            channel.writeInbound(first[3]);
            FullHttpRequest aggregated = channel.readInbound();
            assertThat(aggregated.content().readableBytes()).isEqualTo(DECOMPRESSED_SIZE);
            assertThat(channel.isOpen()).isTrue();
            aggregated.release();
            assertThat(breaker.getUsed()).isEqualTo(0L);
        } finally {
            otherChannel.finishAndReleaseAll();
        }
    }

    @Test
    public void test_identity_content_is_not_accounted() {
        setUp();
        channel.writeInbound(request(null));
        channel.writeInbound((Object[]) chunks("{\"stmt\": \"select 1\"}".getBytes(StandardCharsets.UTF_8), 2));

        FullHttpRequest aggregated = channel.readInbound();
        assertThat(aggregated.content().toString(StandardCharsets.UTF_8)).isEqualTo("{\"stmt\": \"select 1\"}");
        assertThat(breaker.getUsed()).isEqualTo(0L);
        aggregated.release();
    }

    @Test
    public void test_keep_alive_request_is_rejected_and_the_connection_kept_if_the_breaker_trips() throws Exception {
        setUp(DECOMPRESSED_SIZE / 4);
        channel.writeInbound(request(HttpHeaderValues.GZIP));
        // Chunks after the trip are discarded before they are decompressed
        HttpContent[] chunks = chunks(gzip(spaces(DECOMPRESSED_SIZE)), 8);
        channel.writeInbound((Object[]) chunks);
        channel.checkException();
        for (HttpContent chunk : chunks) {
            assertThat(chunk.refCnt()).isEqualTo(0);
        }

        FullHttpResponse response = channel.readOutbound();
        assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
        assertThat(response.headers().contains(HttpHeaderNames.CONNECTION)).isFalse();
        assertThat(response.content().toString(StandardCharsets.UTF_8)).contains(AccountingByteBufAllocator.LABEL);
        response.release();
        assertThat((Object) channel.readOutbound()).isNull();
        assertThat((Object) channel.readInbound()).isNull();
        assertThat(channel.isOpen()).isTrue();
        assertThat(breaker.getUsed()).isEqualTo(0L);
        assertThat(breaker.getTrippedCount()).isEqualTo(1L);

        // The next request on the same connection is decompressed and aggregated again
        assertAccepted(HttpHeaderValues.GZIP, gzip(spaces(DECOMPRESSED_SIZE / 8)), DECOMPRESSED_SIZE / 8);
        assertThat(breaker.getTrippedCount()).isEqualTo(1L);
    }

    @Test
    public void test_request_rejected_while_decompressing_its_last_chunk_keeps_the_connection() throws Exception {
        setUp(DECOMPRESSED_SIZE / 4);
        channel.writeInbound(request(HttpHeaderValues.GZIP));
        HttpContent[] chunks = chunks(gzip(spaces(DECOMPRESSED_SIZE)), 1);
        channel.writeInbound((Object[]) chunks);
        channel.checkException();
        assertThat(chunks[0].refCnt()).isEqualTo(0);

        FullHttpResponse response = channel.readOutbound();
        assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
        response.release();
        assertThat(channel.isOpen()).isTrue();
        assertThat(breaker.getUsed()).isEqualTo(0L);

        assertAccepted(HttpHeaderValues.DEFLATE, deflate(spaces(DECOMPRESSED_SIZE / 8)), DECOMPRESSED_SIZE / 8);
        assertThat(breaker.getTrippedCount()).isEqualTo(1L);
    }

    @Test
    public void test_request_is_rejected_and_the_channel_closed_if_the_breaker_trips_without_keep_alive()
            throws Exception {
        setUp(DECOMPRESSED_SIZE / 4);
        HttpRequest request = request(HttpHeaderValues.GZIP);
        request.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        channel.writeInbound(request);
        HttpContent[] chunks = chunks(gzip(spaces(DECOMPRESSED_SIZE)), 8);
        channel.writeInbound((Object[]) chunks);
        channel.checkException();
        for (HttpContent chunk : chunks) {
            assertThat(chunk.refCnt()).isEqualTo(0);
        }

        FullHttpResponse response = channel.readOutbound();
        assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
        assertThat(response.headers().get(HttpHeaderNames.CONNECTION)).isEqualTo(HttpHeaderValues.CLOSE.toString());
        assertThat(response.content().toString(StandardCharsets.UTF_8)).contains(AccountingByteBufAllocator.LABEL);
        response.release();
        assertThat((Object) channel.readOutbound()).isNull();

        assertThat(channel.isOpen()).isFalse();
        assertThat((Object) channel.readInbound()).isNull();
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    @Test
    public void test_other_exceptions_are_propagated() {
        setUp();
        channel.pipeline().fireExceptionCaught(new DecoderException(new IllegalStateException("dummy")));

        assertThatThrownBy(channel::checkException)
            .isInstanceOf(DecoderException.class)
            .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(channel.isOpen()).isTrue();
    }

    @Test
    public void test_pipelined_request_after_a_rejected_one_is_processed() throws Exception {
        setUp(DECOMPRESSED_SIZE / 4);
        List<Runnable> heldWrites = holdWrites();

        // A second request is already received, e.g. in the same read, when the first one trips the breaker
        HttpContent[] rejectedChunks = chunks(gzip(spaces(DECOMPRESSED_SIZE)), 4);
        HttpRequest pipelined = request(null);
        HttpContent pipelinedContent = new DefaultLastHttpContent(
            Unpooled.copiedBuffer("{\"stmt\": \"select 1\"}", StandardCharsets.UTF_8)
        );
        channel.writeInbound(request(HttpHeaderValues.GZIP));
        channel.writeInbound((Object[]) rejectedChunks);
        channel.writeInbound(pipelined, pipelinedContent);
        channel.checkException();

        FullHttpRequest aggregated = channel.readInbound();
        assertThat(aggregated.content().toString(StandardCharsets.UTF_8)).isEqualTo("{\"stmt\": \"select 1\"}");
        aggregated.release();
        assertThat((Object) channel.readInbound()).isNull();
        assertThat(heldWrites).hasSize(1);

        heldWrites.forEach(Runnable::run);
        FullHttpResponse response = channel.readOutbound();
        assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
        response.release();
        assertThat(channel.isOpen()).isTrue();
        for (HttpContent chunk : rejectedChunks) {
            assertThat(chunk.refCnt()).isEqualTo(0);
        }
        assertThat(breaker.getUsed()).isEqualTo(0L);
        assertThat(breaker.getTrippedCount()).isEqualTo(1L);
    }

    @Test
    public void test_exceptions_after_a_rejection_are_not_propagated() {
        setUp();
        List<Runnable> heldWrites = holdWrites();
        channel.pipeline().fireExceptionCaught(new DecoderException(new CircuitBreakingException("dummy")));
        channel.pipeline().fireExceptionCaught(new DecoderException(new IllegalStateException("CRC mismatch")));
        channel.checkException();

        heldWrites.forEach(Runnable::run);
        assertThat(channel.isOpen()).isFalse();
        FullHttpResponse response = channel.readOutbound();
        assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
        response.release();
        assertThat((Object) channel.readOutbound()).isNull();
    }

    @Test
    public void test_circuit_breaking_exception_is_found_in_the_cause_chain() {
        setUp();
        channel.pipeline().fireExceptionCaught(
            new DecoderException(new DecoderException(new CircuitBreakingException("dummy")))
        );

        FullHttpResponse response = channel.readOutbound();
        assertThat(response.status()).isEqualTo(HttpResponseStatus.TOO_MANY_REQUESTS);
        response.release();
        assertThat(channel.isOpen()).isFalse();
    }

    private static byte[] spaces(int size) {
        byte[] data = new byte[size];
        Arrays.fill(data, (byte) ' ');
        return data;
    }

    private static byte[] gzip(byte[] data) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
            gzip.write(data);
        }
        return out.toByteArray();
    }

    private static byte[] deflate(byte[] data) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (DeflaterOutputStream deflate = new DeflaterOutputStream(out)) {
            deflate.write(data);
        }
        return out.toByteArray();
    }

    private static HttpRequest request(CharSequence contentEncoding) {
        HttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/_sql");
        if (contentEncoding != null) {
            request.headers().set(HttpHeaderNames.CONTENT_ENCODING, contentEncoding);
        }
        return request;
    }

    /// Splits the content into chunks, like the HttpRequestDecoder does.
    private static HttpContent[] chunks(byte[] content, int numChunks) {
        HttpContent[] chunks = new HttpContent[numChunks];
        int chunkSize = (content.length + numChunks - 1) / numChunks;
        for (int i = 0; i < numChunks; i++) {
            int from = Math.min(i * chunkSize, content.length);
            int to = Math.min(from + chunkSize, content.length);
            ByteBuf buf = Unpooled.copiedBuffer(content, from, to - from);
            chunks[i] = i == numChunks - 1 ? new DefaultLastHttpContent(buf) : new DefaultHttpContent(buf);
        }
        return chunks;
    }

    private void assertAccountedUntilReleased(CharSequence contentEncoding, byte[] content) {
        channel.writeInbound(request(contentEncoding));
        channel.writeInbound((Object[]) chunks(content, 4));

        FullHttpRequest aggregated = channel.readInbound();
        assertThat(aggregated.content().readableBytes()).isEqualTo(DECOMPRESSED_SIZE);
        assertThat(breaker.getUsed()).isGreaterThanOrEqualTo(DECOMPRESSED_SIZE);

        aggregated.release();
        assertThat(breaker.getUsed()).isEqualTo(0L);
    }

    private void assertAccepted(CharSequence contentEncoding, byte[] content, int decompressedSize) {
        channel.writeInbound(request(contentEncoding));
        channel.writeInbound((Object[]) chunks(content, 4));
        channel.checkException();

        FullHttpRequest aggregated = channel.readInbound();
        assertThat(aggregated.content().readableBytes()).isEqualTo(decompressedSize);
        aggregated.release();
        assertThat(breaker.getUsed()).isEqualTo(0L);
        assertThat((Object) channel.readOutbound()).isNull();
    }

    /// Holds back writes, so the channel isn't closed right after the rejection, like on a real socket.
    /// Run the returned writes to complete them.
    private List<Runnable> holdWrites() {
        List<Runnable> heldWrites = new ArrayList<>();
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                heldWrites.add(() -> ctx.writeAndFlush(msg, promise));
            }
        });
        return heldWrites;
    }
}
