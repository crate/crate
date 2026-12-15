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

import java.util.function.Supplier;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;

import io.crate.breaker.ConcurrentRamAccounting;
import io.crate.data.breaker.RamAccounting;
import io.crate.netty.AccountedByteBuf;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.CompositeByteBuf;

/// The allocator of HTTP channels. Accounts the capacity of heap buffers in a circuit breaker
/// until they are released, using a {@link RamAccounting} per buffer, see {@link AccountedByteBuf}.
public class AccountingByteBufAllocator implements ByteBufAllocator {

    static final String LABEL = "http_request";

    private final ByteBufAllocator delegate;
    private final Supplier<CircuitBreaker> circuitBreaker;
    private volatile boolean rejected = false;

    public AccountingByteBufAllocator(ByteBufAllocator delegate, Supplier<CircuitBreaker> circuitBreaker) {
        this.delegate = delegate;
        this.circuitBreaker = circuitBreaker;
    }

    public static ByteBufAllocator unaccounted(ByteBufAllocator alloc) {
        if (alloc instanceof AccountingByteBufAllocator accounting) {
            return accounting.delegate;
        }
        return alloc;
    }

    /// Fails all heap allocations until {@link #accept()} is called, without accounting them.
    ///
    /// Used once a request on the channel was rejected, while Netty's decoders finish decoding content
    /// they already received, e.g. the {@code HttpContentDecompressor} finishes decoding when the
    /// channel is closed or the next request starts. This content is discarded anyway, so it must
    /// not trip the circuit breaker again.
    public void reject() {
        rejected = true;
    }

    /// Allows heap allocations again, after {@link #reject()}.
    public void accept() {
        rejected = false;
    }

    private ByteBuf accounted(ByteBuf buf) {
        if (buf.isDirect()) {
            return buf;
        }
        if (rejected) {
            buf.release();
            throw new CircuitBreakingException("[" + LABEL + "] Request was already rejected");
        }
        RamAccounting ramAccounting = new ConcurrentRamAccounting(
            bytes -> circuitBreaker.get().addEstimateBytesAndMaybeBreak(bytes, LABEL),
            bytes -> circuitBreaker.get().addWithoutBreaking(-bytes),
            LABEL,
            0
        );
        try {
            ramAccounting.addBytes(buf.capacity());
        } catch (CircuitBreakingException e) {
            buf.release();
            throw e;
        }
        return AccountedByteBuf.of(buf, ramAccounting);
    }

    @Override
    public ByteBuf buffer() {
        return accounted(delegate.buffer());
    }

    @Override
    public ByteBuf buffer(int initialCapacity) {
        return accounted(delegate.buffer(initialCapacity));
    }

    @Override
    public ByteBuf buffer(int initialCapacity, int maxCapacity) {
        return accounted(delegate.buffer(initialCapacity, maxCapacity));
    }

    @Override
    public ByteBuf ioBuffer() {
        return accounted(delegate.ioBuffer());
    }

    @Override
    public ByteBuf ioBuffer(int initialCapacity) {
        return accounted(delegate.ioBuffer(initialCapacity));
    }

    @Override
    public ByteBuf ioBuffer(int initialCapacity, int maxCapacity) {
        return accounted(delegate.ioBuffer(initialCapacity, maxCapacity));
    }

    @Override
    public ByteBuf heapBuffer() {
        return accounted(delegate.heapBuffer());
    }

    @Override
    public ByteBuf heapBuffer(int initialCapacity) {
        return accounted(delegate.heapBuffer(initialCapacity));
    }

    @Override
    public ByteBuf heapBuffer(int initialCapacity, int maxCapacity) {
        return accounted(delegate.heapBuffer(initialCapacity, maxCapacity));
    }

    @Override
    public ByteBuf directBuffer() {
        return delegate.directBuffer();
    }

    @Override
    public ByteBuf directBuffer(int initialCapacity) {
        return delegate.directBuffer(initialCapacity);
    }

    @Override
    public ByteBuf directBuffer(int initialCapacity, int maxCapacity) {
        return delegate.directBuffer(initialCapacity, maxCapacity);
    }

    @Override
    public CompositeByteBuf compositeBuffer() {
        return delegate.compositeBuffer();
    }

    @Override
    public CompositeByteBuf compositeBuffer(int maxNumComponents) {
        return delegate.compositeBuffer(maxNumComponents);
    }

    @Override
    public CompositeByteBuf compositeHeapBuffer() {
        return delegate.compositeHeapBuffer();
    }

    @Override
    public CompositeByteBuf compositeHeapBuffer(int maxNumComponents) {
        return delegate.compositeHeapBuffer(maxNumComponents);
    }

    @Override
    public CompositeByteBuf compositeDirectBuffer() {
        return delegate.compositeDirectBuffer();
    }

    @Override
    public CompositeByteBuf compositeDirectBuffer(int maxNumComponents) {
        return delegate.compositeDirectBuffer(maxNumComponents);
    }

    @Override
    public boolean isDirectBufferPooled() {
        return delegate.isDirectBufferPooled();
    }

    @Override
    public int calculateNewCapacity(int minNewCapacity, int maxCapacity) {
        return delegate.calculateNewCapacity(minNewCapacity, maxCapacity);
    }
}
