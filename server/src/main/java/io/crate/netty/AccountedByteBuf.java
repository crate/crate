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

package io.crate.netty;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.ScatteringByteChannel;
import java.nio.charset.Charset;

import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.monitor.jvm.JvmInfo;

import io.crate.data.breaker.RamAccounting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.WrappedByteBuf;

public class AccountedByteBuf {

    public static final long SINGLE_DIRECT_BUF_LIMIT = (long) (JvmInfo.jvmInfo().getDirectMemorySize() * 0.60);

    private AccountedByteBuf() {}

    public static ByteBuf of(ByteBuf delegate, RamAccounting ramAccounting) {
        if (delegate.isDirect()) {
            return new AccountedDirectByteBuf(delegate);
        }
        return new AccountedHeapByteBuf(delegate, ramAccounting);
    }

    /// Accounts the growth of a buffer's capacity in a {@link RamAccounting} and closes it once the
    /// buffer is deallocated. The initial capacity is not accounted, callers account it if needed.
    ///
    /// - Growth is accounted after each method that can grow the buffer ({@code write*}, {@code ensureWritable},
    ///   {@code capacity(int)}) returns, by comparing the capacity of the root buffer with the accounted capacity.
    ///   If accounting the growth trips the circuit breaker, the buffer has already grown, and the bytes are
    ///   returned once the buffer is released by its owner.
    /// - Derived buffers (slices, duplicates, swapped or read-only views) are wrapped as well and share
    ///   the accounting, so the bytes are returned no matter through which view the last reference is released.
    /// - Retained derived buffers of pooled buffers have their own reference count. Releasing one to 0 drops
    ///   a single reference of the underlying buffer, so the bytes are returned only once the root buffer's
    ///   reference count reaches 0.
    /// - {@link io.netty.buffer.CompositeByteBuf} consolidation copies the components into a new, unaccounted
    ///   buffer and releases the components, which returns their bytes. For HTTP requests the copy is
    ///   bounded by {@code http.max_content_length} like any uncompressed request.
    public static final class AccountedHeapByteBuf extends WrappedByteBuf {

        private final Accounting accounting;

        /// Shared by the root buffer and all buffers derived from it.
        private static final class Accounting {

            private final ByteBuf root;
            private final RamAccounting ramAccounting;
            private int accountedCapacity;

            private Accounting(ByteBuf root, RamAccounting ramAccounting) {
                this.root = root;
                this.ramAccounting = ramAccounting;
                this.accountedCapacity = root.capacity();
            }

            private void accountGrowth() {
                int capacity = root.capacity();
                int delta = capacity - accountedCapacity;
                if (delta > 0) {
                    // Updated first: if the breaker trips, the buffer is released by its owner, which closes the accounting
                    accountedCapacity = capacity;
                    ramAccounting.addBytes(delta);
                }
            }

            private void maybeRelease() {
                if (root.refCnt() == 0) {
                    // Safe to call multiple times, prevents from accounting bytes after release.
                    ramAccounting.close();
                }
            }
        }

        private AccountedHeapByteBuf(ByteBuf buf, RamAccounting ramAccounting) {
            this(buf, new Accounting(buf, ramAccounting));
        }

        private AccountedHeapByteBuf(ByteBuf buf, Accounting accounting) {
            super(buf);
            this.accounting = accounting;
        }

        RamAccounting ramAccounting() {
            return accounting.ramAccounting;
        }

        private ByteBuf grown(ByteBuf result) {
            accounting.accountGrowth();
            return result == buf ? this : result;
        }

        private int grown(int result) {
            accounting.accountGrowth();
            return result;
        }

        @Override
        public ByteBuf capacity(int newCapacity) {
            return grown(super.capacity(newCapacity));
        }

        @Override
        public ByteBuf ensureWritable(int minWritableBytes) {
            return grown(super.ensureWritable(minWritableBytes));
        }

        @Override
        public int ensureWritable(int minWritableBytes, boolean force) {
            return grown(super.ensureWritable(minWritableBytes, force));
        }

        @Override
        public ByteBuf writeBoolean(boolean value) {
            return grown(super.writeBoolean(value));
        }

        @Override
        public ByteBuf writeByte(int value) {
            return grown(super.writeByte(value));
        }

        @Override
        public ByteBuf writeShort(int value) {
            return grown(super.writeShort(value));
        }

        @Override
        public ByteBuf writeShortLE(int value) {
            return grown(super.writeShortLE(value));
        }

        @Override
        public ByteBuf writeMedium(int value) {
            return grown(super.writeMedium(value));
        }

        @Override
        public ByteBuf writeMediumLE(int value) {
            return grown(super.writeMediumLE(value));
        }

        @Override
        public ByteBuf writeInt(int value) {
            return grown(super.writeInt(value));
        }

        @Override
        public ByteBuf writeIntLE(int value) {
            return grown(super.writeIntLE(value));
        }

        @Override
        public ByteBuf writeLong(long value) {
            return grown(super.writeLong(value));
        }

        @Override
        public ByteBuf writeLongLE(long value) {
            return grown(super.writeLongLE(value));
        }

        @Override
        public ByteBuf writeChar(int value) {
            return grown(super.writeChar(value));
        }

        @Override
        public ByteBuf writeFloat(float value) {
            return grown(super.writeFloat(value));
        }

        @Override
        public ByteBuf writeDouble(double value) {
            return grown(super.writeDouble(value));
        }

        @Override
        public ByteBuf writeBytes(ByteBuf src) {
            return grown(super.writeBytes(src));
        }

        @Override
        public ByteBuf writeBytes(ByteBuf src, int length) {
            return grown(super.writeBytes(src, length));
        }

        @Override
        public ByteBuf writeBytes(ByteBuf src, int srcIndex, int length) {
            return grown(super.writeBytes(src, srcIndex, length));
        }

        @Override
        public ByteBuf writeBytes(byte[] src) {
            return grown(super.writeBytes(src));
        }

        @Override
        public ByteBuf writeBytes(byte[] src, int srcIndex, int length) {
            return grown(super.writeBytes(src, srcIndex, length));
        }

        @Override
        public ByteBuf writeBytes(ByteBuffer src) {
            return grown(super.writeBytes(src));
        }

        @Override
        public int writeBytes(InputStream in, int length) throws IOException {
            return grown(super.writeBytes(in, length));
        }

        @Override
        public int writeBytes(ScatteringByteChannel in, int length) throws IOException {
            return grown(super.writeBytes(in, length));
        }

        @Override
        public int writeBytes(FileChannel in, long position, int length) throws IOException {
            return grown(super.writeBytes(in, position, length));
        }

        @Override
        public ByteBuf writeZero(int length) {
            return grown(super.writeZero(length));
        }

        @Override
        public int writeCharSequence(CharSequence sequence, Charset charset) {
            return grown(super.writeCharSequence(sequence, charset));
        }

        private ByteBuf derived(ByteBuf derived) {
            return new AccountedHeapByteBuf(derived, accounting);
        }

        @Override
        public boolean release() {
            boolean released = super.release();
            accounting.maybeRelease();
            return released;
        }

        @Override
        public boolean release(int decrement) {
            boolean released = super.release(decrement);
            accounting.maybeRelease();
            return released;
        }

        @Override
        public ByteBuf order(ByteOrder endianness) {
            // CompositeByteBuf keeps and releases `buf.order(BIG_ENDIAN)`, so this must not expose the wrapped buffer
            if (endianness == order()) {
                return this;
            }
            return derived(super.order(endianness));
        }

        @Override
        public ByteBuf slice() {
            return derived(super.slice());
        }

        @Override
        public ByteBuf slice(int index, int length) {
            return derived(super.slice(index, length));
        }

        @Override
        public ByteBuf readSlice(int length) {
            return derived(super.readSlice(length));
        }

        @Override
        public ByteBuf retainedSlice() {
            return derived(super.retainedSlice());
        }

        @Override
        public ByteBuf retainedSlice(int index, int length) {
            return derived(super.retainedSlice(index, length));
        }

        @Override
        public ByteBuf readRetainedSlice(int length) {
            return derived(super.readRetainedSlice(length));
        }

        @Override
        public ByteBuf duplicate() {
            return derived(super.duplicate());
        }

        @Override
        public ByteBuf retainedDuplicate() {
            return derived(super.retainedDuplicate());
        }

        @Override
        public ByteBuf asReadOnly() {
            return derived(super.asReadOnly());
        }
    }

    /**
     * Doesn't allow a single buffer to grow more than 60% of total direct memory.
     * We can't use ByteBufAllocatorMetric.usedDirectMemory() to check total direct memory usage
     * as it doesn't return precise results for big allocations (big result sets), see https://github.com/netty/netty/issues/16068.
     */
    static class AccountedDirectByteBuf extends WrappedByteBuf {
        private long usedBytes = 0;

        protected AccountedDirectByteBuf(ByteBuf buf) {
            super(buf);
        }

        @Override
        public ByteBuf writeBytes(byte[] src, int srcIndex, int length) {
            if (usedBytes + length > SINGLE_DIRECT_BUF_LIMIT) {
                throw new CircuitBreakingException(length, usedBytes + length, SINGLE_DIRECT_BUF_LIMIT, "result-buffer");
            }
            try {
                usedBytes += length;
                return buf.writeBytes(src, srcIndex, length);
            } catch (OutOfMemoryError error) {
                // writeBytes call will not leave a buffer in an inconsistent state (see issue linked above).
                // It's safe to catch OOM as a last resort and re-throw it as a CBE.
                throw new CircuitBreakingException(length, usedBytes + length, SINGLE_DIRECT_BUF_LIMIT, "result-buffer");
            }
        }
    }
}
