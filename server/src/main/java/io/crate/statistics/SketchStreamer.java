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

package io.crate.statistics;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.datasketches.common.ArrayOfItemsSerDe;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.jspecify.annotations.Nullable;

import io.crate.Streamer;

public class SketchStreamer<T> extends ArrayOfItemsSerDe<T> {

    private final Streamer<T> streamer;
    @Nullable
    private final Class<T> clazz;

    public SketchStreamer(Streamer<T> streamer) {
        this(streamer, null);
    }

    public SketchStreamer(Streamer<T> streamer, @Nullable Class<T> clazz) {
        this.streamer = streamer;
        this.clazz = clazz;
    }

    @Override
    public byte[] serializeToByteArray(T item) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            streamer.writeValueTo(out, item);
            return BytesReference.toBytes(out.bytes());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public byte[] serializeToByteArray(T[] items) {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            for (var v : items) {
                streamer.writeValueTo(out, v);
            }
            return out.bytes().toBytesRef().bytes;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public T[] deserializeFromMemorySegment(MemorySegment seg, int numItems) {
        return deserializeFromMemorySegment(seg, 0, numItems);
    }

    @Override
    @SuppressWarnings("unchecked")
    public T[] deserializeFromMemorySegment(MemorySegment mem, long offsetBytes, int numItems) {
        try (MemoryStreamInput in = new MemoryStreamInput(mem.asSlice(offsetBytes))) {
            List<T> values = new ArrayList<>();
            for (int i = 0; i < numItems; i++) {
                values.add(streamer.readValueFrom(in));
            }
            return (T[]) values.toArray(Object[]::new);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public int sizeOf(T item) {
        byte[] bytes = serializeToByteArray(item);
        return bytes.length;
    }

    @Override
    public int sizeOf(MemorySegment mem, long offsetBytes, int numItems) {
        try (MemoryStreamInput in = new MemoryStreamInput(mem.asSlice(offsetBytes))) {
            for (int i = 0; i < numItems; i++) {
                streamer.readValueFrom(in);
            }
            return in.position();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public String toString(T item) {
        return item.toString();
    }

    @Override
    public Class<T> getClassOfT() {
        if (clazz == null) {
            throw new IllegalStateException("getClassOfT requires you to provide `class` to SketchStreamer");
        }
        return clazz;
    }

    private static class MemoryStreamInput extends StreamInput {

        final ByteBuffer buffer;

        private MemoryStreamInput(MemorySegment memory) {
            this.buffer = memory.asByteBuffer();
        }

        int position() {
            return buffer.position();
        }

        @Override
        public byte readByte() throws IOException {
            return this.buffer.get();
        }

        @Override
        public void readBytes(byte[] b, int offset, int len) throws IOException {
            this.buffer.get(b, offset, len);
        }

        @Override
        public void close() throws IOException {

        }

        @Override
        public int read() throws IOException {
            return this.buffer.getInt();
        }

        @Override
        public int available() throws IOException {
            return 0;
        }

        @Override
        protected void ensureCanReadBytes(int length) throws EOFException {

        }
    }
}
