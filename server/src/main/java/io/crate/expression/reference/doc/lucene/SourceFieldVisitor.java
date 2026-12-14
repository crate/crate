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

package io.crate.expression.reference.doc.lucene;

import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.StoredFieldVisitor;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;

import io.crate.metadata.doc.SysColumns;

public class SourceFieldVisitor extends StoredFieldVisitor {

    protected boolean done = false;
    protected BytesReference source;

    SourceFieldVisitor() {
    }

    @Override
    public Status needsField(FieldInfo fieldInfo) {
        if (fieldInfo.name.equals(SysColumns.Source.NAME)) {
            done = true;
            return Status.YES;
        }
        return done ? Status.STOP : Status.NO;
    }

    @Override
    public void binaryField(FieldInfo fieldInfo, byte[] value) {
        assert SysColumns.Source.NAME.equals(fieldInfo.name) : "Must only receive a source field";
        source = new BytesArray(value);
    }

    public void reset() {
        done = false;
        source = null;
    }

    public BytesReference source() {
        return source;
    }

    static class Static extends SourceFieldVisitor {

        public Static(BytesReference staticSource) {
            this.source = staticSource;
            this.done = true;
        }

        @Override
        public void binaryField(FieldInfo fieldInfo, byte[] value) {
        }

        @Override
        public Status needsField(FieldInfo fieldInfo) {
            return Status.STOP;
        }

        @Override
        public void reset() {
        }

        @Override
        public String toString() {
            return "SourceFieldVisitor.Static{" + source.utf8ToString() + "}";
        }
    }
}
