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

package io.crate.opendal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.apache.opendal.AsyncExecutor;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.OpenDALException.Code;
import org.apache.opendal.Operator;
import org.apache.opendal.ServiceConfig;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class OpenDALBlobContainerTest extends ESTestCase {

    private AsyncExecutor executor;

    @Before
    public void setup() {
        executor = AsyncExecutor.createTokioExecutor(1);
    }

    @After
    public void teardown() {
        executor.close();
    }

    @Test
    public void test_blobExists_returns_false_on_not_found() throws Exception {
        Operator operator = mock(Operator.class);
        when(operator.stat("file1.txt")).thenThrow(new OpenDALException(Code.NotFound, "not found"));
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThat(container.blobExists("file1.txt")).isFalse();
    }

    @Test
    public void test_blobExists_wraps_non_not_found_stat_failures_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        when(operator.stat("file1.txt")).thenThrow(failure);
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(() -> container.blobExists("file1.txt"))
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_readBlob_wraps_operator_failure_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        when(operator.createInputStream("dummy")).thenThrow(failure);
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(() -> container.readBlob("dummy"))
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_writeBlob_wraps_operator_failure_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        when(operator.createOutputStream("dummy", 1024)).thenThrow(failure);
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(() -> container.writeBlob("dummy", null, 1024, false))
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_delete_wraps_operator_failure_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        doThrow(failure).when(operator).removeAll("");
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(container::delete)
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_deleteBlobsIgnoringIfNotExists_wraps_operator_failure_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        doThrow(failure).when(operator).removeAll("dummy");
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(() -> container.deleteBlobsIgnoringIfNotExists(List.of("dummy")))
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_children_wraps_operator_failure_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        when(operator.list("")).thenThrow(failure);
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(container::children)
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_listBlobsByPrefix_wraps_operator_failure_in_IOException() {
        var failure = new OpenDALException(Code.Unexpected, "network failure");
        Operator operator = mock(Operator.class);
        when(operator.list("prefix")).thenThrow(failure);
        OpenDALBlobContainer container = new OpenDALBlobContainer(BlobPath.cleanPath(), operator, 1024);

        assertThatThrownBy(() -> container.listBlobsByPrefix("prefix"))
            .isInstanceOf(IOException.class)
            .cause().isSameAs(failure);
    }

    @Test
    public void test_listBlobsByPrefix_excludes_dirs() throws Exception {
        Path tempDir = createTempDir("test");
        var config = new ServiceConfig() {
            @Override
            public String scheme() {
                return "fs";
            }

            @Override
            public Map<String, String> configMap() {
                return Map.of("root", tempDir.toString());
            }
        };
        try (AsyncOperator asyncOperator = AsyncOperator.of(config, executor);
             Operator operator = asyncOperator.blocking()) {
            BlobPath blobPath = new BlobPath();
            OpenDALBlobContainer container = new OpenDALBlobContainer(blobPath, operator, 1024);
            String blobPrefix = "prefix";

            operator.createDir(blobPrefix + "/dir/");
            try (var out = operator.createOutputStream(blobPrefix + "file1.txt", 1024)) {
                out.write("content".getBytes());
            }

            List<String> blobs = container.listBlobsByPrefix(blobPrefix);
            // Without dir filtering would be ["prefix/", "prefixfile1.txt"]
            assertThat(blobs).containsExactly("prefixfile1.txt");
        }
    }

    /**
     * Tracks a regression in 6.3
     * base_path (if specified), must be trimmed out from the list API response.
     */
    @Test
    public void test_listBlobsByPrefix_trims_out_base_path() throws Exception {
        Path tempDir = createTempDir("test");
        var config = new ServiceConfig() {
            @Override
            public String scheme() {
                return "fs";
            }

            @Override
            public Map<String, String> configMap() {
                return Map.of("root", tempDir.toString());
            }
        };
        try (AsyncOperator asyncOperator = AsyncOperator.of(config, executor);
             Operator operator = asyncOperator.blocking()) {
            String basePath = "base";
            BlobPath blobPath = new BlobPath().add(basePath);
            OpenDALBlobContainer container = new OpenDALBlobContainer(blobPath, operator, 1024);
            String blobPrefix = "prefix";

            // Note that basePase doesn't contain slash.
            // We add it here because BlobPath adds the slash.
            assertThat(blobPath.buildAsString()).isEqualTo("base/");
            try (var out = operator.createOutputStream("base/" + blobPrefix + "file1.txt", 1024)) {
                out.write("content".getBytes());
            }
            List<String> blobs = container.listBlobsByPrefix(blobPrefix);
            assertThat(blobs).containsExactly("prefixfile1.txt");
        }
    }

}
