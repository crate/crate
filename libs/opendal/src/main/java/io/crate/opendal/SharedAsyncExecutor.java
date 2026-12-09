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

import java.io.IOException;

import org.apache.opendal.AsyncExecutor;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;


/**
 * Wrapper around OpenDAL AsyncExecutor.
 * Holds a singleton instance and manages its lifecycle.
 */
public class SharedAsyncExecutor implements AutoCloseable {

    private static SharedAsyncExecutor INSTANCE = null;
    private final AsyncExecutor asyncExecutor;

    private int refs = 0;

    public static synchronized SharedAsyncExecutor getInstance(Settings settings) {
        if (INSTANCE == null) {
            INSTANCE = new SharedAsyncExecutor(settings);
        }
        INSTANCE.refs++;
        return INSTANCE;
    }

    private SharedAsyncExecutor(Settings settings) {
        int numOfProcessors = EsExecutors.numberOfProcessors(settings);
        try {
            this.asyncExecutor = AsyncExecutor.createTokioExecutor(numOfProcessors);
        } catch (ExceptionInInitializerError | NoClassDefFoundError | UnsatisfiedLinkError e) {
            throw new IllegalStateException(
                "Unable to load the OpenDAL native library (opendal_java). " +
                "Make sure the JVM is started with -Djava.library.path=<CRATE_HOME>/lib, " +
                "this is done automatically by the bin/crate and bin/crate.bat scripts, " +
                "but must be configured explicitly if CrateDB is launched in a different way " +
                "(e.g. by a service wrapper)",
                e
            );
        }
    }

    public AsyncExecutor asyncExecutor() {
        return asyncExecutor;
    }

    @Override
    public synchronized void close() throws IOException {
        refs--;
        if (refs == 0) {
            INSTANCE = null;
            asyncExecutor.close();
        }
    }
}
