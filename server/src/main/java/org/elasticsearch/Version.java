/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.elasticsearch;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.collect.ImmutableOpenIntMap;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.monitor.jvm.JvmInfo;

import io.crate.common.SuppressForbidden;

@SuppressWarnings("deprecation") // old lucene versions
public class Version implements Comparable<Version> {
    /*
     * The logic for ID is: XXYYZZAA, where XX is major version, YY is minor version, ZZ is revision, and AA is alpha/beta/rc indicator AA
     * values below 25 are for alpha builder (since 5.0), and above 25 and below 50 are beta builds, and below 99 are RC builds, with 99
     * indicating a release the (internal) format of the id is there so we can easily do after/before checks on the id
     *
     */
    private static final int V_EMPTY_ID = 0;
    public static final Version V_EMPTY = new Version(V_EMPTY_ID, 0, false, org.apache.lucene.util.Version.LATEST);
    public static final Version V_3_0_1 = new Version(6_01_04_99, 3_00_01_99, false, Lucene.luceneVersion(7, 1, 0));
    /**
     * Before CrateDB 4.0 we've had ES versions (internalId) and CrateDB (externalId) versions.
     * The internalId is stored in indices, so we keep using it for compatibility.
     *
     * Starting with CrateDB 4.0 we only have a single version, but keep maintaining an internalId for compatibility.
     * This is a static-offset that maps CrateDB (externalId) to internalId.
     *
     * E.g.
     *
     * CrateDB 4.0.0 -> 7.0.0
     *         4.0.1 -> 7.0.1
     *         4.1.3 -> 7.1.3
     *         5.0.3 -> 8.0.3
     *         ...
     */
    private static final int INTERNAL_OFFSET = 3_00_00_00;

    public static final Version V_4_0_0 = new Version(7_00_00_99, false, Lucene.luceneVersion(8, 0, 0));
    public static final Version V_4_0_9 = new Version(7_00_09_99, false, Lucene.luceneVersion(8, 0, 0));

    public static final Version V_4_1_0 = new Version(7_01_00_99, false, Lucene.luceneVersion(8, 4, 0));
    public static final Version V_4_1_8 = new Version(7_01_08_99, false, Lucene.luceneVersion(8, 4, 0));

    public static final Version V_4_2_0 = new Version(7_02_00_99, false, Lucene.luceneVersion(8, 5, 1));
    public static final Version V_4_2_1 = new Version(7_02_01_99, false, Lucene.luceneVersion(8, 5, 1));
    public static final Version V_4_2_4 = new Version(7_02_04_99, false, Lucene.luceneVersion(8, 5, 1));

    public static final Version V_4_3_0 = new Version(7_03_00_99, false, Lucene.luceneVersion(8, 6, 2));
    public static final Version V_4_3_4 = new Version(7_03_04_99, false, Lucene.luceneVersion(8, 6, 2));

    public static final Version V_4_4_0 = new Version(7_04_00_99, false, Lucene.luceneVersion(8, 7, 0));
    public static final Version V_4_4_1 = new Version(7_04_01_99, false, Lucene.luceneVersion(8, 7, 0));
    public static final Version V_4_4_2 = new Version(7_04_02_99, false, Lucene.luceneVersion(8, 7, 0));

    public static final Version V_4_5_0 = new Version(7_05_00_99, false, Lucene.luceneVersion(8, 7, 0));
    public static final Version V_4_5_1 = new Version(7_05_01_99, false, Lucene.luceneVersion(8, 7, 0));
    public static final Version V_4_5_3 = new Version(7_05_03_99, false, Lucene.luceneVersion(8, 7, 0));

    public static final Version V_4_6_0 = new Version(7_06_00_99, false, Lucene.luceneVersion(8, 8, 2));

    public static final Version V_4_7_0 = new Version(7_07_00_99, false, Lucene.luceneVersion(8, 11, 0));
    public static final Version V_4_7_1 = new Version(7_07_01_99, false, Lucene.luceneVersion(8, 11, 0));
    public static final Version V_4_7_2 = new Version(7_07_02_99, false, Lucene.luceneVersion(8, 11, 0));

    public static final Version V_4_8_0 = new Version(7_08_00_99, false, Lucene.luceneVersion(8, 11, 0));
    public static final Version V_4_8_4 = new Version(7_08_04_99, false, Lucene.luceneVersion(8, 11, 0));

    public static final Version V_5_0_0 = new Version(8_00_00_99, false, org.apache.lucene.util.Version.LUCENE_9_2_0);
    public static final Version V_5_0_1 = new Version(8_00_01_99, false, org.apache.lucene.util.Version.LUCENE_9_2_0);
    public static final Version V_5_0_2 = new Version(8_00_02_99, false, org.apache.lucene.util.Version.LUCENE_9_2_0);
    public static final Version V_5_0_3 = new Version(8_00_03_99, false, org.apache.lucene.util.Version.LUCENE_9_2_0);

    public static final Version V_5_1_0 = new Version(8_01_00_99, false, org.apache.lucene.util.Version.LUCENE_9_3_0);
    public static final Version V_5_1_1 = new Version(8_01_01_99, false, org.apache.lucene.util.Version.LUCENE_9_3_0);
    public static final Version V_5_1_2 = new Version(8_01_02_99, false, org.apache.lucene.util.Version.LUCENE_9_3_0);
    public static final Version V_5_1_3 = new Version(8_01_03_99, false, org.apache.lucene.util.Version.LUCENE_9_3_0);
    public static final Version V_5_1_4 = new Version(8_01_04_99, false, org.apache.lucene.util.Version.LUCENE_9_3_0);

    public static final Version V_5_2_0 = new Version(8_02_00_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_1 = new Version(8_02_01_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_2 = new Version(8_02_02_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_3 = new Version(8_02_03_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_4 = new Version(8_02_04_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_5 = new Version(8_02_05_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_6 = new Version(8_02_06_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_7 = new Version(8_02_07_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_8 = new Version(8_02_08_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_9 = new Version(8_02_09_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_10 = new Version(8_02_10_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);
    public static final Version V_5_2_11 = new Version(8_02_11_99, false, org.apache.lucene.util.Version.LUCENE_9_4_2);

    public static final Version V_5_3_0 = new Version(8_03_00_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_1 = new Version(8_03_01_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_2 = new Version(8_03_02_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_3 = new Version(8_03_03_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_4 = new Version(8_03_04_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_5 = new Version(8_03_05_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_6 = new Version(8_03_06_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_7 = new Version(8_03_07_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_8 = new Version(8_03_08_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);
    public static final Version V_5_3_9 = new Version(8_03_09_99, false, org.apache.lucene.util.Version.LUCENE_9_5_0);

    public static final Version V_5_4_0 = new Version(8_04_00_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_1 = new Version(8_04_01_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_2 = new Version(8_04_02_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_3 = new Version(8_04_03_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_4 = new Version(8_04_04_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_5 = new Version(8_04_05_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_6 = new Version(8_04_06_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_7 = new Version(8_04_07_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);
    public static final Version V_5_4_8 = new Version(8_04_08_99, false, org.apache.lucene.util.Version.LUCENE_9_6_0);

    public static final Version V_5_5_0 = new Version(8_05_00_99, false, org.apache.lucene.util.Version.LUCENE_9_8_0);
    public static final Version V_5_5_1 = new Version(8_05_01_99, false, org.apache.lucene.util.Version.LUCENE_9_8_0);
    public static final Version V_5_5_2 = new Version(8_05_02_99, false, org.apache.lucene.util.Version.LUCENE_9_8_0);
    public static final Version V_5_5_3 = new Version(8_05_03_99, false, org.apache.lucene.util.Version.LUCENE_9_8_0);
    public static final Version V_5_5_4 = new Version(8_05_04_99, false, org.apache.lucene.util.Version.LUCENE_9_8_0);

    public static final Version V_5_6_0 = new Version(8_06_00_99, false, org.apache.lucene.util.Version.LUCENE_9_9_1);
    public static final Version V_5_6_1 = new Version(8_06_01_99, false, org.apache.lucene.util.Version.LUCENE_9_9_1);
    public static final Version V_5_6_2 = new Version(8_06_02_99, false, org.apache.lucene.util.Version.LUCENE_9_9_1);
    public static final Version V_5_6_3 = new Version(8_06_03_99, false, org.apache.lucene.util.Version.LUCENE_9_9_1);
    public static final Version V_5_6_4 = new Version(8_06_04_99, false, org.apache.lucene.util.Version.LUCENE_9_9_1);
    public static final Version V_5_6_5 = new Version(8_06_05_99, false, org.apache.lucene.util.Version.LUCENE_9_9_1);

    public static final Version V_5_7_0 = new Version(8_07_00_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);
    public static final Version V_5_7_1 = new Version(8_07_01_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);
    public static final Version V_5_7_2 = new Version(8_07_02_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);
    public static final Version V_5_7_3 = new Version(8_07_03_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);
    public static final Version V_5_7_4 = new Version(8_07_04_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);
    public static final Version V_5_7_5 = new Version(8_07_05_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);
    public static final Version V_5_7_6 = new Version(8_07_06_99, false, org.apache.lucene.util.Version.LUCENE_9_10_0);

    public static final Version V_5_8_0 = new Version(8_08_00_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_1 = new Version(8_08_01_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_2 = new Version(8_08_02_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_3 = new Version(8_08_03_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_4 = new Version(8_08_04_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_5 = new Version(8_08_05_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_6 = new Version(8_08_06_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_8_7 = new Version(8_08_07_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);

    public static final Version V_5_9_0 = new Version(8_09_00_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_1 = new Version(8_09_01_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_2 = new Version(8_09_02_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_3 = new Version(8_09_03_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_4 = new Version(8_09_04_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_5 = new Version(8_09_05_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_6 = new Version(8_09_06_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_7 = new Version(8_09_07_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_8 = new Version(8_09_08_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_9 = new Version(8_09_09_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_10 = new Version(8_09_10_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_11 = new Version(8_09_11_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_12 = new Version(8_09_12_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);
    public static final Version V_5_9_13 = new Version(8_09_13_99, false, org.apache.lucene.util.Version.LUCENE_9_11_1);

    public static final Version V_5_10_0 = new Version(8_10_00_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_1 = new Version(8_10_01_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_2 = new Version(8_10_02_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_3 = new Version(8_10_03_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_4 = new Version(8_10_04_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_5 = new Version(8_10_05_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_6 = new Version(8_10_06_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_7 = new Version(8_10_07_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_8 = new Version(8_10_08_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_9 = new Version(8_10_09_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_10 = new Version(8_10_10_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_11 = new Version(8_10_11_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_12 = new Version(8_10_12_99, false, org.apache.lucene.util.Version.LUCENE_9_12_0);
    public static final Version V_5_10_13 = new Version(8_10_13_99, false, org.apache.lucene.util.Version.LUCENE_9_12_3);
    public static final Version V_5_10_14 = new Version(8_10_14_99, false, org.apache.lucene.util.Version.LUCENE_9_12_3);
    public static final Version V_5_10_15 = new Version(8_10_15_99, false, Lucene.luceneVersion(9, 12, 3));
    public static final Version V_5_10_16 = new Version(8_10_16_99, false, Lucene.luceneVersion(9, 12, 3));

    public static final Version V_6_0_0 = new Version(9_00_00_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_1 = new Version(9_00_01_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_2 = new Version(9_00_02_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_3 = new Version(9_00_03_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_4 = new Version(9_00_04_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_5 = new Version(9_00_05_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_6 = new Version(9_00_06_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_7 = new Version(9_00_07_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_0_8 = new Version(9_00_08_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);

    public static final Version V_6_1_0 = new Version(9_01_00_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_1_1 = new Version(9_01_01_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_1_2 = new Version(9_01_02_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_1_3 = new Version(9_01_03_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_1_4 = new Version(9_01_04_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_1_5 = new Version(9_01_05_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);
    public static final Version V_6_1_6 = new Version(9_01_06_99, false, org.apache.lucene.util.Version.LUCENE_10_2_2);

    public static final Version V_6_2_0 = new Version(9_02_00_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_1 = new Version(9_02_01_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_2 = new Version(9_02_02_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_3 = new Version(9_02_03_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_4 = new Version(9_02_04_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_5 = new Version(9_02_05_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_6 = new Version(9_02_06_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_7 = new Version(9_02_07_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_8 = new Version(9_02_08_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_9 = new Version(9_02_09_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_10 = new Version(9_02_10_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_11 = new Version(9_02_11_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);
    public static final Version V_6_2_12 = new Version(9_02_12_99, false, org.apache.lucene.util.Version.LUCENE_10_3_2);


    public static final Version V_6_3_0 = new Version(9_03_00_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_1 = new Version(9_03_01_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_2 = new Version(9_03_02_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_3 = new Version(9_03_03_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_4 = new Version(9_03_04_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_5 = new Version(9_03_05_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_6 = new Version(9_03_06_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_7 = new Version(9_03_07_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_3_8 = new Version(9_03_08_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);

    public static final Version V_6_4_0 = new Version(9_04_00_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_1 = new Version(9_04_01_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_2 = new Version(9_04_02_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_3 = new Version(9_04_03_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_4 = new Version(9_04_04_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_5 = new Version(9_04_05_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_6 = new Version(9_04_06_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_7 = new Version(9_04_07_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);
    public static final Version V_6_4_8 = new Version(9_04_08_99, false, org.apache.lucene.util.Version.LUCENE_10_4_0);

    public static final Version V_6_5_0 = new Version(9_05_00_99, false, org.apache.lucene.util.Version.LUCENE_10_5_1);
    public static final Version V_6_5_1 = new Version(9_05_01_99, false, org.apache.lucene.util.Version.LUCENE_10_5_2);
    public static final Version V_6_5_2 = new Version(9_05_02_99, false, org.apache.lucene.util.Version.LUCENE_10_5_2);
    public static final Version V_6_5_3 = new Version(9_05_03_99, false, org.apache.lucene.util.Version.LUCENE_10_5_2);
    public static final Version V_6_5_4 = new Version(9_05_04_99, false, org.apache.lucene.util.Version.LUCENE_10_5_2);

    public static final Version V_6_6_0 = new Version(9_06_00_99, true, org.apache.lucene.util.Version.LUCENE_10_6_1);

    // Dummy change to test EE testing releases
    // Dummy change to test EE testing releases
    public static final Version CURRENT = V_6_6_0;

    private static final ImmutableOpenIntMap<Version> ID_TO_VERSION;
    private static final Map<String, Version> STRING_TO_VERSION;

    static {
        final ImmutableOpenIntMap.Builder<Version> builder = ImmutableOpenIntMap.builder();
        final HashMap<String, Version> builderByString = new HashMap<>();

        for (final Field declaredField : Version.class.getFields()) {
            if (declaredField.getType().equals(Version.class)) {
                final String fieldName = declaredField.getName();
                if (fieldName.equals("CURRENT") || fieldName.equals("V_EMPTY")) {
                    continue;
                }
                assert fieldName.matches("V_\\d+_\\d+_\\d+")
                        : "expected Version field [" + fieldName + "] to match V_\\d+_\\d+_\\d+";
                try {
                    final Version version = (Version) declaredField.get(null);
                    if (Assertions.ENABLED && version.major > 6) {
                        final String[] fields = fieldName.split("_");
                        final int major = Integer.valueOf(fields[1]) * 1000000;
                        final int minor = Integer.valueOf(fields[2]) * 10000;
                        final int revision = Integer.valueOf(fields[3]) * 100;
                        final int expectedId = (major + minor + revision + 99) + INTERNAL_OFFSET;
                        assert version.internalId == expectedId :
                                "expected version [" + fieldName + "] to have id [" + expectedId + "] but was [" + version.internalId + "]";
                    }
                    final Version maybePrevious = builder.put(version.internalId, version);
                    builderByString.put(version.toString(), version);
                    assert maybePrevious == null :
                            "expected [" + version.internalId + "] to be uniquely mapped but saw [" + maybePrevious + "] and [" + version + "]";
                } catch (final IllegalAccessException e) {
                    assert false : "Version field [" + fieldName + "] should be public";
                }
            }
        }
        assert CURRENT.luceneVersion.equals(org.apache.lucene.util.Version.LATEST) : "Version must be upgraded to ["
                + org.apache.lucene.util.Version.LATEST + "] is still set to [" + CURRENT.luceneVersion + "]";

        builder.put(V_EMPTY_ID, V_EMPTY);
        builderByString.put(V_EMPTY.toString(), V_EMPTY);
        ID_TO_VERSION = builder.build();
        STRING_TO_VERSION = Map.copyOf(builderByString);
    }

    public static Version readVersion(StreamInput in) throws IOException {
        return fromId(in.readVInt());
    }


    public static Version fromId(int id) {
        final Version known = ID_TO_VERSION.get(id);
        if (known != null) {
            return known;
        }
        return fromIdSlow(id);
    }

    private static Version fromIdSlow(int id) {
        // We need at least the major of the Lucene version to be correct.
        // Our best guess is to use the same Lucene version as the previous
        // version in the list, assuming that it didn't change.
        List<Version> versions = DeclaredVersionsHolder.DECLARED_VERSIONS;
        Version tmp = new Version(id, false, org.apache.lucene.util.Version.LATEST);
        int index = Collections.binarySearch(versions, tmp);
        if (index < 0) {
            index = -2 - index;
        } else {
            assert false : "Version [" + tmp + "] is declared but absent from the switch statement in Version#fromId";
        }
        final org.apache.lucene.util.Version luceneVersion;
        if (index == -1) {
            // this version is older than any supported version, so we
            // assume it is the previous major to the oldest Lucene version
            // that we know about
            luceneVersion = org.apache.lucene.util.Version.fromBits(
                versions.get(0).luceneVersion.major - 1, 0, 0);
        } else {
            // The lucene Version needs to be accurate enough for index compatibility checks.
            // We don't know what version future CrateDB versions will ship with, but we can make assumptions:
            // CrateDB versions 4.x will ship with Lucene 8.x
            // CrateDB versions 5.x will likely ship with Lucene 9.x
            Version closestVersion = versions.get(index);
            if (closestVersion.major >= tmp.major) {
                luceneVersion = closestVersion.luceneVersion;
            } else {
                luceneVersion = org.apache.lucene.util.Version.fromBits(
                    closestVersion.luceneVersion.major + 1, 0, 0);
            }
        }
        return new Version(id, false, luceneVersion);
    }


    /**
     * Return the {@link Version} of Elasticsearch that has been used to create an index given its settings.
     *
     * @throws IllegalStateException if the given index settings doesn't contain a value for the key
     *         {@value IndexMetadata#SETTING_VERSION_CREATED}
     */
    public static Version indexCreated(Settings indexSettings) {
        final Version indexVersion = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(indexSettings);
        if (indexVersion == V_EMPTY) {
            final String message = String.format(
                    Locale.ROOT,
                    "[%s] is not present in the index settings for index with UUID [%s]",
                    IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(),
                    indexSettings.get(IndexMetadata.SETTING_INDEX_UUID));
            throw new IllegalStateException(message);
        }
        return indexVersion;
    }

    public static void writeVersion(Version version, StreamOutput out) throws IOException {
        out.writeVInt(version.internalId);
    }

    /**
     * Returns the minimum version between the 2.
     */
    public static Version min(Version version1, Version version2) {
        return version1.internalId < version2.internalId ? version1 : version2;
    }

    /**
     * Returns the maximum version between the 2
     */
    public static Version max(Version version1, Version version2) {
        return version1.internalId > version2.internalId ? version1 : version2;
    }

    /**
     * Returns the version given its string representation, current version if the argument is null or empty
     */
    public static Version fromString(String version) {
        if (!Strings.hasLength(version)) {
            return Version.CURRENT;
        }
        final Version cached = STRING_TO_VERSION.get(version);
        if (cached != null) {
            return cached;
        }
        return fromStringSlow(version);
    }

    private static Version fromStringSlow(String version) {
        final boolean snapshot; // this is some BWC for 2.x and before indices
        if (snapshot = version.endsWith("-SNAPSHOT")) {
            version = version.substring(0, version.length() - 9);
        }
        String[] parts = version.split("[.-]");
        if (parts.length < 3 || parts.length > 4) {
            throw new IllegalArgumentException(
                    "the version needs to contain major, minor, and revision, and optionally the build: " + version);
        }

        try {
            final int rawMajor = Integer.parseInt(parts[0]);
            if (rawMajor >= 2 && snapshot) { // we don't support snapshot as part of the version here anymore
                throw new IllegalArgumentException("illegal version format - snapshots are only supported until version 2.x");
            }
            final int betaOffset = rawMajor < 2 ? 0 : 25;
            //we reverse the version id calculation based on some assumption as we can't reliably reverse the modulo
            final int major = rawMajor * 1000000;
            final int minor = Integer.parseInt(parts[1]) * 10000;
            final int revision = Integer.parseInt(parts[2]) * 100;


            int build = 99;
            if (parts.length == 4) {
                String buildStr = parts[3];
                if (buildStr.startsWith("alpha")) {
                    assert rawMajor >= 5 : "major must be >= 5 but was " + major;
                    build = Integer.parseInt(buildStr.substring(5));
                    assert build < 25 : "expected a beta build but " + build + " >= 25";
                } else if (buildStr.startsWith("Beta") || buildStr.startsWith("beta")) {
                    build = betaOffset + Integer.parseInt(buildStr.substring(4));
                    assert build < 50 : "expected a beta build but " + build + " >= 50";
                } else if (buildStr.startsWith("RC") || buildStr.startsWith("rc")) {
                    build = Integer.parseInt(buildStr.substring(2)) + 50;
                } else {
                    throw new IllegalArgumentException("unable to parse version " + version);
                }
            }

            return fromId(major + minor + revision + build + INTERNAL_OFFSET);

        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("unable to parse version " + version, e);
        }
    }

    private final boolean isSnapshot;
    public final int externalId;
    public final int internalId;
    public final byte major;
    public final byte minor;
    public final byte revision;
    public final byte build;
    public final org.apache.lucene.util.Version luceneVersion;

    // lazy initialized because we don't yet have the declared versions ready when instantiating the cached Version
    // instances
    private Version minCompatVersion;

    Version(int internalId, boolean isSnapshot, org.apache.lucene.util.Version luceneVersion) {
        this(internalId, internalId - INTERNAL_OFFSET, isSnapshot, luceneVersion);
    }

    Version(int internalId, int externalId, boolean isSnapshot, org.apache.lucene.util.Version luceneVersion) {
        this.internalId = internalId;
        this.externalId = externalId;
        this.major = (byte) ((internalId / 1000000) % 100);
        this.minor = (byte) ((internalId / 10000) % 100);
        this.revision = (byte) ((internalId / 100) % 100);
        this.build = (byte) (internalId % 100);
        this.luceneVersion = luceneVersion;
        this.isSnapshot = isSnapshot;
    }

    public boolean isSnapshot() {
        return isSnapshot;
    }

    public boolean after(Version version) {
        return version.internalId < internalId;
    }

    public boolean afterMajorMinor(Version version) {
        if (version.major == major) {
            return version.minor < minor;
        }
        return version.major < major;
    }

    public boolean onOrAfterMajorMinor(Version version) {
        if (version.major == major) {
            return version.minor <= minor;
        }
        return version.major <= major;
    }

    public boolean onOrAfter(Version version) {
        return version.internalId <= internalId;
    }

    public boolean before(Version version) {
        return version.internalId > internalId;
    }

    public boolean beforeMajorMinor(Version version) {
        if (version.major == major) {
            return version.minor > minor;
        }
        return version.major > major;
    }

    public boolean onOrBefore(Version version) {
        return version.internalId >= internalId;
    }

    @Override
    public int compareTo(Version other) {
        return Integer.compare(this.internalId, other.internalId);
    }

    /*
     * We need the declared versions when computing the minimum compatibility version. As computing the declared versions uses reflection it
     * is not cheap. Since computing the minimum compatibility version can occur often, we use this holder to compute the declared versions
     * lazily once.
     */
    private static class DeclaredVersionsHolder {
        static final List<Version> DECLARED_VERSIONS = Collections.unmodifiableList(getDeclaredVersions(Version.class));
    }

    /**
     * Returns the minimum compatible version based on the current
     * version. Ie a node needs to have at least the return version in order
     * to communicate with a node running the current version. The returned version
     * is in most of the cases the smallest major version release unless the current version
     * is a beta or RC release then the version itself is returned.
     */
    public Version minimumCompatibilityVersion() {
        Version res = minCompatVersion;
        if (res == null) {
            res = computeMinCompatVersion();
            minCompatVersion = res;
        }
        return res;
    }

    private Version computeMinCompatVersion() {
        int crateDBMajor = major - (INTERNAL_OFFSET / 1_00_00_00);
        assert crateDBMajor >= 2 : "only CrateDB 2.x and later versions are supported";

        if (crateDBMajor == 2) {
            return Version.fromString("1.1.0");
        } else if (crateDBMajor == 3) {
            return Version.fromString("2.3.0");
        } else if (crateDBMajor == 4) {
            if (minor >= 1) {
                // CrateDB >= 4.1 is only compatible with CrateDB 4.0, while 4.0 is compatible with 3.x (default)
                return Version.V_4_0_0;
            }
        } else if (crateDBMajor == 6) {
            // CrateDB 6 is only compatible with CrateDB 5.10.1 onwards due to a handshake compatibility issue
            return Version.V_5_10_1;
        }

        // By default, CrateDB is always compatible with the previous major initial (x.0.0) version release
        return Version.fromId((major - 1) * 1000000 + 99);
    }

    /**
     * Returns the minimum created index version that this version supports. Indices created with lower versions
     * can't be used with this version. This should also be used for file based serialization backwards compatibility ie. on serialization
     * code that is used to read / write file formats like transaction logs, cluster state, and index metadata.
     */
    public Version minimumIndexCompatibilityVersion() {
        // https://cwiki.apache.org/confluence/display/lucene/BackwardsCompatibility
        // Version X.N should be able to read indexes generated by any version after and including version X-1.0
        return V_5_0_0;
    }

    /**
     * Returns <code>true</code> iff both version are compatible. Otherwise <code>false</code>
     */
    public boolean isCompatible(Version version) {
        return isCompatible(version, version.minimumCompatibilityVersion());
    }

    public boolean isCompatible(Version version, Version minimumCompatibilityVersion) {
        boolean compatible = onOrAfter(minimumCompatibilityVersion)
            && version.onOrAfter(minimumCompatibilityVersion());

        assert compatible == false || Math.max(major, version.major) - Math.min(major, version.major) <= 1;
        return compatible;
    }

    @SuppressForbidden(reason = "System.out.*")
    public static void main(String[] args) {
        final String versionOutput = String.format(
                Locale.ROOT,
                "Version: %s, Build: %s/%s, JVM: %s",
                Version.displayVersion(Version.CURRENT, Version.CURRENT.isSnapshot()),
                Build.CURRENT.hashShort(),
                Build.CURRENT.timestamp(),
                JvmInfo.jvmInfo().version());
        System.out.println(versionOutput);
    }

    @Override
    public String toString() {
        return externalNumber();
    }

    public String externalNumber() {
        return Integer.toString((externalId / 1000_000) % 100)
               + '.'
               + (externalId / 10_000) % 100
               + '.'
               + (externalId / 100) % 100;
    }

    public static String displayVersion(final Version version, final boolean isSnapshot) {
        return version + (isSnapshot ? "-SNAPSHOT" : "");
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        Version version = (Version) o;

        if (internalId != version.internalId) {
            return false;
        }

        return true;
    }

    @Override
    public int hashCode() {
        return internalId;
    }

    public boolean isRelease() {
        return build == 99;
    }

    /**
     * Extracts a sorted list of declared version constants from a class.
     * The argument would normally be Version.class but is exposed for
     * testing with other classes-containing-version-constants.
     */
    public static List<Version> getDeclaredVersions(final Class<?> versionClass) {
        final Field[] fields = versionClass.getFields();
        final List<Version> versions = new ArrayList<>(fields.length);
        for (final Field field : fields) {
            final int mod = field.getModifiers();
            if (false == Modifier.isStatic(mod) && Modifier.isFinal(mod) && Modifier.isPublic(mod)) {
                continue;
            }
            if (field.getType() != Version.class) {
                continue;
            }
            switch (field.getName()) {
                case "CURRENT":
                case "V_EMPTY":
                    continue;
                default:
                    break;
            }
            assert field.getName().matches("(ES_)?V(_\\d+)+(_(alpha|beta|rc)\\d+)?") : field.getName();
            try {
                versions.add(((Version) field.get(null)));
            } catch (final IllegalAccessException e) {
                throw new RuntimeException(e);
            }
        }
        Collections.sort(versions);
        return versions;
    }

    public enum Property {
        CREATED,
        UPGRADED;

        private String nameLowerCase;

        Property() {
            this.nameLowerCase = name().toLowerCase(Locale.ENGLISH);
        }

        @Override
        public String toString() {
            return nameLowerCase;
        }
    }
}
