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

package io.crate.parquet;

import static io.crate.testing.TestingHelpers.createNodeContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.elasticsearch.common.settings.Settings;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import io.crate.data.BatchIterator;
import io.crate.data.Row;
import io.crate.exceptions.InvalidArgumentException;
import io.crate.exceptions.UnauthorizedException;
import io.crate.expression.InputFactory;
import io.crate.expression.symbol.Literal;
import io.crate.fdw.ServersMetadata.Server;
import io.crate.metadata.CoordinatorTxnCtx;
import io.crate.metadata.NodeContext;
import io.crate.metadata.RelationMetadata;
import io.crate.role.Role;
import io.crate.role.metadata.RolesHelper;
import io.crate.test.integration.CrateDummyClusterServiceUnitTest;
import io.crate.testing.SQLExecutor;

public class ParquetForeignDataWrapperTest extends CrateDummyClusterServiceUnitTest {

    private SQLExecutor e;
    private Server server;
    private RelationMetadata.ForeignTable foreignTable;
    private CoordinatorTxnCtx txnCtx;
    private NodeContext nodeCtx;
    private Role role;
    private ParquetForeignDataWrapper fdw;
    private Settings options;

    @Before
    public void prepare() throws Exception {
        options = Settings.builder()
                .put("files", List.of(
                    Paths.get(getClass().getResource("/data").toURI())
                        .resolve("yellow_taxi_01.parquet")
                        .toString(),
                    Paths.get(getClass().getResource("/data").toURI())
                        .resolve("yellow_taxi_03.parquet")
                        .toUri()
                        .toString()
                ))
                .build();
        e = SQLExecutor.of(clusterService)
                .addServer("pq", "parquet", "crate", options)
                .addForeignTable("""
                create foreign table doc.taxi
                (trip_distance double, passenger_count bigint,
                big_car boolean, trip_type text,
                car_id uuid, car_sensor_json object,
                car_sensor_json_ignored_policy object(ignored),
                car_sensor object(strict) as (
                    engine_temp int,
                    outdoor_temp object(strict) as (
                        unit text,
                        value int
                    )
                ),
                car_sensor_mixed_objects object(strict) as (
                    engine_temp int,
                    outdoor_temp object
                ),
                tire_health array(integer), tpep_pickup_datetime timestamp without time zone,
                taxi_start date, taxi_start_shift timestamp with time zone,
                steering_wheel_count smallint, total_amount_earned decimal(18,3),
                bstr bit, ip_address ip, ip_address_long ip, car_weight float) server pq;
                """);


        foreignTable = e.resolveTableInfo("doc.taxi");
        server = new Server("pq", "parquet", "crate", Map.of(), options);
        txnCtx = CoordinatorTxnCtx.systemTransactionContext();
        role = Role.CRATE_USER;
        nodeCtx = createNodeContext(List.of(role));
        fdw = new ParquetForeignDataWrapper(Settings.EMPTY, new InputFactory(nodeCtx));
    }

    @After
    public void closeFdw() throws Exception {
        fdw.close();
        e.close();
    }

    @Test
    public void test_evaluates_references() throws Exception {
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
                List.of(e.asSymbol("passenger_count * 2"), e.asSymbol("passenger_count")),
                Literal.BOOLEAN_TRUE).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(
            new Object[]{2L, 1L},
            new Object[]{0L, 0L},
            new Object[]{0L, 0L},
            new Object[]{8L, 4L},
            new Object[]{0L, 0L},
            new Object[]{4L, 2L},
            new Object[]{2L, 1L},
            new Object[]{0L, 0L},
            new Object[]{2L, 1L},
            new Object[]{6L, 3L},
            new Object[]{null, null}
        );
    }

    @Test
    public void test_handles_unprojected_filter() throws Exception {
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
            List.of(e.asSymbol("passenger_count")),
            e.asSymbol("trip_distance < 1")).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(
            new Object[]{1L},
            new Object[]{0L}
        );
    }

    @Test
    public void test_simple_and_filter_bigint() throws Exception {
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
            List.of(e.asSymbol("car_id"), e.asSymbol("passenger_count")),
            e.asSymbol("passenger_count > 3 and passenger_count < 5")).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(new Object[]{UUID.fromString("387e67ad-9156-4b16-bf8e-f33dbd9fd68d"), 4L});
    }

    @Test
    public void test_simple_and_filter_int() throws Exception {
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
            List.of(e.asSymbol("car_sensor")),
            e.asSymbol("car_sensor['engine_temp'] != 50")).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).isEmpty();
    }

    @Test
    public void test_mixed_and_or_filter() throws Exception {
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
            List.of(e.asSymbol("car_id"), e.asSymbol("passenger_count")),
            e.asSymbol("passenger_count = 10 or passenger_count = 4")).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(new Object[]{UUID.fromString("387e67ad-9156-4b16-bf8e-f33dbd9fd68d"), 4L});
    }

    @Test
    public void test_projects_nested_field_from_object_type_strict_policy() throws Exception {
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
                List.of(e.asSymbol("car_sensor['engine_temp']")),
                Literal.BOOLEAN_TRUE).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{null}
        );
    }

    @Test
    public void test_projects_nested_field_from_object_type_ignored_policy() throws Exception {
        Role role = Role.CRATE_USER;
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
                List.of(e.asSymbol("car_sensor_json_ignored_policy['engine_temp']")),
                Literal.BOOLEAN_TRUE).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{null}
        );
    }

    @Test
    public void test_projects_nested_field_from_object_type_dynamic_policy() throws Exception {
        e.getSessionSettings().setErrorOnUnknownObjectKey(false);
        Role role = Role.CRATE_USER;
        BatchIterator<Row> it = fdw.getIterator(role, server, foreignTable, txnCtx,
                List.of(e.asSymbol("car_sensor_json['engine_temp']")),
                Literal.BOOLEAN_TRUE).get();
        List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
        assertThat(rows).containsExactly(
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{50},
            new Object[]{null}
        );
    }


    @Test
    public void test_read_from_local_is_only_allowed_for_superusers() throws Exception {
        Role role = RolesHelper.userOf("typical_user");
        assertThatThrownBy(() -> {
            fdw.getIterator(role, server, foreignTable, txnCtx, List.of(e.asSymbol("passenger_count")), Literal.BOOLEAN_TRUE);
        }).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    public void test_raises_if_no_files_provided() throws Exception {
        Settings options = Settings.builder()
                .build();
        e.addServer("pq_no_files", "parquet", "crate", options);
        e.addForeignTable(
            """
            create foreign table doc.taxi_no_files (
                passenger_count bigint
            ) server pq
            """
        );


        RelationMetadata.ForeignTable noFilesForeignTable = e.resolveTableInfo("taxi_no_files");
        Server noFilesServer = new Server("pq_no_files", "parquet", "crate", Map.of(), options);
        CoordinatorTxnCtx coordinator = CoordinatorTxnCtx.systemTransactionContext();
        Role role = Role.CRATE_USER;
        assertThatThrownBy(() -> {
            fdw.getIterator(role, noFilesServer, noFilesForeignTable, coordinator, List.of(e.asSymbol("taxi_no_files.passenger_count")), Literal.BOOLEAN_TRUE).get();
        }).isInstanceOf(InvalidArgumentException.class);
    }

    @Test
    public void test_raises_if_unsupported_uri_scheme() throws Exception {
        Settings options = Settings.builder()
                .put("files", List.of("unsupportedURI://some/file"))
                .build();
        e.addServer("pq_uri", "parquet", "crate", options);
        e.addForeignTable(
            """
            create foreign table doc.taxi_uri_test (
                passenger_count bigint
            ) server pq
            """
        );


        RelationMetadata.ForeignTable noFilesForeignTable = e.resolveTableInfo("taxi_uri_test");
        Server noFilesServer = new Server("pq_uri", "parquet", "crate", Map.of(), options);
        CoordinatorTxnCtx coordinator = CoordinatorTxnCtx.systemTransactionContext();
        Role role = Role.CRATE_USER;
        assertThatThrownBy(() -> {
            fdw.getIterator(role, noFilesServer, noFilesForeignTable, coordinator, List.of(e.asSymbol("taxi_uri_test.passenger_count")), Literal.BOOLEAN_TRUE).get();
        }).isInstanceOf(InvalidArgumentException.class)
        .hasMessageMatching("Unsupported URI scheme: unsupportedURI");
    }

    /*
     * https://github.com/crate/crate/issues/20828
     */
    @Test
    public void test_succeeds_on_json_backed_dynamic_object_with_declared_subcolumn() throws Exception {
        try (SQLExecutor executor = SQLExecutor.of(clusterService)
                .addServer("pq", "parquet", "crate", options)
                .addForeignTable("""
                        create foreign table doc.test20828
                        (car_sensor_json object(dynamic) as (engine_temp int))
                        server pq;
                        """);) {
            Role role = Role.CRATE_USER;
            BatchIterator<Row> it = fdw.getIterator(role, server, executor.resolveTableInfo("doc.test20828"), txnCtx,
                    List.of(executor.asSymbol("car_sensor_json['engine_temp']")),
                    executor.asSymbol("car_sensor_json['engine_temp'] = 50")).get();
            List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
            assertThat(rows).containsExactly(
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 });
        }
    }

    @Test
    public void test_succeeds_on_json_backed_ignored_object_with_declared_subcolumn() throws Exception {
        try (SQLExecutor executor = SQLExecutor.of(clusterService)
                .addServer("pq", "parquet", "crate", options)
                .addForeignTable("""
                        create foreign table doc.test20828
                        (car_sensor_json object(ignored) as (engine_temp int))
                        server pq;
                        """);) {
            Role role = Role.CRATE_USER;
            BatchIterator<Row> it = fdw.getIterator(role, server, executor.resolveTableInfo("doc.test20828"), txnCtx,
                    List.of(executor.asSymbol("car_sensor_json['engine_temp']")),
                    executor.asSymbol("car_sensor_json['engine_temp'] = 50")).get();
            List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
            assertThat(rows).containsExactly(
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 },
                    new Object[] { 50 });
        }
    }

    @Test
    public void test_succeeds_on_dynamic_object_with_declared_subcolumns_nested_inside_strict() throws Exception {
        try (SQLExecutor executor = SQLExecutor.of(clusterService)
                .addServer("pq", "parquet", "crate", options)
                .addForeignTable("""
                        create foreign table doc.test20828 (
                            car_sensor_mixed_objects object(strict) as (
                                engine_temp int,
                                outdoor_temp object(dynamic) as (
                                    unit text,
                                    value int
                                )
                            )
                        ) server pq;
                        """);) {
            Role role = Role.CRATE_USER;
            BatchIterator<Row> it = fdw.getIterator(role, server, executor.resolveTableInfo("doc.test20828"), txnCtx,
                    List.of(executor.asSymbol("test20828.car_sensor_mixed_objects['outdoor_temp']['value']")),
                    executor.asSymbol("test20828.car_sensor_mixed_objects['outdoor_temp']['value'] = 25")).get();
            List<Object[]> rows = it.toList(Row::materialize).get(10, TimeUnit.SECONDS);
            assertThat(rows).containsExactly(
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 },
                    new Object[] { 25 });
        }
    }
}
