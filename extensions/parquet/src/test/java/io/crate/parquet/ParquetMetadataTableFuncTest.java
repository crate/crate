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

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;

import org.junit.Test;

import io.crate.expression.tablefunctions.AbstractTableFunctionsTest;

public class ParquetMetadataTableFuncTest extends AbstractTableFunctionsTest {

    @Test
    public void test_read_metadata() throws Exception {
        Path path = getDataPath("/data").resolve("yellow_taxi_01.parquet");
        String expected = """
            0| 10| 2888| 0| VendorID| INT32| 10| SNAPPY| 57| 111| {}| 2| 0
            0| 10| 2888| 1| tpep_pickup_datetime| INT64| 10| SNAPPY| 101| 105| {}| NULL| 0
            0| 10| 2888| 2| tpep_dropoff_datetime| INT64| 10| SNAPPY| 99| 105| {}| NULL| 0
            0| 10| 2888| 3| passenger_count| INT64| 10| SNAPPY| 54| 104| {}| NULL| 0
            0| 10| 2888| 4| trip_distance| DOUBLE| 10| SNAPPY| 99| 105| {}| NULL| 0
            0| 10| 2888| 5| RatecodeID| INT64| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 6| store_and_fwd_flag| BYTE_ARRAY| 10| SNAPPY| 48| 44| {}| 1| 0
            0| 10| 2888| 7| PULocationID| INT32| 10| SNAPPY| 62| 63| {}| NULL| 0
            0| 10| 2888| 8| DOLocationID| INT32| 10| SNAPPY| 65| 63| {}| NULL| 0
            0| 10| 2888| 9| payment_type| INT64| 10| SNAPPY| 65| 119| {}| 2| 0
            0| 10| 2888| 10| fare_amount| DOUBLE| 10| SNAPPY| 85| 105| {}| NULL| 0
            0| 10| 2888| 11| extra| DOUBLE| 10| SNAPPY| 65| 119| {}| 2| 0
            0| 10| 2888| 12| mta_tax| DOUBLE| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 13| tip_amount| DOUBLE| 10| SNAPPY| 86| 105| {}| NULL| 0
            0| 10| 2888| 14| tolls_amount| DOUBLE| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 15| improvement_surcharge| DOUBLE| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 16| total_amount| DOUBLE| 10| SNAPPY| 103| 105| {}| NULL| 0
            0| 10| 2888| 17| congestion_surcharge| DOUBLE| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 18| Airport_fee| DOUBLE| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 19| cbd_congestion_fee| DOUBLE| 10| SNAPPY| 66| 119| {}| 2| 0
            0| 10| 2888| 20| big_car| BOOLEAN| 10| SNAPPY| 27| 25| {}| NULL| 0
            0| 10| 2888| 21| trip_type| BYTE_ARRAY| 10| SNAPPY| 52| 48| {}| 1| 0
            0| 10| 2888| 22| car_id| FIXED_LEN_BYTE_ARRAY| 10| SNAPPY| 189| 185| {}| NULL| 0
            0| 10| 2888| 23| tire_health.list.element| INT32| 40| SNAPPY| 61| 80| {}| 1| 0
            0| 10| 2888| 24| taxi_start| INT32| 10| SNAPPY| 47| 43| {}| 1| 0
            0| 10| 2888| 25| taxi_start_shift| INT64| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 26| steering_wheel_count| INT32| 10| SNAPPY| 47| 43| {}| 1| 0
            0| 10| 2888| 27| total_amount_earned| INT64| 10| SNAPPY| 91| 105| {}| NULL| 0
            0| 10| 2888| 28| bstr| BYTE_ARRAY| 10| SNAPPY| 53| 49| {}| 1| 0
            0| 10| 2888| 29| ip_address| BYTE_ARRAY| 10| SNAPPY| 56| 52| {}| 1| 0
            0| 10| 2888| 30| ip_address_long| INT64| 10| SNAPPY| 51| 47| {}| 1| 0
            0| 10| 2888| 31| car_weight| FLOAT| 10| SNAPPY| 47| 43| {}| 1| 0
            0| 10| 2888| 32| car_sensor.engine_temp| INT32| 10| SNAPPY| 47| 43| {}| 1| 0
            0| 10| 2888| 33| car_sensor.outdoor_temp.unit| BYTE_ARRAY| 10| SNAPPY| 54| 50| {}| 1| 0
            0| 10| 2888| 34| car_sensor.outdoor_temp.value| INT32| 10| SNAPPY| 47| 43| {}| 1| 0
            0| 10| 2888| 35| car_sensor_json| BYTE_ARRAY| 10| SNAPPY| 108| 108| {}| 1| 0
            0| 10| 2888| 36| car_sensor_mixed_objects.engine_temp| INT32| 10| SNAPPY| 47| 43| {}| 1| 0
            0| 10| 2888| 37| car_sensor_mixed_objects.outdoor_temp| BYTE_ARRAY| 10| SNAPPY| 76| 72| {}| 1| 0
            0| 10| 2888| 38| car_sensor_json_ignored_policy| BYTE_ARRAY| 10| SNAPPY| 108| 108| {}| 1| 0
            """;
        assertExecute("parquet_metadata(?)", expected, path.toString());
    }

    @Test
    public void test_parquet_metadata_null_argument() throws Exception {
        assertThatThrownBy(() -> assertExecute("parquet_metadata(null)", ""))
            .isExactlyInstanceOf(NullPointerException.class)
            .hasMessage("URI argument to parquet_metadata must not be null");
    }
}

