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

package io.crate.types;

/// Converts a value of a `CLUSTERED BY` column to the routing value used to select the target shard.
///
/// Obtained via {@link DataType#clusteredByValue()}, which throws for types which can't produce a stable
/// routing value (e.g. because equal values can have different string representations).
///
/// Contract:
///
/// - Equal values must result in equal routing values.
/// - The routing value of an existing type must never change, as it determines the shard a row is
///   stored in. Changing it would route existing rows to a different shard.
/// - Container types (e.g. arrays) must compose the routing value out of the routing values of
///   their inner type.
///
/// The routing value is only used to compute the target shard, it is never converted back to the typed value.
@FunctionalInterface
public interface ClusteredByValue {

    ClusteredByValue TO_STRING = Object::toString;

    String toRoutingValue(Object value);
}
