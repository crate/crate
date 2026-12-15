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


import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.FilterPredicate.Operator;
import io.crate.expression.operator.AndOperator;
import io.crate.expression.operator.EqOperator;
import io.crate.expression.operator.GtOperator;
import io.crate.expression.operator.GteOperator;
import io.crate.expression.operator.LtOperator;
import io.crate.expression.operator.LteOperator;
import io.crate.expression.symbol.Function;
import io.crate.expression.symbol.Literal;
import io.crate.expression.symbol.Symbol;
import io.crate.metadata.ColumnIdent;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationMetadata;
import io.crate.sql.tree.ColumnPolicy;
import io.crate.types.DataType;
import io.crate.types.IntegerType;
import io.crate.types.LongType;
import io.crate.types.ObjectType;
import io.crate.exceptions.UnsupportedFeatureException;

public record Predicates(Symbol postFilter, @Nullable FilterPredicate pushdownFilter) {

    private static final Map<String, FilterPredicate.Operator> FILTER_PUSHDOWN_OPERATORS = Map.of(
        EqOperator.NAME, FilterPredicate.Operator.EQ,
        GtOperator.NAME, FilterPredicate.Operator.GT,
        GteOperator.NAME, FilterPredicate.Operator.GT_EQ,
        LtOperator.NAME, FilterPredicate.Operator.LT,
        LteOperator.NAME, FilterPredicate.Operator.LT_EQ
    );

    @Nullable
    private static FilterPredicate toFilter(Symbol queryPart, RelationMetadata.ForeignTable foreignTable) {
        if (!(queryPart instanceof Function function)) {
            return null;
        }
        String functionName = function.name();
        Operator operator = FILTER_PUSHDOWN_OPERATORS.get(functionName);
        if (operator == null) {
            return null;
        }
        List<Symbol> arguments = function.arguments();
        assert arguments.size() == 2 : "Operators in FILTER_PUSHDOWN_OPERATORS all have 2 arguments";
        Symbol lhs = arguments.get(0);
        Symbol rhs = arguments.get(1);
        if (!(lhs instanceof Reference ref && rhs instanceof Literal literal)) {
            return null;
        }

        // IGNORED objects are physically JSON in the parquet file.
        // We cannot push predicates down because Hardwood looks for a physical subcolumn.
        // It will not find it because in the file the entire object is just a JSON byte_array.
        for (ColumnIdent parent : ref.column().parents()) {
            Reference readRef = foreignTable.getReadReference(parent);
            assert readRef != null;
            DataType<?> dataType = readRef.valueType();
            if (dataType instanceof ObjectType o) {
                ColumnPolicy columnPolicy = o.columnPolicy();
                if (columnPolicy == ColumnPolicy.IGNORED) {
                    return null;
                } else if (columnPolicy == ColumnPolicy.DYNAMIC) {
                    throw new UnsupportedFeatureException("Object(dynamic) is not yet supported in the parquet foreign data wrapper");
                }
            }
        }

        Object value = literal.value();
        if (value == null) {
            return null;
        }
        DataType<?> type = ref.valueType();
        String fqn = ref.column().fqn();
        return switch (type.id()) {
            case IntegerType.ID -> {
                Integer v = IntegerType.INSTANCE.implicitCast(value);
                yield switch (operator) {
                    case EQ -> FilterPredicate.eq(fqn, v);
                    case NOT_EQ -> FilterPredicate.notEq(fqn, v);
                    case LT -> FilterPredicate.lt(fqn, v);
                    case LT_EQ -> FilterPredicate.ltEq(fqn, v);
                    case GT -> FilterPredicate.gt(fqn, v);
                    case GT_EQ -> FilterPredicate.gtEq(fqn, v);
                };
            }
            case LongType.ID -> {
                Long v = LongType.INSTANCE.implicitCast(value);
                yield switch (operator) {
                    case EQ -> FilterPredicate.eq(fqn, v);
                    case NOT_EQ -> FilterPredicate.notEq(fqn, v);
                    case LT -> FilterPredicate.lt(fqn, v);
                    case LT_EQ -> FilterPredicate.ltEq(fqn, v);
                    case GT -> FilterPredicate.gt(fqn, v);
                    case GT_EQ -> FilterPredicate.gtEq(fqn, v);
                };
            }
            default -> null;
        };
    }

    public static Predicates of(Symbol query, RelationMetadata.ForeignTable foreignTable) {
        if (!(query instanceof Function function)) {
            return new Predicates(query, null);
        }
        List<FilterPredicate> pushable = new ArrayList<>();
        List<Symbol> notPushable = new ArrayList<>();
        String functionName = function.name();
        if (functionName.equals(AndOperator.NAME)) {
            for (Symbol conjunct : AndOperator.split(query)) {
                FilterPredicate filter = toFilter(conjunct, foreignTable);
                if (filter == null) {
                    notPushable.add(conjunct);
                } else {
                    pushable.add(filter);
                }
            }
        } else {
            FilterPredicate filter = toFilter(query, foreignTable);
            if (filter == null) {
                notPushable.add(query);
            } else {
                pushable.add(filter);
            }
        }
        FilterPredicate andFilter = pushable.isEmpty()
            ? null
            : FilterPredicate.and(pushable.toArray(FilterPredicate[]::new));
        return new Predicates(AndOperator.join(notPushable), andFilter);
    }
}
