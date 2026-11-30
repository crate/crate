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

package io.crate.planner.operators;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.jspecify.annotations.Nullable;

import io.crate.expression.operator.AndOperator;
import io.crate.expression.operator.EqOperator;
import io.crate.expression.operator.OrOperator;
import io.crate.expression.predicate.NotPredicate;
import io.crate.expression.scalar.cast.ExplicitCastFunction;
import io.crate.expression.scalar.cast.ImplicitCastFunction;
import io.crate.expression.symbol.Function;
import io.crate.expression.symbol.ScopedSymbol;
import io.crate.expression.symbol.Symbol;
import io.crate.expression.symbol.SymbolVisitor;
import io.crate.metadata.Reference;
import io.crate.metadata.RelationName;
import io.crate.sql.tree.JoinType;

/**
 * Helper to detect if a join is an Equi join and could be executed with a hash join algorithm.
 * <p>
 * Using hash join is possible under following assumptions:
 * <ul>
 * <li>it's a {@link JoinType#INNER} join type</li>
 * <li>the join condition contains no {@link OrOperator}</li>
 * <li>the join condition contains at least one {@link EqOperator}</li>
 * <li>at least one argument of the {@link EqOperator} must NOT contain fields to multiple tables</li>
 * </ul>
 */
public final class EquiJoinDetector {

    private EquiJoinDetector() {}

    private static final Visitor VISITOR = new Visitor();

    public static boolean isEquiJoin(Symbol joinCondition) {
        if (joinCondition == null) {
            return false;
        }
        Context context = new Context(null, null);
        joinCondition.accept(VISITOR, context);
        return context.isHashJoinPossible;
    }

    /**
     * Like {@link #isEquiJoin(Symbol)}, but additionally requires that the operands of at least one
     * EQ condition refer to relations of different sides of the join, so they can be used to build
     * the hashes of a hash join.
     */
    public static boolean containsHashJoinSymbols(Collection<RelationName> lhsRelations,
                                                  Collection<RelationName> rhsRelations,
                                                  Symbol joinCondition) {
        if (joinCondition == null) {
            return false;
        }
        Context context = new Context(lhsRelations, rhsRelations);
        joinCondition.accept(VISITOR, context);
        return context.isHashJoinPossible;
    }

    /**
     * Returns true if the join condition is a simple equi join condition of the form, 'col1 = col2'.
     */
    public static boolean isTopLevelEquiJoin(Symbol joinCondition) {
        return joinCondition instanceof Function f && f.signature().equals(EqOperator.SIGNATURE) && isEquiJoin(joinCondition);
    }

    /**
     * insideEqualOperand is used to mark starting point of the computation of the either sides of equality.
     *
     */
    private static class Context {
        private boolean exit = false;
        private boolean isHashJoinPossible = false;
        private boolean insideEqualOperand = false;
        private final Set<RelationName> relations = new HashSet<>();
        /**
         * Relations of each side of the join, or null if the join sides are unknown.
         */
        @Nullable
        private final Collection<RelationName> lhsRelations;
        @Nullable
        private final Collection<RelationName> rhsRelations;

        Context(@Nullable Collection<RelationName> lhsRelations, @Nullable Collection<RelationName> rhsRelations) {
            this.lhsRelations = lhsRelations;
            this.rhsRelations = rhsRelations;
        }

        boolean refersToBothSides(Set<RelationName> leftOperandRelations, Set<RelationName> rightOperandRelations) {
            assert lhsRelations != null && rhsRelations != null : "Join sides must be known";
            return (lhsRelations.containsAll(leftOperandRelations) && rhsRelations.containsAll(rightOperandRelations))
                || (rhsRelations.containsAll(leftOperandRelations) && lhsRelations.containsAll(rightOperandRelations));
        }
    }

    private static class Visitor extends SymbolVisitor<Context, Void> {

        @Override
        public Void visitFunction(Function function, Context context) {
            if (context.exit) {
                return null;
            }
            String functionName = function.name();
            switch (functionName) {
                case AndOperator.NAME, ExplicitCastFunction.NAME, ImplicitCastFunction.NAME -> {
                    for (Symbol arg : function.arguments()) {
                        arg.accept(this, context);
                    }
                    return null;
                }
                case NotPredicate.NAME -> {
                    if (context.insideEqualOperand) {
                        // Not a top-level expression but inside EQ operator.
                        // We need to collect all relations.
                        for (Symbol arg : function.arguments()) {
                            arg.accept(this, context);
                        }
                    } else {
                        return null;
                    }
                }
                case OrOperator.NAME -> {
                    if (context.insideEqualOperand) {
                        // Not a top-level OR.
                        // It's OR inside either side of the top level EQ operator, keep collecting relations.
                        for (Symbol arg : function.arguments()) {
                            arg.accept(this, context);
                        }
                    } else {
                        context.isHashJoinPossible = false;
                        context.exit = true;
                        return null;
                    }
                }
                case EqOperator.NAME -> {
                    List<Symbol> arguments = function.arguments();
                    var left = arguments.get(0);
                    var right = arguments.get(1);
                    if (context.insideEqualOperand) {
                        // EQ operator inside either side of the top level EQ operator
                        // We need to re-use the same context to ensure that we keep counting all relations of each JOIN side.
                        left.accept(this, context);
                        right.accept(this, context);
                    } else {
                        // Top level EQ operator of the JOIN condition.
                        // There can be nested EQ operators but this is top level equal.
                        // Start collecting relations for both sides.
                        var leftContext = new Context(null, null);
                        leftContext.insideEqualOperand = true;
                        left.accept(this, leftContext);

                        var rightContext = new Context(null, null);
                        rightContext.insideEqualOperand = true;
                        right.accept(this, rightContext);

                        if (leftContext.relations.size() == 1 &&
                            rightContext.relations.size() == 1 &&
                            !leftContext.relations.equals(rightContext.relations) &&
                            (context.lhsRelations == null && context.rhsRelations == null ||
                             context.refersToBothSides(leftContext.relations, rightContext.relations))) {
                            context.isHashJoinPossible = true;
                        }
                    }
                }
                default -> {
                    if (context.insideEqualOperand) {
                        for (Symbol arg : function.arguments()) {
                            arg.accept(this, context);
                        }
                    } else {
                        return null;
                    }
                }
            }
            return null;
        }

        @Override
        public Void visitField(ScopedSymbol field, Context context) {
            context.relations.add(field.relation());
            return null;
        }

        @Override
        public Void visitReference(Reference ref, Context context) {
            context.relations.add(ref.relation());
            return null;
        }
    }
}
