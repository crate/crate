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

import java.util.List;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;

public class LongEqQuery implements EqQuery<Long> {

    @Override
    public Query termQuery(String field, Long value, boolean hasDocValues, boolean isIndexed) {
        if (isIndexed) {
            return LongPoint.newExactQuery(field, value);
        }
        if (hasDocValues) {
            return SortedNumericDocValuesField.newSlowExactQuery(field, value);
        }
        return null;
    }

    @Override
    public Query rangeQuery(String field,
                            Long lowerTerm,
                            Long upperTerm,
                            boolean includeLower,
                            boolean includeUpper,
                            boolean hasDocValues,
                            boolean isIndexed) {
        long lower = Long.MIN_VALUE;
        if (lowerTerm != null) {
            lower = lowerTerm;
            if (!includeLower) {
                if (lower == Long.MAX_VALUE) {
                    return new MatchNoDocsQuery("field '" + field + "' cannot be greater than Long.MAX_VALUE");
                }
                lower++;
            }
        }
        long upper = Long.MAX_VALUE;
        if (upperTerm != null) {
            upper = upperTerm;
            if (!includeUpper) {
                if (upper == Long.MIN_VALUE) {
                    return new MatchNoDocsQuery("field '" + field + "' cannot be less than Long.MIN_VALUE");
                }
                upper--;
            }
        }
        if (isIndexed) {
            return LongPoint.newRangeQuery(field, lower, upper);
        }
        if (hasDocValues) {
            return SortedNumericDocValuesField.newSlowRangeQuery(field, lower, upper);
        }
        return null;
    }

    @Override
    public Query termsQuery(String field, List<Long> nonNullValues, boolean hasDocValues, boolean isIndexed) {
        if (isIndexed) {
            return LongPoint.newSetQuery(field, nonNullValues);
        }
        if (hasDocValues) {
            return SortedNumericDocValuesField.newSlowSetQuery(field, nonNullValues.stream().mapToLong(Long::longValue).toArray());
        }
        return null;
    }
}
