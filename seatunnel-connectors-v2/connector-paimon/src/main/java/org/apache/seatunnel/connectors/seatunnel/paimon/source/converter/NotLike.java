/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.paimon.source.converter;

import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FunctionVisitor;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.NullFalseLeafBinaryFunction;
import org.apache.paimon.types.DataType;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Negates one of the Paimon functions behind LIKE (starts with, ends with, contains), because
 * Paimon has no negated version of them. A NULL value does not match, as in SQL.
 */
final class NotLike extends NullFalseLeafBinaryFunction {

    private static final long serialVersionUID = 1L;

    private final NullFalseLeafBinaryFunction like;

    NotLike(NullFalseLeafBinaryFunction like) {
        this.like = like;
    }

    @Override
    public boolean test(DataType type, Object field, Object literal) {
        return !like.test(type, field, literal);
    }

    /** Never skips a file because of its min and max values. */
    @Override
    public boolean test(
            DataType type, long rowCount, Object min, Object max, Long nullCount, Object literal) {
        return true;
    }

    @Override
    public Optional<LeafFunction> negate() {
        return Optional.of(like);
    }

    /**
     * File formats and indexes only know the functions of Paimon. They get IS NOT NULL, which is
     * weaker but true for every row that matches.
     */
    @Override
    public <T> T visit(FunctionVisitor<T> visitor, FieldRef fieldRef, List<Object> literals) {
        return visitor.visitIsNotNull(fieldRef);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof NotLike && like.equals(((NotLike) o).like);
    }

    @Override
    public int hashCode() {
        return Objects.hash(NotLike.class.getName(), like);
    }

    @Override
    public String toString() {
        return "Not" + like;
    }
}
