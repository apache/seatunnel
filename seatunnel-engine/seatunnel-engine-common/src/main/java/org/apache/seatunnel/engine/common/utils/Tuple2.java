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

package org.apache.seatunnel.engine.common.utils;

import java.io.Serializable;
import java.util.Objects;

/**
 * A pair of values.
 *
 * <p>The engine uses this type where the plan generator and the checkpoint coordinator hand back
 * two related values. It replaces the pair type borrowed from Hazelcast, so business code does not
 * depend on a particular control plane's utility classes.
 *
 * @param <A> type of the first value
 * @param <B> type of the second value
 */
public final class Tuple2<A, B> implements Serializable {

    private static final long serialVersionUID = 1L;

    private final A a;
    private final B b;

    private Tuple2(A a, B b) {
        this.a = a;
        this.b = b;
    }

    /**
     * Creates a pair.
     *
     * @param a first value
     * @param b second value
     * @param <A> type of the first value
     * @param <B> type of the second value
     * @return pair holding the two values
     */
    public static <A, B> Tuple2<A, B> tuple2(A a, B b) {
        return new Tuple2<>(a, b);
    }

    public A f0() {
        return a;
    }

    public B f1() {
        return b;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Tuple2)) {
            return false;
        }
        Tuple2<?, ?> tuple2 = (Tuple2<?, ?>) o;
        return Objects.equals(a, tuple2.a) && Objects.equals(b, tuple2.b);
    }

    @Override
    public int hashCode() {
        return Objects.hash(a, b);
    }

    @Override
    public String toString() {
        return "(" + a + ", " + b + ")";
    }
}
