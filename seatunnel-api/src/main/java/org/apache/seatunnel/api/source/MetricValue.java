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
package org.apache.seatunnel.api.source;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * One value reported in {@link SourceReaderMetrics} or {@link SourceEnumeratorMetrics}, together
 * with how much it can be trusted.
 *
 * <p>{@link MetricAccuracy#EXACT} and {@link MetricAccuracy#BEST_EFFORT} always carry a non-null
 * value. {@link MetricAccuracy#UNSUPPORTED} and {@link MetricAccuracy#UNAVAILABLE} never carry one,
 * so a value that is missing is never mistaken for zero.
 *
 * @param <T> the value type; it must be immutable
 */
@Experimental
public final class MetricValue<T> {

    private final T value;
    private final MetricAccuracy accuracy;

    private MetricValue(T value, MetricAccuracy accuracy) {
        this.accuracy = accuracy;
        this.value = value;
    }

    /** A value that current runtime state proves. */
    public static <T> MetricValue<T> exact(T value) {
        return new MetricValue<>(
                Objects.requireNonNull(value, "an exact value must not be null"),
                MetricAccuracy.EXACT);
    }

    /** A value that is useful for diagnosis, without a precision guarantee. */
    public static <T> MetricValue<T> bestEffort(T value) {
        return new MetricValue<>(
                Objects.requireNonNull(value, "a best-effort value must not be null"),
                MetricAccuracy.BEST_EFFORT);
    }

    /** The source cannot provide this value. */
    public static <T> MetricValue<T> unsupported() {
        return new MetricValue<>(null, MetricAccuracy.UNSUPPORTED);
    }

    /** The source can provide this value, but not for this observation. */
    public static <T> MetricValue<T> unavailable() {
        return new MetricValue<>(null, MetricAccuracy.UNAVAILABLE);
    }

    /** Returns the value, or {@code null} when it is unsupported or unavailable. */
    public T getValue() {
        return value;
    }

    public MetricAccuracy getAccuracy() {
        return accuracy;
    }

    /** Returns whether a value is carried, which is the case for exact and best-effort values. */
    public boolean isPresent() {
        return value != null;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof MetricValue)) {
            return false;
        }
        MetricValue<?> that = (MetricValue<?>) other;
        return accuracy == that.accuracy && Objects.equals(value, that.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(accuracy, value);
    }

    @Override
    public String toString() {
        return value == null ? accuracy.name() : accuracy + "(" + value + ")";
    }
}
