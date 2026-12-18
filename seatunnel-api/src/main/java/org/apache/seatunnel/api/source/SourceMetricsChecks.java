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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Validation shared by {@link SourceReaderMetrics} and {@link SourceEnumeratorMetrics}. */
final class SourceMetricsChecks {

    static final int MAX_PHASE_LENGTH = 64;
    static final int MAX_SPLIT_ID_LENGTH = 1024;
    static final int MAX_DETAILS = 32;
    static final int MAX_DETAIL_LENGTH = 256;

    private SourceMetricsChecks() {}

    static String name(String what, String value, int maxLength) {
        Objects.requireNonNull(value, what + " must not be null");
        if (value.length() > maxLength || isBlank(value)) {
            throw new IllegalArgumentException(
                    what + " must have 1 to " + maxLength + " characters and must not be blank");
        }
        return withoutControls(what, value);
    }

    private static String withoutControls(String what, String value) {
        for (int i = 0; i < value.length(); i++) {
            if (Character.isISOControl(value.charAt(i))) {
                throw new IllegalArgumentException(what + " must not contain control characters");
            }
        }
        return value;
    }

    static boolean isBlank(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!Character.isWhitespace(c) && !Character.isSpaceChar(c)) {
                return false;
            }
        }
        return true;
    }

    static MetricValue<Integer> count(String name, MetricValue<Integer> count) {
        Objects.requireNonNull(count, name + " must not be null");
        if (count.isPresent() && count.getValue() < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return count;
    }

    static Map<String, String> details(Map<String, String> details) {
        Objects.requireNonNull(details, "details must not be null");
        Map<String, String> copy = new LinkedHashMap<>();
        for (Map.Entry<String, String> detail : details.entrySet()) {
            if (copy.size() == MAX_DETAILS) {
                throw new IllegalArgumentException(
                        "details must not have more than " + MAX_DETAILS + " entries");
            }
            String value =
                    Objects.requireNonNull(detail.getValue(), "detail value must not be null");
            if (value.length() > MAX_DETAIL_LENGTH) {
                throw new IllegalArgumentException(
                        "detail value must not have more than "
                                + MAX_DETAIL_LENGTH
                                + " characters");
            }
            copy.put(
                    name("detail key", detail.getKey(), MAX_DETAIL_LENGTH),
                    withoutControls("detail value", value));
        }
        return Collections.unmodifiableMap(copy);
    }
}
