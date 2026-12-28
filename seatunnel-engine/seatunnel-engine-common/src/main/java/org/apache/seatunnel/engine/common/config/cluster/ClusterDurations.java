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

package org.apache.seatunnel.engine.common.config.cluster;

import java.util.Locale;

/**
 * Parses the duration values of the cluster section.
 *
 * <p>Values may carry a unit suffix ({@code ms}, {@code s}, {@code m}, {@code h}); a bare number is
 * milliseconds. Rejecting unknown suffixes keeps a typo from silently becoming a different timeout.
 */
public final class ClusterDurations {

    private ClusterDurations() {}

    /**
     * Parses a duration into milliseconds.
     *
     * @param value configured value, for example {@code 5s} or {@code 5000}
     * @param key configuration key used in the error message
     * @return duration in milliseconds, always positive
     * @throws IllegalArgumentException when the value is malformed or not positive
     */
    public static long parseMillis(String value, String key) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(key + " must not be empty");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        long multiplier;
        String number;
        if (normalized.endsWith("ms")) {
            multiplier = 1L;
            number = normalized.substring(0, normalized.length() - 2);
        } else if (normalized.endsWith("s")) {
            multiplier = 1_000L;
            number = normalized.substring(0, normalized.length() - 1);
        } else if (normalized.endsWith("m")) {
            multiplier = 60_000L;
            number = normalized.substring(0, normalized.length() - 1);
        } else if (normalized.endsWith("h")) {
            multiplier = 3_600_000L;
            number = normalized.substring(0, normalized.length() - 1);
        } else {
            multiplier = 1L;
            number = normalized;
        }
        long parsed;
        try {
            parsed = Long.parseLong(number.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    key + " must be a duration such as 5s or 5000ms, got '" + value + "'", e);
        }
        if (parsed <= 0 || parsed > Long.MAX_VALUE / multiplier) {
            throw new IllegalArgumentException(
                    key + " must be a positive duration, got '" + value + "'");
        }
        return parsed * multiplier;
    }
}
