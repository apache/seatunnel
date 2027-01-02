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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import java.math.BigInteger;
import java.time.Instant;

/**
 * Converts native UNIX timestamps to the selected line protocol precision.
 *
 * <p>Range checks use nanoseconds without overflowing intermediate arithmetic.
 */
enum InfluxV2Precision {
    NANOSECONDS("ns", 1),
    MICROSECONDS("us", 1000),
    MILLISECONDS("ms", 1000000),
    SECONDS("s", 1000000000);

    private static final BigInteger NANOS_PER_SECOND = BigInteger.valueOf(1000000000);
    private static final BigInteger MAXIMUM = BigInteger.valueOf(9223372036854775806L);
    private static final BigInteger MINIMUM = MAXIMUM.negate();

    final String wire;
    private final BigInteger nanosPerTick;

    InfluxV2Precision(String wire, int nanosPerTick) {
        this.wire = wire;
        this.nanosPerTick = BigInteger.valueOf(nanosPerTick);
    }

    static InfluxV2Precision parse(String wire) {
        for (InfluxV2Precision precision : values()) {
            if (precision.wire.equals(wire)) {
                return precision;
            }
        }
        throw InfluxV2Config.invalid("precision");
    }

    /**
     * Floors a typed UTC instant to the configured precision.
     *
     * <p>Flooring before the epoch keeps negative fractional instants in their original time unit.
     */
    String time(Instant instant) throws InfluxV2Exception {
        BigInteger nanos =
                BigInteger.valueOf(instant.getEpochSecond())
                        .multiply(NANOS_PER_SECOND)
                        .add(BigInteger.valueOf(instant.getNano()));
        requireRange(nanos);
        BigInteger[] ticks = nanos.divideAndRemainder(nanosPerTick);
        BigInteger rounded = ticks[1].signum() < 0 ? ticks[0].subtract(BigInteger.ONE) : ticks[0];
        return time(rounded);
    }

    String time(BigInteger ticks) throws InfluxV2Exception {
        requireRange(ticks.multiply(nanosPerTick));
        return ticks.toString();
    }

    private static void requireRange(BigInteger nanos) throws InfluxV2Exception {
        if (nanos.compareTo(MINIMUM) < 0 || nanos.compareTo(MAXIMUM) > 0) {
            throw new InfluxV2Exception("time_field exceeds the native timestamp range");
        }
    }
}
