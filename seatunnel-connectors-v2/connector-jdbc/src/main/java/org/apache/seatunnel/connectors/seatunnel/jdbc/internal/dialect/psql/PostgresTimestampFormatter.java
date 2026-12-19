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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql;

import java.time.LocalDateTime;
import java.time.chrono.IsoEra;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;

/**
 * Formats a SeaTunnel TIMESTAMP value as PostgreSQL {@code timestamp} text.
 *
 * <p>The value is formatted from its own fields, without {@link java.sql.Timestamp} or the JVM
 * default time zone. A value in a daylight saving gap of the JVM zone, or in the 1582 Julian to
 * Gregorian switch, therefore keeps its wall clock value. Years before year 1 use the BC notation.
 */
public final class PostgresTimestampFormatter {

    private static final DateTimeFormatter FORMATTER =
            new DateTimeFormatterBuilder()
                    .appendValue(ChronoField.YEAR_OF_ERA, 4, 10, SignStyle.NORMAL)
                    .appendPattern("-MM-dd HH:mm:ss")
                    .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
                    .toFormatter();

    private PostgresTimestampFormatter() {}

    /**
     * Formats the value with all its fraction digits, for example {@code 2026-03-08 02:30:00.123}
     * or {@code 0045-03-15 12:00:00 BC}.
     *
     * @param value the wall clock value to format
     * @return the {@code timestamp} text
     */
    public static String format(LocalDateTime value) {
        String text = FORMATTER.format(value);
        return value.toLocalDate().getEra() == IsoEra.BCE ? text + " BC" : text;
    }

    /**
     * Formats the value rounded half up to microseconds, as pgjdbc does when it binds a {@link
     * java.sql.Timestamp}.
     *
     * @param value the wall clock value to format
     * @return the {@code timestamp} text with at most six fraction digits
     */
    public static String formatMicros(LocalDateTime value) {
        return format(value.plusNanos(500).truncatedTo(ChronoUnit.MICROS));
    }
}
