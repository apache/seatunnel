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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor;

import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.commons.csv.CSVPrinter;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CopyManagerBatchStatementExecutorTest {

    @Test
    public void testCopyChunksPreserveSurrogatePair() throws Exception {
        char[] chunk = new char[4];
        try (CopyManagerBatchStatementExecutor.CopyBatchReader reader =
                new CopyManagerBatchStatementExecutor.CopyBatchReader(
                        new StringBuilder("ab\uD83D\uDE42z"))) {
            assertEquals(2, reader.read(chunk, 1, 3));
            assertEquals("ab", new String(chunk, 1, 2));
            assertEquals(3, reader.read(chunk, 0, 3));
            assertEquals("\uD83D\uDE42z", new String(chunk, 0, 3));
            assertEquals(-1, reader.read(chunk, 0, 3));
        }
    }

    @Test
    public void testTimeValuePreservesMicroseconds() throws Exception {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("time_col")
                                        .dataType(LocalTimeType.LOCAL_TIME_TYPE)
                                        .build())
                        .build();
        CopyManagerBatchStatementExecutor executor =
                new CopyManagerBatchStatementExecutor("COPY test", tableSchema);
        executor.csvPrinter = new CSVPrinter(new StringBuilder(), executor.csvFormat);

        executor.addToBatch(new SeaTunnelRow(new Object[] {LocalTime.parse("12:34:56.123456")}));
        executor.csvPrinter.flush();

        assertTrue(executor.csvPrinter.getOut().toString().contains("12:34:56.123456"));
    }

    @Test
    public void testTimestampValueKeepsWallClockAndEra() throws Exception {
        TimeZone defaultZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
        try {
            TableSchema tableSchema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.builder()
                                            .name("timestamp_col")
                                            .dataType(LocalTimeType.LOCAL_DATE_TIME_TYPE)
                                            .build())
                            .build();
            CopyManagerBatchStatementExecutor executor =
                    new CopyManagerBatchStatementExecutor("COPY test", tableSchema);
            executor.csvPrinter = new CSVPrinter(new StringBuilder(), executor.csvFormat);

            executor.addToBatch(
                    new SeaTunnelRow(new Object[] {LocalDateTime.parse("2026-03-08T02:30:00")}));
            executor.addToBatch(
                    new SeaTunnelRow(new Object[] {LocalDateTime.parse("1582-10-10T12:00:00")}));
            executor.addToBatch(
                    new SeaTunnelRow(new Object[] {LocalDateTime.parse("-0044-03-15T12:00:00")}));
            executor.addToBatch(
                    new SeaTunnelRow(
                            new Object[] {LocalDateTime.parse("2026-07-01T12:00:00.123456789")}));
            executor.csvPrinter.flush();

            assertEquals(
                    Arrays.asList(
                            "\"2026-03-08 02:30:00\"",
                            "\"1582-10-10 12:00:00\"",
                            "\"0045-03-15 12:00:00 BC\"",
                            "\"2026-07-01 12:00:00.123456789\""),
                    Arrays.asList(executor.csvPrinter.getOut().toString().split("\\R")));
        } finally {
            TimeZone.setDefault(defaultZone);
        }
    }
}
