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

package org.apache.seatunnel.api.cdc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

class CdcProgressModelTest {

    @Test
    void filteredPositionCopiesOnceAndPreservesConstructorNullSemantics() {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("pos", "10");
        values.put("optional", null);
        CdcProgressPosition filtered = CdcProgressPosition.copyOfNonNullValues("TEST", 1, values);
        CdcProgressPosition ordinary = new CdcProgressPosition("TEST", 1, values);
        values.put("pos", "20");
        Assertions.assertEquals(Collections.singletonMap("pos", "10"), filtered.getValues());
        Assertions.assertTrue(ordinary.getValues().containsKey("optional"));
        Assertions.assertThrows(
                UnsupportedOperationException.class, () -> filtered.getValues().clear());
        Assertions.assertTrue(
                CdcProgressPosition.copyOfNonNullValues(
                                "TEST", 1, Collections.singletonMap("optional", null))
                        .getValues()
                        .isEmpty());
    }

    @Test
    void testPositionDefensivelyCopiesValues() {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("file", "mysql-bin.000001");

        CdcProgressPosition position = new CdcProgressPosition("MYSQL_BINLOG", 1, values);
        values.put("pos", "100");

        Assertions.assertEquals(
                Collections.singletonMap("file", "mysql-bin.000001"), position.getValues());
        Assertions.assertThrows(
                UnsupportedOperationException.class, () -> position.getValues().put("pos", "200"));
    }

    @Test
    void testEnumeratorReportRejectsInvalidCounts() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new CdcEnumeratorProgressReport(
                                "MySQL-CDC",
                                CdcSnapshotAssignmentStatus.ASSIGNING,
                                CdcProgressValue.exact(-1),
                                CdcProgressValue.exact(0),
                                CdcProgressValue.exact(-1),
                                CdcProgressValue.exact(0),
                                CdcProgressValue.exact(0)));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new CdcEnumeratorProgressReport(
                                "MySQL-CDC",
                                CdcSnapshotAssignmentStatus.ASSIGNING,
                                CdcProgressValue.exact(2),
                                CdcProgressValue.exact(0),
                                CdcProgressValue.exact(1),
                                CdcProgressValue.exact(0),
                                CdcProgressValue.exact(0)));
    }

    @Test
    void testEnumeratorReportRejectsEachNegativeCountIndependently() {
        String[] countNames = {
            "assignedSplitCount",
            "completedSplitCount",
            "runningSplitCount",
            "preparedRemainingSplitCount",
            "remainingUnchunkedTableCount"
        };
        for (int i = 0; i < countNames.length; i++) {
            int[] counts = new int[countNames.length];
            counts[i] = -1;
            IllegalArgumentException error =
                    Assertions.assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    new CdcEnumeratorProgressReport(
                                            "MySQL-CDC",
                                            CdcSnapshotAssignmentStatus.ASSIGNING,
                                            CdcProgressValue.exact(counts[0]),
                                            CdcProgressValue.exact(counts[1]),
                                            CdcProgressValue.exact(counts[2]),
                                            CdcProgressValue.exact(counts[3]),
                                            CdcProgressValue.exact(counts[4])));
            Assertions.assertEquals(countNames[i] + " must not be negative", error.getMessage());
        }
    }

    @Test
    void testUnsupportedAndUnavailableValuesCarryNoPayload() {
        CdcProgressValue<Integer> unsupported = CdcProgressValue.unsupported();
        CdcProgressValue<Integer> unavailable = CdcProgressValue.unavailable();

        Assertions.assertNull(unsupported.getValue());
        Assertions.assertEquals(CdcProgressAccuracy.UNSUPPORTED, unsupported.getAccuracy());
        Assertions.assertNull(unavailable.getValue());
        Assertions.assertEquals(CdcProgressAccuracy.UNAVAILABLE, unavailable.getAccuracy());
    }

    @Test
    void testProgressValueDoesNotRequireJavaSerialization() {
        Object value = new Object();

        Assertions.assertSame(value, CdcProgressValue.exact(value).getValue());
    }

    @Test
    void testReaderReportRequiresConnectorLifecycleAndPosition() {
        CdcProgressValue<CdcProgressPosition> unavailable = CdcProgressValue.unavailable();

        Assertions.assertThrows(
                NullPointerException.class,
                () ->
                        new CdcReaderProgressReport(
                                null, CdcProgressLifecycle.UNKNOWN, null, unavailable, 0L, null));
        Assertions.assertThrows(
                NullPointerException.class,
                () -> new CdcReaderProgressReport("MySQL-CDC", null, null, unavailable, 0L, null));
        Assertions.assertThrows(
                NullPointerException.class,
                () ->
                        new CdcReaderProgressReport(
                                "MySQL-CDC", CdcProgressLifecycle.UNKNOWN, null, null, 0L, null));
    }

    @Test
    void testReaderReportKeepsOptionalFieldsNullable() {
        CdcReaderProgressReport report =
                new CdcReaderProgressReport(
                        "MySQL-CDC",
                        CdcProgressLifecycle.COMPLETED,
                        null,
                        CdcProgressValue.unavailable(),
                        0L,
                        null);

        Assertions.assertEquals(CdcProgressLifecycle.COMPLETED, report.getLifecycle());
        Assertions.assertNull(report.getActiveSplitId());
        Assertions.assertNull(report.getLastSourceEventAt());
        Assertions.assertEquals(0L, report.getLastPositionChangeAt());
        Assertions.assertEquals(
                CdcProgressAccuracy.UNAVAILABLE, report.getCurrentConsumedPosition().getAccuracy());
    }
}
