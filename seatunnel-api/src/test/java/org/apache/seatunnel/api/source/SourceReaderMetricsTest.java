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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

class SourceReaderMetricsTest {

    private static final Map<String, String> NO_DETAILS = Collections.emptyMap();

    private static MetricValue<SourcePosition> position(String rows) {
        return MetricValue.exact(
                new SourcePosition("FILE", 1, Collections.singletonMap("rows", rows)));
    }

    @Test
    void keepsEveryField() {
        MetricValue<SourcePosition> position = position("7");

        SourceReaderMetrics metrics =
                new SourceReaderMetrics(
                        SourceReaderMetrics.PHASE_READING,
                        "a.csv",
                        position,
                        1_000L,
                        900L,
                        Collections.singletonMap("format", "csv"));

        Assertions.assertEquals("READING", metrics.getPhase());
        Assertions.assertEquals("a.csv", metrics.getActiveSplitId());
        Assertions.assertSame(position, metrics.getPosition());
        Assertions.assertEquals(1_000L, metrics.getLastPositionChangeAt());
        Assertions.assertEquals(900L, metrics.getLastSourceEventAt());
        Assertions.assertEquals(Collections.singletonMap("format", "csv"), metrics.getDetails());
    }

    @Test
    void aReaderThatHasReadNothingReportsNoSplitPositionOrTimes() {
        SourceReaderMetrics metrics =
                new SourceReaderMetrics(
                        SourceReaderMetrics.PHASE_UNKNOWN,
                        null,
                        MetricValue.unavailable(),
                        0L,
                        null,
                        NO_DETAILS);

        Assertions.assertNull(metrics.getActiveSplitId());
        Assertions.assertFalse(metrics.getPosition().isPresent());
        Assertions.assertEquals(0L, metrics.getLastPositionChangeAt());
        Assertions.assertNull(metrics.getLastSourceEventAt());
        Assertions.assertTrue(metrics.getDetails().isEmpty());
    }

    @Test
    void aPositionNeedsTheSplitThatProducedIt() {
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                new SourceReaderMetrics(
                                        SourceReaderMetrics.PHASE_READING,
                                        null,
                                        position("1"),
                                        1L,
                                        null,
                                        NO_DETAILS));
        Assertions.assertEquals(
                "activeSplitId must name the split that produced the position", error.getMessage());

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceReaderMetrics(
                                SourceReaderMetrics.PHASE_READING,
                                null,
                                MetricValue.bestEffort(
                                        new SourcePosition(
                                                "FILE", 1, Collections.singletonMap("rows", "0"))),
                                0L,
                                null,
                                NO_DETAILS));
    }

    @Test
    void aSplitWithoutAPositionIsAllowed() {
        SourceReaderMetrics metrics =
                new SourceReaderMetrics(
                        "SNAPSHOT", "db.t:0", MetricValue.unavailable(), 0L, null, NO_DETAILS);

        Assertions.assertEquals("SNAPSHOT", metrics.getPhase());
        Assertions.assertEquals("db.t:0", metrics.getActiveSplitId());
    }

    @Test
    void requiresPhasePositionAndDetails() {
        MetricValue<SourcePosition> unavailable = MetricValue.unavailable();

        Assertions.assertThrows(
                NullPointerException.class,
                () -> new SourceReaderMetrics(null, null, unavailable, 0L, null, NO_DETAILS));
        Assertions.assertThrows(
                NullPointerException.class,
                () ->
                        new SourceReaderMetrics(
                                SourceReaderMetrics.PHASE_UNKNOWN,
                                null,
                                null,
                                0L,
                                null,
                                NO_DETAILS));
        Assertions.assertThrows(
                NullPointerException.class,
                () ->
                        new SourceReaderMetrics(
                                SourceReaderMetrics.PHASE_UNKNOWN,
                                null,
                                unavailable,
                                0L,
                                null,
                                null));
    }

    @Test
    void rejectsABlankOrOverlongPhase() {
        MetricValue<SourcePosition> unavailable = MetricValue.unavailable();
        String atLimit = SourcePositionTest.repeat('P', SourceMetricsChecks.MAX_PHASE_LENGTH);

        Assertions.assertEquals(
                atLimit,
                new SourceReaderMetrics(atLimit, null, unavailable, 0L, null, NO_DETAILS)
                        .getPhase());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourceReaderMetrics("", null, unavailable, 0L, null, NO_DETAILS));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourceReaderMetrics("  ", null, unavailable, 0L, null, NO_DETAILS));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceReaderMetrics(
                                atLimit + "P", null, unavailable, 0L, null, NO_DETAILS));
    }

    @Test
    void rejectsAPhaseWithControlCharactersOrOnlyUnicodeSpaces() {
        MetricValue<SourcePosition> unavailable = MetricValue.unavailable();

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceReaderMetrics(
                                "READING\nCOMPLETED", null, unavailable, 0L, null, NO_DETAILS));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceReaderMetrics(
                                "READING\u0000", null, unavailable, 0L, null, NO_DETAILS));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourceReaderMetrics("\u00a0", null, unavailable, 0L, null, NO_DETAILS));
    }

    @Test
    void keepsTheFullSplitIdAndRejectsInvalidIds() {
        String limit = SourcePositionTest.repeat('x', 1024);
        Assertions.assertEquals(limit, withSplitId(limit).getActiveSplitId());
        Assertions.assertThrows(IllegalArgumentException.class, () -> withSplitId(limit + "y"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> withSplitId("db\ntable"));
    }

    private static SourceReaderMetrics withSplitId(String id) {
        return new SourceReaderMetrics(
                SourceReaderMetrics.PHASE_READING, id, position("7"), 1L, null, NO_DETAILS);
    }

    @Test
    void rejectsABlankActiveSplitId() {
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                new SourceReaderMetrics(
                                        SourceReaderMetrics.PHASE_READING,
                                        " ",
                                        MetricValue.unavailable(),
                                        0L,
                                        null,
                                        NO_DETAILS));

        Assertions.assertTrue(error.getMessage().contains("activeSplitId"));
    }

    @Test
    void rejectsANegativePositionChangeTime() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceReaderMetrics(
                                SourceReaderMetrics.PHASE_READING,
                                "a.csv",
                                position("1"),
                                -1L,
                                null,
                                NO_DETAILS));
    }

    @Test
    void copiesDetailsAndExposesThemReadOnly() {
        Map<String, String> details = new LinkedHashMap<>();
        details.put("table", "db.t");

        SourceReaderMetrics metrics =
                new SourceReaderMetrics(
                        SourceReaderMetrics.PHASE_READING,
                        "s",
                        MetricValue.unavailable(),
                        0L,
                        null,
                        details);
        details.put("late", "x");

        Assertions.assertEquals(Collections.singletonMap("table", "db.t"), metrics.getDetails());
        Assertions.assertThrows(
                UnsupportedOperationException.class, () -> metrics.getDetails().put("k", "v"));
    }

    @Test
    void rejectsControlCharactersInDetailValuesButAllowsEmptyText() {
        Assertions.assertEquals(
                "", withDetails(Collections.singletonMap("table", "")).get("table"));
        for (String value : new String[] {"db\nt", "db\rt", "db\u007ft", "db\u009ft"}) {
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> withDetails(Collections.singletonMap("table", value)));
        }
    }

    @Test
    void boundsDetails() {
        Map<String, String> atLimit = new LinkedHashMap<>();
        for (int i = 0; i < SourceMetricsChecks.MAX_DETAILS; i++) {
            atLimit.put("k" + i, "v");
        }
        Map<String, String> tooMany = new LinkedHashMap<>(atLimit);
        tooMany.put("one-more", "v");
        String longest = SourcePositionTest.repeat('x', SourceMetricsChecks.MAX_DETAIL_LENGTH);

        Assertions.assertEquals(SourceMetricsChecks.MAX_DETAILS, withDetails(atLimit).size());
        Assertions.assertEquals(
                longest, withDetails(Collections.singletonMap(longest, longest)).get(longest));
        Assertions.assertThrows(IllegalArgumentException.class, () -> withDetails(tooMany));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> withDetails(Collections.singletonMap("k", longest + "x")));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> withDetails(Collections.singletonMap(longest + "x", "v")));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> withDetails(Collections.singletonMap("", "v")));
        Assertions.assertThrows(
                NullPointerException.class, () -> withDetails(Collections.singletonMap("k", null)));
        Assertions.assertThrows(
                NullPointerException.class, () -> withDetails(Collections.singletonMap(null, "v")));
    }

    private static Map<String, String> withDetails(Map<String, String> details) {
        return new SourceReaderMetrics(
                        SourceReaderMetrics.PHASE_READING,
                        null,
                        MetricValue.unavailable(),
                        0L,
                        null,
                        details)
                .getDetails();
    }
}
