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
import java.util.Map;

class SourceEnumeratorMetricsTest {

    private static final Map<String, String> NO_DETAILS = Collections.emptyMap();
    private static final String[] COUNT_NAMES = {
        "pendingSplitCount",
        "assignedSplitCount",
        "inFlightSplitCount",
        "completedSplitCount",
        "unsplitUnitCount"
    };

    private static SourceEnumeratorMetrics metrics(
            MetricValue<Integer> pending,
            MetricValue<Integer> assigned,
            MetricValue<Integer> inFlight,
            MetricValue<Integer> completed,
            MetricValue<Integer> unsplit) {
        return new SourceEnumeratorMetrics(
                SourceEnumeratorMetrics.PHASE_ASSIGNING,
                pending,
                assigned,
                inFlight,
                completed,
                unsplit,
                NO_DETAILS);
    }

    @Test
    void keepsEveryField() {
        SourceEnumeratorMetrics metrics =
                new SourceEnumeratorMetrics(
                        SourceEnumeratorMetrics.PHASE_DISCOVERING,
                        MetricValue.exact(2),
                        MetricValue.exact(5),
                        MetricValue.exact(3),
                        MetricValue.exact(2),
                        MetricValue.bestEffort(7),
                        Collections.singletonMap("tables", "4"));

        Assertions.assertEquals("DISCOVERING", metrics.getPhase());
        Assertions.assertEquals(2, metrics.getPendingSplitCount().getValue());
        Assertions.assertEquals(5, metrics.getAssignedSplitCount().getValue());
        Assertions.assertEquals(3, metrics.getInFlightSplitCount().getValue());
        Assertions.assertEquals(2, metrics.getCompletedSplitCount().getValue());
        Assertions.assertEquals(7, metrics.getUnsplitUnitCount().getValue());
        Assertions.assertEquals(
                MetricAccuracy.BEST_EFFORT, metrics.getUnsplitUnitCount().getAccuracy());
        Assertions.assertEquals(Collections.singletonMap("tables", "4"), metrics.getDetails());
        Assertions.assertThrows(
                UnsupportedOperationException.class, () -> metrics.getDetails().put("k", "v"));
    }

    @Test
    void rejectsEachNegativeCount() {
        for (int i = 0; i < COUNT_NAMES.length; i++) {
            for (boolean exact : new boolean[] {true, false}) {
                int negative = i;
                IllegalArgumentException error =
                        Assertions.assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        metrics(
                                                count(negative == 0, exact),
                                                count(negative == 1, exact),
                                                count(negative == 2, exact),
                                                count(negative == 3, exact),
                                                count(negative == 4, exact)));
                Assertions.assertEquals(
                        COUNT_NAMES[i] + " must not be negative", error.getMessage());
            }
        }
    }

    private static MetricValue<Integer> count(boolean negative, boolean exact) {
        if (!negative) {
            return MetricValue.unavailable();
        }
        return exact ? MetricValue.exact(-1) : MetricValue.bestEffort(-1);
    }

    @Test
    void rejectsExactCountsThatContradictEachOther() {
        IllegalArgumentException sum =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                metrics(
                                        MetricValue.exact(0),
                                        MetricValue.exact(4),
                                        MetricValue.exact(1),
                                        MetricValue.exact(2),
                                        MetricValue.exact(0)));
        Assertions.assertEquals(
                "assignedSplitCount must equal inFlightSplitCount plus completedSplitCount",
                sum.getMessage());

        IllegalArgumentException inFlight =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                metrics(
                                        MetricValue.exact(0),
                                        MetricValue.exact(2),
                                        MetricValue.exact(3),
                                        MetricValue.unsupported(),
                                        MetricValue.exact(0)));
        Assertions.assertEquals(
                "inFlightSplitCount must not exceed assignedSplitCount", inFlight.getMessage());

        IllegalArgumentException completed =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                metrics(
                                        MetricValue.exact(0),
                                        MetricValue.exact(2),
                                        MetricValue.unavailable(),
                                        MetricValue.exact(3),
                                        MetricValue.exact(0)));
        Assertions.assertEquals(
                "completedSplitCount must not exceed assignedSplitCount", completed.getMessage());
    }

    @Test
    void comparesOnlyExactCounts() {
        Assertions.assertDoesNotThrow(
                () ->
                        metrics(
                                MetricValue.exact(0),
                                MetricValue.exact(2),
                                MetricValue.bestEffort(5),
                                MetricValue.exact(1),
                                MetricValue.exact(0)));
        Assertions.assertDoesNotThrow(
                () ->
                        metrics(
                                MetricValue.exact(0),
                                MetricValue.bestEffort(2),
                                MetricValue.exact(5),
                                MetricValue.exact(9),
                                MetricValue.exact(0)));
    }

    @Test
    void anEnumeratorThatIsNeverToldAboutCompletionReportsItUnsupported() {
        SourceEnumeratorMetrics metrics =
                metrics(
                        MetricValue.exact(1),
                        MetricValue.exact(3),
                        MetricValue.exact(3),
                        MetricValue.unsupported(),
                        MetricValue.exact(0));

        Assertions.assertEquals(3, metrics.getInFlightSplitCount().getValue());
        Assertions.assertNull(metrics.getCompletedSplitCount().getValue());
        Assertions.assertEquals(
                MetricAccuracy.UNSUPPORTED, metrics.getCompletedSplitCount().getAccuracy());
    }

    @Test
    void anEnumeratorThatIsNeverToldAboutCompletionHasEveryAssignedSplitInFlight() {
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                metrics(
                                        MetricValue.exact(0),
                                        MetricValue.exact(3),
                                        MetricValue.exact(2),
                                        MetricValue.unsupported(),
                                        MetricValue.exact(0)));

        Assertions.assertEquals(
                "inFlightSplitCount must equal assignedSplitCount"
                        + " when completedSplitCount is unsupported",
                error.getMessage());
        Assertions.assertDoesNotThrow(
                () ->
                        metrics(
                                MetricValue.exact(0),
                                MetricValue.exact(3),
                                MetricValue.exact(2),
                                MetricValue.unavailable(),
                                MetricValue.exact(0)));
    }

    @Test
    void acceptsTheLargestConsistentExactCounts() {
        Assertions.assertDoesNotThrow(
                () ->
                        metrics(
                                MetricValue.exact(Integer.MAX_VALUE),
                                MetricValue.exact(Integer.MAX_VALUE),
                                MetricValue.exact(Integer.MAX_VALUE - 1),
                                MetricValue.exact(1),
                                MetricValue.exact(Integer.MAX_VALUE)));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        metrics(
                                MetricValue.exact(0),
                                MetricValue.exact(Integer.MAX_VALUE),
                                MetricValue.exact(Integer.MAX_VALUE),
                                MetricValue.exact(Integer.MAX_VALUE),
                                MetricValue.exact(0)));
    }

    @Test
    void requiresEveryArgument() {
        MetricValue<Integer> zero = MetricValue.exact(0);

        Assertions.assertThrows(
                NullPointerException.class,
                () -> new SourceEnumeratorMetrics(null, zero, zero, zero, zero, zero, NO_DETAILS));
        Assertions.assertThrows(
                NullPointerException.class, () -> metrics(null, zero, zero, zero, zero));
        Assertions.assertThrows(
                NullPointerException.class, () -> metrics(zero, null, zero, zero, zero));
        Assertions.assertThrows(
                NullPointerException.class, () -> metrics(zero, zero, null, zero, zero));
        Assertions.assertThrows(
                NullPointerException.class, () -> metrics(zero, zero, zero, null, zero));
        Assertions.assertThrows(
                NullPointerException.class, () -> metrics(zero, zero, zero, zero, null));
        Assertions.assertThrows(
                NullPointerException.class,
                () ->
                        new SourceEnumeratorMetrics(
                                SourceEnumeratorMetrics.PHASE_ASSIGNING,
                                zero,
                                zero,
                                zero,
                                zero,
                                zero,
                                null));
    }

    @Test
    void appliesThePhaseAndDetailLimits() {
        MetricValue<Integer> zero = MetricValue.exact(0);
        String longPhase = SourcePositionTest.repeat('P', SourceMetricsChecks.MAX_PHASE_LENGTH + 1);
        String longValue =
                SourcePositionTest.repeat('x', SourceMetricsChecks.MAX_DETAIL_LENGTH + 1);

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourceEnumeratorMetrics(" ", zero, zero, zero, zero, zero, NO_DETAILS));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceEnumeratorMetrics(
                                longPhase, zero, zero, zero, zero, zero, NO_DETAILS));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourceEnumeratorMetrics(
                                SourceEnumeratorMetrics.PHASE_COMPLETED,
                                zero,
                                zero,
                                zero,
                                zero,
                                zero,
                                Collections.singletonMap("k", longValue)));
    }
}
