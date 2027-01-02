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

class MetricValueTest {

    @Test
    void exactAndBestEffortCarryTheirValue() {
        MetricValue<Integer> exact = MetricValue.exact(3);
        MetricValue<Integer> bestEffort = MetricValue.bestEffort(4);

        Assertions.assertEquals(3, exact.getValue());
        Assertions.assertEquals(MetricAccuracy.EXACT, exact.getAccuracy());
        Assertions.assertTrue(exact.isPresent());
        Assertions.assertEquals(4, bestEffort.getValue());
        Assertions.assertEquals(MetricAccuracy.BEST_EFFORT, bestEffort.getAccuracy());
        Assertions.assertTrue(bestEffort.isPresent());
    }

    @Test
    void exactAndBestEffortRejectAMissingValue() {
        Assertions.assertThrows(NullPointerException.class, () -> MetricValue.exact(null));
        Assertions.assertThrows(NullPointerException.class, () -> MetricValue.bestEffort(null));
    }

    @Test
    void unsupportedAndUnavailableCarryNoValue() {
        MetricValue<Integer> unsupported = MetricValue.unsupported();
        MetricValue<Integer> unavailable = MetricValue.unavailable();

        Assertions.assertNull(unsupported.getValue());
        Assertions.assertEquals(MetricAccuracy.UNSUPPORTED, unsupported.getAccuracy());
        Assertions.assertFalse(unsupported.isPresent());
        Assertions.assertNull(unavailable.getValue());
        Assertions.assertEquals(MetricAccuracy.UNAVAILABLE, unavailable.getAccuracy());
        Assertions.assertFalse(unavailable.isPresent());
    }

    @Test
    void anExactZeroIsPresent() {
        Assertions.assertTrue(MetricValue.exact(0).isPresent());
    }

    @Test
    void valuesAreEqualWhenAccuracyAndPayloadAreEqual() {
        Assertions.assertEquals(MetricValue.exact(3), MetricValue.exact(3));
        Assertions.assertEquals(MetricValue.exact(3).hashCode(), MetricValue.exact(3).hashCode());
        Assertions.assertNotEquals(MetricValue.exact(3), MetricValue.exact(4));
        Assertions.assertNotEquals(MetricValue.exact(3), MetricValue.bestEffort(3));
        Assertions.assertEquals(MetricValue.unavailable(), MetricValue.unavailable());
        Assertions.assertNotEquals(MetricValue.unavailable(), MetricValue.unsupported());
        Assertions.assertEquals("EXACT(3)", MetricValue.exact(3).toString());
        Assertions.assertEquals("UNSUPPORTED", MetricValue.unsupported().toString());
    }
}
