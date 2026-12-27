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

package io.debezium.connector.mysql;

import org.junit.jupiter.api.Test;

import static io.debezium.connector.mysql.GtidUtils.fixRestoredGtidSet;
import static io.debezium.connector.mysql.GtidUtils.mergeGtidSetInto;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Unit test for {@link GtidUtils}. */
class GtidUtilsTest {
    private static final String A = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String B = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
    private static final String C = "cccccccc-cccc-cccc-cccc-cccccccccccc";

    @Test
    void testTaggedResumeKeepsGapsAndDoesNotSkipNewTags() {
        String executed = A + ":1-10:blue:1-10:green:1-10";
        String checkpoint = A + ":1-9:blue:1-2:5-8";
        assertEquals(checkpoint, GtidUtils.taggedResumeSet(executed, checkpoint, "", null, false));
        assertEquals(A + ":1-9", GtidUtils.taggedResumeSet(executed, A + ":1-9", "", null, false));
    }

    @Test
    void testTaggedResumeFiltersByServerAndRespectsNewChannelPosition() {
        String saved = A + ":blue:1-2";
        String other = B + ":green:1-9";
        String executed = A + ":blue:1-3," + other;
        assertEquals(saved, GtidUtils.taggedResumeSet(executed, saved, "", null, true));
        assertEquals(
                saved + "," + other, GtidUtils.taggedResumeSet(executed, saved, "", null, false));
        assertEquals(
                saved + "," + other,
                GtidUtils.taggedResumeSet(executed, saved, other, A::equals, true));
    }

    @Test
    void testTaggedResumeRejectsMissingAndPurgedTransactions() {
        String saved = A + ":blue:1-9";
        String other = A + ":green:1-9";
        assertThrows(
                IllegalStateException.class,
                () -> GtidUtils.taggedResumeSet(other, saved, "", null, true));
        assertThrows(
                IllegalStateException.class,
                () -> GtidUtils.taggedResumeSet(saved + ":green:1-9", saved, other, null, true));
    }

    @Test
    void testFixingRestoredGtidSet() {
        GtidSet serverGtidSet = new GtidSet(A + ":1-100");
        GtidSet restoredGtidSet = new GtidSet(A + ":30-100");
        assertEquals(A + ":1-100", fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet = new GtidSet(A + ":1-100");
        restoredGtidSet = new GtidSet(A + ":30-50");
        assertEquals(A + ":1-50", fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet = new GtidSet(A + ":1-100:102-200," + B + ":20-200");
        restoredGtidSet = new GtidSet(A + ":106-150");
        assertEquals(
                A + ":1-100:102-150," + B + ":20-200",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet = new GtidSet(A + ":1-100:102-200," + B + ":20-200");
        restoredGtidSet = new GtidSet(A + ":106-150," + C + ":1-100");
        assertEquals(
                A + ":1-100:102-150," + B + ":20-200," + C + ":1-100",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet = new GtidSet(A + ":1-100:102-200," + B + ":20-200");
        restoredGtidSet = new GtidSet(A + ":106-150:152-200," + C + ":1-100");
        assertEquals(
                A + ":1-100:102-200," + B + ":20-200," + C + ":1-100",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());
    }

    @Test
    void testMergingGtidSets() {
        GtidSet base = new GtidSet(A + ":1-100");
        GtidSet toMerge = new GtidSet(A + ":1-10");
        assertEquals(A + ":1-100", mergeGtidSetInto(base, toMerge).toString());

        base = new GtidSet(A + ":1-100");
        toMerge = new GtidSet(B + ":1-10");
        assertEquals(A + ":1-100," + B + ":1-10", mergeGtidSetInto(base, toMerge).toString());

        base = new GtidSet(A + ":1-100," + C + ":1-100");
        toMerge = new GtidSet(A + ":1-10," + B + ":1-10");
        assertEquals(
                A + ":1-100," + B + ":1-10," + C + ":1-100",
                mergeGtidSetInto(base, toMerge).toString());
    }
}
