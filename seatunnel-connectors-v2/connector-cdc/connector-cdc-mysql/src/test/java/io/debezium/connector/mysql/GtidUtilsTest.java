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

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.MySqlGtid;
import com.github.shyiko.mysql.binlog.event.PreviousGtidSetEventData;

import static io.debezium.connector.mysql.GtidUtils.fixRestoredGtidSet;
import static io.debezium.connector.mysql.GtidUtils.mergeGtidSetInto;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit test for {@link GtidUtils}. */
class GtidUtilsTest {
    private static final String A = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final String B = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
    private static final String C = "cccccccc-cccc-cccc-cccc-cccccccccccc";

    private static Event event(EventType type, long start, EventData data) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setEventLength(30);
        header.setNextPosition(start + 30);
        return new Event(header, data);
    }

    private static Event tagged(String gtid) {
        GtidTaggedEventData data =
                new GtidTaggedEventData(
                        MySqlGtid.fromString(gtid), (byte) 0, 0, 0, 0, 0, 60, 0, 0, 0);
        return event(EventType.GTID_TAGGED, 34, data);
    }

    @Test
    void testFileHeaderKeepsIdleTagsAndUncommittedProgress() {
        TaggedBinlogStartup startup = new TaggedBinlogStartup(124);
        assertFalse(startup.consume(event(EventType.FORMAT_DESCRIPTION, 4, null)));
        String previous = A + ":1-18:blue:1-2:green:1-2";
        assertFalse(
                startup.consume(
                        event(
                                EventType.PREVIOUS_GTIDS,
                                34,
                                new PreviousGtidSetEventData(previous))));
        GtidEventData first =
                new GtidEventData(MySqlGtid.fromString(A + ":19"), (byte) 0, 0, 0, 0, 0, 60, 0, 0);
        assertFalse(startup.consume(event(EventType.GTID, 64, first)));
        assertEquals(previous, startup.completed().toString());
        assertTrue(startup.consume(event(EventType.XID, 94, null)));
        assertEquals(A + ":1-19:blue:1-2:green:1-2", startup.completed().toString());
    }

    @Test
    void testTimestampStartAndMalformedFile() {
        TaggedBinlogStartup startup = new TaggedBinlogStartup(0);
        assertTrue(
                startup.consume(
                        event(
                                EventType.PREVIOUS_GTIDS,
                                4,
                                new PreviousGtidSetEventData(A + ":blue:1-10"))));
        assertEquals(A + ":blue:1-10", startup.completed().toString());
        assertThrows(
                IllegalStateException.class,
                () -> new TaggedBinlogStartup(94).consume(event(EventType.GTID, 4, null)));
        assertThrows(
                IllegalStateException.class,
                () -> new TaggedBinlogStartup(94).consume(event(EventType.INCIDENT, 4, null)));
    }

    @Test
    void testPositionalPrefixRetainedOrPurged() {
        String available = A + ":blue:1-500";
        TaggedBinlogStartup startup = new TaggedBinlogStartup(34);
        startup.consume(
                event(
                        EventType.PREVIOUS_GTIDS,
                        4,
                        new PreviousGtidSetEventData(A + ":blue:1-299")));
        startup.completed().add(A + ":blue:300");
        String saved = startup.completed().toString();
        assertEquals(
                A + ":blue:1-300",
                GtidUtils.taggedResumeSet(available, saved, "", null, true, false));
        assertEquals(
                A + ":blue:1-300",
                GtidUtils.taggedResumeSet(available, saved, A + ":blue:1-299", null, true, false));
    }

    @Test
    void testOutOfOrderTransactionAndIdleTagsAcrossServers() {
        String available = A + ":blue:1-500:green:1-10," + B + ":blue:1-20";
        String previous = A + ":blue:1-200:green:1-9," + B + ":blue:1-10";
        TaggedBinlogStartup startup = new TaggedBinlogStartup(94);
        startup.consume(event(EventType.PREVIOUS_GTIDS, 4, new PreviousGtidSetEventData(previous)));
        startup.consume(tagged(A + ":blue:300"));
        assertTrue(startup.consume(event(EventType.XID, 64, null)));
        String saved = startup.completed().toString();
        assertEquals(
                A + ":blue:1-200:300-300:green:1-9," + B + ":blue:1-10",
                GtidUtils.taggedResumeSet(available, saved, previous, null, true, false));
        assertThrows(
                IllegalStateException.class,
                () ->
                        GtidUtils.taggedResumeSet(
                                available, saved, A + ":blue:201", null, true, false));
        startup.completed().add(A + ":blue:201");
        assertEquals(
                A + ":blue:1-201:300-300:green:1-9," + B + ":blue:1-10",
                startup.completed().toString());
    }

    @Test
    void testRejectPartialTransactionOrMissingHistory() {
        TaggedBinlogStartup startup = new TaggedBinlogStartup(64);
        startup.consume(
                event(EventType.PREVIOUS_GTIDS, 4, new PreviousGtidSetEventData(A + ":blue:1-9")));
        assertThrows(IllegalArgumentException.class, () -> startup.consume(tagged(A + ":blue:10")));
        assertFalse(startup.isComplete());
        assertFalse(startup.consume(event(EventType.XID, 64, null)));
        assertEquals(A + ":blue:1-9", startup.completed().toString());
        assertThrows(
                IllegalStateException.class,
                () -> new TaggedBinlogStartup(64).consume(tagged(A + ":blue:10")));
    }

    @Test
    void testLegacyPositionWithRetainedPrefix() {
        assertEquals(
                A + ":1-303",
                GtidUtils.taggedResumeSet(
                        A + ":1-304:blue:1-2", A + ":300-303", "", null, true, true));
    }

    @Test
    void testLegacyPositionWithPurgedPrefix() {
        assertEquals(
                A + ":1-303",
                GtidUtils.taggedResumeSet(
                        A + ":1-304:blue:1-2", A + ":300-303", A + ":1-299", null, true, true));
    }

    @Test
    void testLegacyPositionPreservesGapsAndNewTagsAcrossServers() {
        String available = A + ":1-4:8-20:blue:1-2," + B + ":1-9:green:1";
        String saved = A + ":10-11:14-15," + B + ":5-6";
        assertEquals(
                A + ":1-4:8-11:14-15," + B + ":1-6",
                GtidUtils.taggedResumeSet(available, saved, "", null, true, true));
        for (String missing : new String[] {A + ":12", A + ":blue:1", B + ":7"}) {
            assertThrows(
                    IllegalStateException.class,
                    () -> GtidUtils.taggedResumeSet(available, saved, missing, null, true, true));
        }
    }

    @Test
    void testExplicitOrAlreadyTaggedCheckpointKeepsExactIntervals() {
        String available = A + ":1-304:blue:1-2";
        String explicit = A + ":300-303";
        String tagged = explicit + ":blue:1-1";
        assertEquals(
                explicit, GtidUtils.taggedResumeSet(available, explicit, "", null, true, false));
        assertEquals(tagged, GtidUtils.taggedResumeSet(available, tagged, "", null, true, true));
        assertThrows(
                IllegalStateException.class,
                () ->
                        GtidUtils.taggedResumeSet(
                                available, explicit, A + ":1-299", null, true, false));
    }

    @Test
    void testExplicitGtidDoesNotInferSkippedPrefix() {
        String available = A + ":blue:1-500";
        String saved = A + ":blue:300-500";
        assertEquals(saved, GtidUtils.taggedResumeSet(available, saved, "", null, true, false));
        assertThrows(
                IllegalStateException.class,
                () ->
                        GtidUtils.taggedResumeSet(
                                available, saved, A + ":blue:1-299", null, true, false));
    }

    @Test
    void testTaggedResumeKeepsGapsAndDoesNotSkipNewTags() {
        String executed = A + ":1-10:blue:1-10:green:1-10";
        String checkpoint = A + ":1-9:blue:1-2:5-8";
        assertEquals(
                checkpoint,
                GtidUtils.taggedResumeSet(executed, checkpoint, "", null, false, false));
        assertEquals(
                A + ":1-9",
                GtidUtils.taggedResumeSet(executed, A + ":1-9", "", null, false, false));
    }

    @Test
    void testTaggedResumeFiltersByServerAndRespectsNewChannelPosition() {
        String saved = A + ":blue:1-2";
        String other = B + ":green:1-9";
        String executed = A + ":blue:1-3," + other;
        assertEquals(saved, GtidUtils.taggedResumeSet(executed, saved, "", null, true, false));
        assertEquals(
                saved + "," + other,
                GtidUtils.taggedResumeSet(executed, saved, "", null, false, false));
        assertEquals(
                saved + "," + other,
                GtidUtils.taggedResumeSet(executed, saved, other, A::equals, true, false));
    }

    @Test
    void testTaggedResumeRejectsMissingAndPurgedTransactions() {
        String saved = A + ":blue:1-9";
        String other = A + ":green:1-9";
        assertThrows(
                IllegalStateException.class,
                () -> GtidUtils.taggedResumeSet(other, saved, "", null, true, false));
        assertThrows(
                IllegalStateException.class,
                () ->
                        GtidUtils.taggedResumeSet(
                                saved + ":green:1-9", saved, other, null, true, false));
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
