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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class BinlogOffsetTest {

    private static final String GTID_SET_A = "036d85a9-64e5-11e6-9b48-42010af0000c:1-100";
    private static final String GTID_SET_B = "036d85a9-64e5-11e6-9b48-42010af0000c:1-200";

    @Test
    public void testCompareToWithTaggedGtidProgress() {
        // The new tagged interval overlaps the untagged sequence numbers under the same UUID.
        BinlogOffset before = new BinlogOffset("mysql-bin.000001", 4L, 0L, 0L, 0L, GTID_SET_A, 1);
        BinlogOffset after =
                new BinlogOffset(
                        "mysql-bin.000001", 4L, 0L, 0L, 0L, GTID_SET_A + ":mysqlsh:1-9", 1);

        Assertions.assertTrue(before.compareTo(after) < 0);
        Assertions.assertTrue(after.compareTo(before) > 0);
    }

    @Test
    public void testTaggedIntervalsRemainDistinctAcrossServersAndGaps() {
        String uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
        String first = GTID_SET_A + ":blue:1-2:5-7," + uuid + ":blue:1-9";
        String next = GTID_SET_A + ":blue:1-3:5-7," + uuid + ":blue:1-9";
        BinlogOffset before = new BinlogOffset("bin", 4L, 0L, 0L, 0L, first, 1);
        BinlogOffset after = new BinlogOffset("bin", 4L, 0L, 0L, 0L, next, 1);

        Assertions.assertTrue(before.compareTo(after) < 0);
        Assertions.assertTrue(after.compareTo(before) > 0);
        Assertions.assertEquals(first, before.getGtidSet());
    }

    @Test
    public void testPositionalStartupPassesLatestStopWithoutEarlierTransactions() {
        String uuid = GTID_SET_A.substring(0, GTID_SET_A.indexOf(':'));
        BinlogOffset stop = new BinlogOffset("bin", 200L, 0L, 0L, 0L, uuid + ":1-83", 1);
        BinlogOffset before = new BinlogOffset("bin", 100L, 0L, 0L, 0L, uuid + ":80-82", 1);
        BinlogOffset after = new BinlogOffset("bin", 300L, 0L, 0L, 0L, uuid + ":80-84", 1);
        Assertions.assertFalse(before.isAtOrAfter(stop));
        Assertions.assertTrue(after.isAtOrAfter(stop));
        Assertions.assertTrue(stop.compareTo(after) < 0);
    }

    @Test
    public void testDivergentUntaggedServersAndGapsAreNotOrdered() {
        BinlogOffset stop = new BinlogOffset("bin", 200L, 0L, 0L, 0L, GTID_SET_A, 1);
        BinlogOffset other =
                new BinlogOffset(
                        "bin", 300L, 0L, 0L, 0L, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-101", 1);
        BinlogOffset gap =
                new BinlogOffset(
                        "bin", 300L, 0L, 0L, 0L, GTID_SET_A.replace("1-100", "1-50:52-101"), 1);
        Assertions.assertThrows(IllegalArgumentException.class, () -> other.compareTo(stop));
        Assertions.assertThrows(IllegalArgumentException.class, () -> gap.compareTo(stop));
    }

    @Test
    public void testDivergentTaggedHistoriesAreNotOrdered() {
        String other = ",aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:blue:";
        BinlogOffset left = new BinlogOffset("bin", 4L, 0L, 0L, 0L, GTID_SET_A + other + "1-60", 1);
        BinlogOffset right =
                new BinlogOffset("bin", 4L, 0L, 0L, 0L, GTID_SET_B + other + "1-50", 1);
        Assertions.assertThrows(IllegalArgumentException.class, () -> left.compareTo(right));
        Assertions.assertThrows(IllegalArgumentException.class, () -> right.compareTo(left));
    }

    @Test
    public void testEqualTaggedSetsUseRestartCounters() {
        String first = GTID_SET_A + ":blue:1-4:green:1-3";
        String reordered = GTID_SET_A + ":green:1-3:blue:1-4";
        BinlogOffset before = new BinlogOffset("bin", 4L, 1L, 2L, 0L, first, 1);
        BinlogOffset after = new BinlogOffset("bin", 4L, 1L, 3L, 0L, reordered, 1);

        Assertions.assertTrue(before.compareTo(after) < 0);
        Assertions.assertTrue(after.compareTo(before) > 0);
    }

    @Test
    public void testCompareToWithEqualGtidSetConsidersRestartSkipRows() {
        BinlogOffset lower = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset higher = new BinlogOffset("mysql-bin.000001", 4L, 1L, 9L, 0L, GTID_SET_A, 1);

        Assertions.assertTrue(
                lower.compareTo(higher) < 0,
                "offset with smaller restartSkipRows must be ordered before a larger one "
                        + "when the GTID set and restartSkipEvents are equal");
        Assertions.assertTrue(higher.compareTo(lower) > 0);
        Assertions.assertEquals(0, lower.compareTo(lower));
    }

    @Test
    public void testCompareToWithEqualGtidSetPrefersRestartSkipEvents() {
        BinlogOffset earlierEvent =
                new BinlogOffset("mysql-bin.000001", 4L, 1L, 9L, 0L, GTID_SET_A, 1);
        BinlogOffset laterEvent =
                new BinlogOffset("mysql-bin.000001", 4L, 2L, 0L, 0L, GTID_SET_A, 1);

        Assertions.assertTrue(
                earlierEvent.compareTo(laterEvent) < 0,
                "restartSkipEvents must take precedence over restartSkipRows");
    }

    @Test
    public void testCompareToWithEqualGtidSetAndEqualProgress() {
        BinlogOffset a = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset b = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);

        Assertions.assertEquals(0, a.compareTo(b));
    }

    @Test
    public void testCompareToWithGtidSubsetAndSuperset() {
        BinlogOffset subset = new BinlogOffset("mysql-bin.000001", 4L, 0L, 0L, 0L, GTID_SET_A, 1);
        BinlogOffset superset = new BinlogOffset("mysql-bin.000001", 4L, 0L, 0L, 0L, GTID_SET_B, 1);

        Assertions.assertTrue(subset.compareTo(superset) < 0);
        Assertions.assertTrue(superset.compareTo(subset) > 0);
    }

    @Test
    public void testCompareToWithoutGtidFallsBackToEventsAndRows() {
        BinlogOffset lowerRow = new BinlogOffset("mysql-bin.000001", 4L, 1L, 3L, 0L, null, 1);
        BinlogOffset higherRow = new BinlogOffset("mysql-bin.000001", 4L, 1L, 7L, 0L, null, 1);

        Assertions.assertTrue(lowerRow.compareTo(higherRow) < 0);
        Assertions.assertTrue(higherRow.compareTo(lowerRow) > 0);
    }

    @Test
    public void testNoStoppingOffsetIsAlwaysMaximum() {
        BinlogOffset regular = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);

        Assertions.assertTrue(BinlogOffset.NO_STOPPING_OFFSET.compareTo(regular) > 0);
        Assertions.assertTrue(regular.compareTo(BinlogOffset.NO_STOPPING_OFFSET) < 0);
        Assertions.assertEquals(
                0, BinlogOffset.NO_STOPPING_OFFSET.compareTo(BinlogOffset.NO_STOPPING_OFFSET));
    }

    @Test
    public void testCompareToWithThisHasGtidAndThatDoesNotFallsBackToFilename() {
        BinlogOffset thisWithGtid =
                new BinlogOffset("mysql-bin.000002", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset thatWithoutGtid =
                new BinlogOffset("mysql-bin.000001", 999L, 1L, 5L, 0L, null, 1);

        Assertions.assertTrue(
                thisWithGtid.compareTo(thatWithoutGtid) > 0,
                "when this has a GTID but that does not, comparison must fall back to "
                        + "binlog filename ordering");
        Assertions.assertTrue(thatWithoutGtid.compareTo(thisWithGtid) < 0);
    }

    @Test
    public void testCompareToWithThisHasGtidAndThatDoesNotSameFileUsesPosition() {
        BinlogOffset thisWithGtid =
                new BinlogOffset("mysql-bin.000001", 100L, 1L, 5L, 0L, GTID_SET_A, 1);
        BinlogOffset thatWithoutGtid =
                new BinlogOffset("mysql-bin.000001", 50L, 1L, 5L, 0L, null, 1);

        Assertions.assertTrue(
                thisWithGtid.compareTo(thatWithoutGtid) > 0,
                "same binlog file must be ordered by position when GTIDs are mixed");
        Assertions.assertTrue(thatWithoutGtid.compareTo(thisWithGtid) < 0);
    }

    @Test
    public void testIsNeverStop() {
        Assertions.assertTrue(
                BinlogOffset.NO_STOPPING_OFFSET.isNeverStop(),
                "the unbounded sentinel must report itself as never-stop");
        BinlogOffset regular = new BinlogOffset("mysql-bin.000001", 4L, 1L, 5L, 0L, GTID_SET_A, 1);
        Assertions.assertFalse(regular.isNeverStop());
    }
}
