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

import java.util.Optional;

public class BinlogOffsetTest {

    private static final String GTID_SET_A = "036d85a9-64e5-11e6-9b48-42010af0000c:1-100";
    private static final String GTID_SET_B = "036d85a9-64e5-11e6-9b48-42010af0000c:1-200";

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

    @Test
    public void testCompareToWithTimestampOffsets() {
        BinlogOffset tsZero = new BinlogOffset(0L);
        BinlogOffset tsEarlier = new BinlogOffset(1716076800L);
        BinlogOffset tsSame = new BinlogOffset(1716076800L);
        BinlogOffset tsLater = new BinlogOffset(1716076900L);
        BinlogOffset concreteNoTs = new BinlogOffset("mysql-bin.000021", 4096L);
        BinlogOffset concreteEarlierTs =
                new BinlogOffset("mysql-bin.000020", 100L, 0L, 0L, 1716076700L, null, 0);
        BinlogOffset concreteSameTs =
                new BinlogOffset("mysql-bin.000021", 4096L, 0L, 0L, 1716076800L, null, 0);
        BinlogOffset concreteLaterTs =
                new BinlogOffset("mysql-bin.000021", 8192L, 0L, 0L, 1716076900L, null, 0);
        BinlogOffset gtidNoTs =
                new BinlogOffset("mysql-bin.000021", 4096L, 0L, 0L, 0L, GTID_SET_A, 1);
        BinlogOffset gtidEarlierTs =
                new BinlogOffset("mysql-bin.000020", 100L, 0L, 0L, 1716076700L, GTID_SET_A, 1);
        BinlogOffset gtidSameTs =
                new BinlogOffset("mysql-bin.000021", 4096L, 0L, 0L, 1716076800L, GTID_SET_A, 1);
        BinlogOffset gtidLaterTs =
                new BinlogOffset("mysql-bin.000021", 8192L, 0L, 0L, 1716076900L, GTID_SET_A, 1);

        Assertions.assertTrue(tsZero.compareTo(tsEarlier) < 0);
        Assertions.assertTrue(tsEarlier.compareTo(tsZero) > 0);
        Assertions.assertEquals(0, tsEarlier.compareTo(tsSame));
        Assertions.assertTrue(tsEarlier.compareTo(tsLater) < 0);
        Assertions.assertTrue(tsLater.compareTo(tsEarlier) > 0);

        for (BinlogOffset concrete :
                new BinlogOffset[] {
                    concreteNoTs,
                    concreteEarlierTs,
                    concreteSameTs,
                    concreteLaterTs,
                    gtidNoTs,
                    gtidEarlierTs,
                    gtidSameTs,
                    gtidLaterTs
                }) {
            Assertions.assertTrue(
                    tsEarlier.compareTo(concrete) < 0,
                    "timestamp placeholder must precede concrete offset " + concrete);
            Assertions.assertTrue(
                    concrete.compareTo(tsEarlier) > 0,
                    "concrete offset " + concrete + " must follow timestamp placeholder");
        }

        // Transitivity across GTID concrete offsets with missing/earlier timestamps and
        // placeholder.
        BinlogOffset gtidSubsetNoTs =
                new BinlogOffset("mysql-bin.000020", 100L, 0L, 0L, 0L, GTID_SET_A, 1);
        BinlogOffset gtidSupersetEarlierTs =
                new BinlogOffset("mysql-bin.000020", 200L, 0L, 0L, 1716076799L, GTID_SET_B, 1);
        Assertions.assertTrue(tsEarlier.compareTo(gtidSubsetNoTs) < 0);
        Assertions.assertTrue(tsEarlier.compareTo(gtidSupersetEarlierTs) < 0);
        Assertions.assertTrue(gtidSubsetNoTs.compareTo(gtidSupersetEarlierTs) < 0);
        Assertions.assertTrue(gtidSupersetEarlierTs.compareTo(tsEarlier) > 0);
        Assertions.assertTrue(gtidSubsetNoTs.compareTo(tsEarlier) > 0);

        Assertions.assertTrue(tsEarlier.compareTo(BinlogOffset.NO_STOPPING_OFFSET) < 0);
        Assertions.assertTrue(BinlogOffset.NO_STOPPING_OFFSET.compareTo(tsEarlier) > 0);
    }

    @Test
    public void testIsAtOrBeforeEmittedRecordHandlesGtidReplicasShortPrefixesAndGuards() {
        String uuid1 = "036d85a9-64e5-11e6-9b48-42010af0000c";
        String uuidRetired = "11111111-2222-3333-4444-555555555555";
        String uuidFailover = "22222222-3333-4444-5555-666666666666";

        // 1. Pure non-GTID: same server compares (file, pos, event, row); different server returns
        //    empty.
        BinlogOffset nonGtidRow1 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, null, 1);
        BinlogOffset nonGtidRow1Copy =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, null, 1);
        BinlogOffset nonGtidRow2 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 2L, 1000L, null, 1);
        BinlogOffset nonGtidNextEvent =
                new BinlogOffset("mysql-bin.000020", 400L, 3L, 0L, 1000L, null, 1);
        BinlogOffset nonGtidOtherServer =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, null, 2);
        Assertions.assertEquals(
                Optional.of(true),
                nonGtidRow1Copy.isAtOrBeforeEmittedRecord(null, nonGtidRow1, ""));
        Assertions.assertEquals(
                Optional.of(false), nonGtidRow2.isAtOrBeforeEmittedRecord(null, nonGtidRow1, ""));
        Assertions.assertEquals(
                Optional.of(false),
                nonGtidNextEvent.isAtOrBeforeEmittedRecord(null, nonGtidRow2, ""));
        Assertions.assertFalse(
                nonGtidOtherServer.isAtOrBeforeEmittedRecord(null, nonGtidRow1, "").isPresent());

        // 2. GTID replica switchover: replica has smaller binlog filename (mysql-bin.000003) than
        //    old primary (mysql-bin.000100) while preserving originating server_id=1. Must compare
        //    strictly by GTID tx identity and never fall back to binlog filenames.
        BinlogOffset primaryCheckpoint =
                new BinlogOffset("mysql-bin.000100", 8000L, 2L, 1L, 1000L, uuid1 + ":1-998", 1);
        String primaryTx = uuid1 + ":999";
        BinlogOffset replicaEarlierTx =
                new BinlogOffset("mysql-bin.000003", 100L, 1L, 0L, 1000L, uuid1 + ":1-997", 1);
        BinlogOffset replicaSameTxRow1 =
                new BinlogOffset("mysql-bin.000003", 200L, 2L, 1L, 1000L, uuid1 + ":1-998", 1);
        BinlogOffset replicaSameTxRow2 =
                new BinlogOffset("mysql-bin.000003", 200L, 2L, 2L, 1000L, uuid1 + ":1-998", 1);
        BinlogOffset replicaNextTx =
                new BinlogOffset("mysql-bin.000003", 300L, 1L, 0L, 1000L, uuid1 + ":1-999", 1);
        Assertions.assertEquals(
                Optional.of(true),
                replicaEarlierTx.isAtOrBeforeEmittedRecord(
                        uuid1 + ":998", primaryCheckpoint, primaryTx));
        Assertions.assertEquals(
                Optional.of(true),
                replicaSameTxRow1.isAtOrBeforeEmittedRecord(
                        primaryTx, primaryCheckpoint, primaryTx));
        Assertions.assertEquals(
                Optional.of(false),
                replicaSameTxRow2.isAtOrBeforeEmittedRecord(
                        primaryTx, primaryCheckpoint, primaryTx));
        Assertions.assertEquals(
                Optional.of(false),
                replicaNextTx.isAtOrBeforeEmittedRecord(
                        uuid1 + ":1000", primaryCheckpoint, primaryTx));

        // 3. File-resumed Debezium quirk: tx 152 and tx 153 both carry restartGtidSet = uuid1:152.
        BinlogOffset boundaryTx152 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, uuid1 + ":152", 1);
        BinlogOffset replayTx152Row1 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, uuid1 + ":152", 1);
        BinlogOffset replayTx152Row2 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 2L, 1000L, uuid1 + ":152", 1);
        BinlogOffset replayTx153 =
                new BinlogOffset("mysql-bin.000020", 500L, 2L, 1L, 1000L, uuid1 + ":152", 1);
        Assertions.assertEquals(
                Optional.of(true),
                replayTx152Row1.isAtOrBeforeEmittedRecord(
                        uuid1 + ":152", boundaryTx152, uuid1 + ":152"));
        Assertions.assertEquals(
                Optional.of(false),
                replayTx152Row2.isAtOrBeforeEmittedRecord(
                        uuid1 + ":152", boundaryTx152, uuid1 + ":152"));
        Assertions.assertEquals(
                Optional.of(false),
                replayTx153.isAtOrBeforeEmittedRecord(
                        uuid1 + ":153", boundaryTx152, uuid1 + ":152"));

        // 4. Short GTID replay prefix missing retired primary UUID V, GTID gap, and failover UUID
        // W.
        BinlogOffset multiUuidCheckpoint =
                new BinlogOffset(
                        "mysql-bin.000020",
                        400L,
                        2L,
                        1L,
                        1000L,
                        uuidRetired + ":1-10," + uuid1 + ":1-10:15-153",
                        1);
        String tx154 = uuid1 + ":154";
        BinlogOffset shortReplayTx153 =
                new BinlogOffset("mysql-bin.000020", 300L, 1L, 0L, 1000L, uuid1 + ":152", 1);
        BinlogOffset shortReplayTx154Row1 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, uuid1 + ":152-153", 1);
        BinlogOffset shortReplayTx154Row2 =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 2L, 1000L, uuid1 + ":152-153", 1);
        BinlogOffset shortReplayTx155 =
                new BinlogOffset("mysql-bin.000020", 500L, 1L, 0L, 1000L, uuid1 + ":152-154", 1);
        BinlogOffset retiredEarlierTx =
                new BinlogOffset("mysql-bin.000005", 100L, 1L, 0L, 1000L, uuidRetired + ":1-4", 1);
        BinlogOffset failoverNewTx =
                new BinlogOffset("mysql-bin.000001", 100L, 1L, 0L, 1000L, uuid1 + ":152-154", 2);
        BinlogOffset gapTxArrivingAfterBoundary =
                new BinlogOffset(
                        "mysql-bin.000021", 100L, 1L, 0L, 1000L, uuid1 + ":1-10:15-154", 1);

        Assertions.assertEquals(
                Optional.of(true),
                shortReplayTx153.isAtOrBeforeEmittedRecord(
                        uuid1 + ":153", multiUuidCheckpoint, tx154));
        Assertions.assertEquals(
                Optional.of(true),
                shortReplayTx154Row1.isAtOrBeforeEmittedRecord(tx154, multiUuidCheckpoint, tx154));
        Assertions.assertEquals(
                Optional.of(false),
                shortReplayTx154Row2.isAtOrBeforeEmittedRecord(tx154, multiUuidCheckpoint, tx154));
        Assertions.assertEquals(
                Optional.of(false),
                shortReplayTx155.isAtOrBeforeEmittedRecord(
                        uuid1 + ":155", multiUuidCheckpoint, tx154));
        Assertions.assertEquals(
                Optional.of(true),
                retiredEarlierTx.isAtOrBeforeEmittedRecord(
                        uuidRetired + ":5", multiUuidCheckpoint, tx154));
        Assertions.assertEquals(
                Optional.of(false),
                failoverNewTx.isAtOrBeforeEmittedRecord(
                        uuidFailover + ":1", multiUuidCheckpoint, tx154));
        Assertions.assertEquals(
                Optional.of(false),
                gapTxArrivingAfterBoundary.isAtOrBeforeEmittedRecord(
                        uuid1 + ":12", multiUuidCheckpoint, tx154));

        // 5. Safety guards: missing/invalid txId in GTID context, placeholders, and sentinels must
        //    return empty rather than guessing by filename.
        BinlogOffset timestampPlaceholder = new BinlogOffset(1716076800L);
        Assertions.assertFalse(
                replicaNextTx
                        .isAtOrBeforeEmittedRecord(null, primaryCheckpoint, primaryTx)
                        .isPresent());
        Assertions.assertFalse(
                replicaNextTx
                        .isAtOrBeforeEmittedRecord(uuid1 + ":1000", primaryCheckpoint, "")
                        .isPresent());
        Assertions.assertFalse(
                replicaNextTx
                        .isAtOrBeforeEmittedRecord("not-a-gtid", primaryCheckpoint, primaryTx)
                        .isPresent());
        Assertions.assertFalse(
                timestampPlaceholder
                        .isAtOrBeforeEmittedRecord(uuid1 + ":1000", primaryCheckpoint, primaryTx)
                        .isPresent());
        Assertions.assertFalse(
                primaryCheckpoint
                        .isAtOrBeforeEmittedRecord(primaryTx, BinlogOffset.INITIAL_OFFSET, "")
                        .isPresent());
        Assertions.assertFalse(
                primaryCheckpoint
                        .isAtOrBeforeEmittedRecord(primaryTx, BinlogOffset.NO_STOPPING_OFFSET, "")
                        .isPresent());

        // 6. isAfterWatermark: handles GTID snapshot high watermark across short prefixes and
        //    replicas.
        BinlogOffset snapshotHighWatermark =
                new BinlogOffset("mysql-bin.000100", 5000L, 0L, 0L, 0L, uuid1 + ":1-154", null);
        Assertions.assertEquals(
                Optional.of(false),
                shortReplayTx154Row1.isAfterWatermark(uuid1 + ":154", snapshotHighWatermark));
        Assertions.assertEquals(
                Optional.of(true),
                shortReplayTx155.isAfterWatermark(uuid1 + ":155", snapshotHighWatermark));
        Assertions.assertFalse(
                shortReplayTx155.isAfterWatermark(null, snapshotHighWatermark).isPresent());

        // 7. Left-gap and internal-gap protection: an earlier or missing tx (e.g. tx 12) arriving
        //    on a replica before a truncated or gapped boundary must NEVER be falsely treated as
        //    already emitted (must return empty so fetcher preserves it conservatively).
        BinlogOffset shortEmittedB =
                new BinlogOffset("mysql-bin.000020", 800L, 1L, 0L, 1000L, uuid1 + ":126-154", 1);
        BinlogOffset leftGapReplay =
                new BinlogOffset("mysql-bin.000019", 300L, 1L, 0L, 1000L, uuid1 + ":1-11", 1);
        BinlogOffset leftGapReplayWithRetired =
                new BinlogOffset(
                        "mysql-bin.000019",
                        300L,
                        1L,
                        0L,
                        1000L,
                        uuidRetired + ":1-50," + uuid1 + ":1-11",
                        1);
        Assertions.assertFalse(
                leftGapReplay
                        .isAtOrBeforeEmittedRecord(uuid1 + ":12", shortEmittedB, uuid1 + ":155")
                        .isPresent());
        Assertions.assertFalse(
                leftGapReplayWithRetired
                        .isAtOrBeforeEmittedRecord(uuid1 + ":12", shortEmittedB, uuid1 + ":155")
                        .isPresent());
        // Real replica gap tx (tx 12) arriving before boundary 154 on a full-prefix stream must NOT
        // be treated as pre-file history (returns empty so fetcher preserves it).
        BinlogOffset gapBeforeBoundary =
                new BinlogOffset(
                        "mysql-bin.000020", 350L, 1L, 0L, 1000L, uuid1 + ":1-10:15-152", 1);
        Assertions.assertFalse(
                gapBeforeBoundary
                        .isAtOrBeforeEmittedRecord(uuid1 + ":12", multiUuidCheckpoint, tx154)
                        .isPresent());
    }

    @Test
    public void testCompareToPreservesExactGtidContainmentForBoundedStopAndWatermarks() {
        String uuidRetired = "11111111-2222-3333-4444-555555555555";
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        String uuidFailover = "22222222-3333-4444-5555-666666666666";

        // 1. Same transaction with full GTID set (including retired primary UUID V): event/row
        //    progress orders earlier event strictly before later event.
        BinlogOffset sameTxEvent2 =
                new BinlogOffset(
                        "mysql-bin.000020",
                        400L,
                        2L,
                        1L,
                        0L,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        BinlogOffset sameTxEvent6 =
                new BinlogOffset(
                        "mysql-bin.000020",
                        600L,
                        6L,
                        1L,
                        0L,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        Assertions.assertTrue(sameTxEvent2.compareTo(sameTxEvent6) < 0);
        Assertions.assertTrue(sameTxEvent6.compareTo(sameTxEvent2) > 0);

        // 2. Failover transitivity across full GTID sets (V+U < V+U+W:1-5 < V+U+W:1-10).
        BinlogOffset beforeFailover =
                new BinlogOffset(
                        "mysql-bin.000020",
                        400L,
                        4L,
                        1L,
                        0L,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        BinlogOffset failoverMid =
                new BinlogOffset(
                        "mysql-bin.000021",
                        200L,
                        2L,
                        1L,
                        0L,
                        uuidRetired + ":1-50," + uuid + ":1-158," + uuidFailover + ":1-5",
                        2);
        BinlogOffset failoverLater =
                new BinlogOffset(
                        "mysql-bin.000021",
                        400L,
                        2L,
                        1L,
                        0L,
                        uuidRetired + ":1-50," + uuid + ":1-158," + uuidFailover + ":1-10",
                        2);
        Assertions.assertTrue(beforeFailover.compareTo(failoverMid) < 0);
        Assertions.assertTrue(failoverMid.compareTo(failoverLater) < 0);
        Assertions.assertTrue(beforeFailover.compareTo(failoverLater) < 0);
        Assertions.assertTrue(failoverLater.compareTo(beforeFailover) > 0);

        // 3. specific(file, pos) + stop.mode=latest: single-tx GTID header U:155-155 (event=1)
        //    must remain strictly before stopOffset U:1-155 so rows of tx 155 are not dropped.
        BinlogOffset gtidHeader155 =
                new BinlogOffset("mysql-bin.000007", 84L, 1L, 0L, 0L, uuid + ":155-155", 1);
        BinlogOffset stopLatest155 =
                new BinlogOffset("mysql-bin.000007", 404L, 0L, 0L, 0L, uuid + ":1-155", null);
        Assertions.assertTrue(gtidHeader155.compareTo(stopLatest155) < 0);
        Assertions.assertFalse(gtidHeader155.isAtOrAfter(stopLatest155));

        // 4. Snapshot low/high watermark with real GTID gap fill (low=U:2-3, high=U:1-3):
        //    high must still be strictly after low so snapshot backfill is not skipped.
        BinlogOffset lowGapped =
                new BinlogOffset("mysql-bin.000007", 100L, 0L, 0L, 0L, uuid + ":2-3", null);
        BinlogOffset highFilled =
                new BinlogOffset("mysql-bin.000007", 500L, 0L, 0L, 0L, uuid + ":1-3", null);
        Assertions.assertTrue(highFilled.isAfter(lowGapped));
        Assertions.assertTrue(lowGapped.isBefore(highFilled));
    }

    @Test
    public void testIsStrictlyBeforeLegacyBoundaryGuardsFrontierAndGaps() {
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        BinlogOffset current =
                new BinlogOffset("mysql-bin.000020", 400L, 1L, 0L, 1000L, uuid + ":1-54", 1);
        BinlogOffset legacyShort =
                new BinlogOffset("mysql-bin.000020", 800L, 1L, 0L, 1000L, uuid + ":51-64", 1);

        // Strictly interior transactions (tx and tx+1 both present) are skipped.
        Assertions.assertTrue(current.isStrictlyBeforeLegacyBoundary(uuid + ":55", legacyShort));
        Assertions.assertTrue(current.isStrictlyBeforeLegacyBoundary(uuid + ":63", legacyShort));
        // Frontier transaction (64 present, 65 absent) and later transactions are preserved so a
        // partially checkpointed frontier transaction can never be dropped.
        Assertions.assertFalse(current.isStrictlyBeforeLegacyBoundary(uuid + ":64", legacyShort));
        Assertions.assertFalse(current.isStrictlyBeforeLegacyBoundary(uuid + ":65", legacyShort));

        // Transactions of the same server older than the first legacy transaction precede the
        // boundary when replayed before the first legacy transaction, whereas late out-of-order
        // gap transactions arriving after the first legacy transaction and other servers are
        // preserved conservatively.
        BinlogOffset preStart =
                new BinlogOffset("mysql-bin.000020", 240L, 1L, 0L, 999L, uuid + ":1-49", 1);
        BinlogOffset lateGap =
                new BinlogOffset("mysql-bin.000020", 900L, 1L, 0L, 1005L, uuid + ":1-49:51-55", 1);
        Assertions.assertTrue(preStart.isStrictlyBeforeLegacyBoundary(uuid + ":50", legacyShort));
        Assertions.assertFalse(lateGap.isStrictlyBeforeLegacyBoundary(uuid + ":50", legacyShort));
        Assertions.assertFalse(
                preStart.isStrictlyBeforeLegacyBoundary(
                        "aaaaaaaa-64e5-11e6-9b48-42010af0000c:50", legacyShort));

        // Real replica GTID gap (11-14 missing): gap transactions and the transaction right before
        // the gap are preserved conservatively.
        BinlogOffset gappedLegacy =
                new BinlogOffset("mysql-bin.000020", 800L, 1L, 0L, 1000L, uuid + ":1-10:15-64", 1);
        Assertions.assertTrue(current.isStrictlyBeforeLegacyBoundary(uuid + ":9", gappedLegacy));
        Assertions.assertFalse(current.isStrictlyBeforeLegacyBoundary(uuid + ":10", gappedLegacy));
        Assertions.assertFalse(current.isStrictlyBeforeLegacyBoundary(uuid + ":12", gappedLegacy));

        // Guards: missing txId, non-GTID boundary, timestamp placeholder, sentinels return false.
        Assertions.assertFalse(current.isStrictlyBeforeLegacyBoundary(null, legacyShort));
        Assertions.assertFalse(
                current.isStrictlyBeforeLegacyBoundary(
                        uuid + ":55", new BinlogOffset("mysql-bin.000020", 800L)));
        Assertions.assertFalse(
                current.isStrictlyBeforeLegacyBoundary(uuid + ":55", new BinlogOffset(1000L)));
        Assertions.assertFalse(
                current.isStrictlyBeforeLegacyBoundary(
                        uuid + ":55", BinlogOffset.NO_STOPPING_OFFSET));
    }
}
