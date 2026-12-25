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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;

import io.debezium.connector.mysql.GtidSet;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * A structure describes a fine grained offset in a binlog event including binlog position and gtid
 * set etc.
 *
 * <p>This structure can also be used to deal the binlog event in transaction, a transaction may
 * contains multiple change events, and each change event may contain multiple rows. When restart
 * from a specific {@link BinlogOffset}, we need to skip the processed change events and the
 * processed rows.
 */
public class BinlogOffset extends Offset {

    private static final long serialVersionUID = 1L;

    public static final String BINLOG_FILENAME_OFFSET_KEY = "file";
    public static final String BINLOG_POSITION_OFFSET_KEY = "pos";
    public static final String EVENTS_TO_SKIP_OFFSET_KEY = "event";
    public static final String ROWS_TO_SKIP_OFFSET_KEY = "row";
    public static final String GTID_SET_KEY = "gtids";
    public static final String TIMESTAMP_KEY = "ts_sec";
    public static final String SERVER_ID_KEY = "server_id";

    public static final BinlogOffset INITIAL_OFFSET = new BinlogOffset("", 0);
    public static final BinlogOffset NO_STOPPING_OFFSET = new BinlogOffset("", Long.MIN_VALUE);

    public BinlogOffset(Map<String, String> offset) {
        this.offset = offset;
    }

    public BinlogOffset(String filename, long position) {
        this(filename, position, 0L, 0L, 0L, null, null);
    }

    public BinlogOffset(
            String filename,
            long position,
            long restartSkipEvents,
            long restartSkipRows,
            long binlogEpochSecs,
            String restartGtidSet,
            Integer serverId) {
        Map<String, String> offsetMap = new HashMap<>();
        offsetMap.put(BINLOG_FILENAME_OFFSET_KEY, filename);
        offsetMap.put(BINLOG_POSITION_OFFSET_KEY, String.valueOf(position));
        offsetMap.put(EVENTS_TO_SKIP_OFFSET_KEY, String.valueOf(restartSkipEvents));
        offsetMap.put(ROWS_TO_SKIP_OFFSET_KEY, String.valueOf(restartSkipRows));
        offsetMap.put(TIMESTAMP_KEY, String.valueOf(binlogEpochSecs));
        if (restartGtidSet != null) {
            offsetMap.put(GTID_SET_KEY, restartGtidSet);
        }
        if (serverId != null) {
            offsetMap.put(SERVER_ID_KEY, String.valueOf(serverId));
        }
        this.offset = offsetMap;
    }

    public BinlogOffset(long timestamp) {
        Map<String, String> offsetMap = new HashMap<>();
        offsetMap.put(TIMESTAMP_KEY, String.valueOf(timestamp));
        this.offset = offsetMap;
    }

    public String getFilename() {
        return offset.get(BINLOG_FILENAME_OFFSET_KEY);
    }

    public long getPosition() {
        return longOffsetValue(offset, BINLOG_POSITION_OFFSET_KEY);
    }

    public long getRestartSkipEvents() {
        return longOffsetValue(offset, EVENTS_TO_SKIP_OFFSET_KEY);
    }

    public long getRestartSkipRows() {
        return longOffsetValue(offset, ROWS_TO_SKIP_OFFSET_KEY);
    }

    public String getGtidSet() {
        return offset.get(GTID_SET_KEY);
    }

    public long getTimestamp() {
        return longOffsetValue(offset, TIMESTAMP_KEY);
    }

    @Override
    public boolean isTimestampOffset() {
        return offset.containsKey(TIMESTAMP_KEY)
                && !offset.containsKey(BINLOG_FILENAME_OFFSET_KEY)
                && !offset.containsKey(BINLOG_POSITION_OFFSET_KEY);
    }

    @Override
    public boolean supportsRecordBoundary() {
        return true;
    }

    @Override
    public Optional<Boolean> isAtOrBeforeEmittedRecord(
            String currentRecordTxId, Offset emittedBoundary, String emittedBoundaryTxId) {
        if (!(emittedBoundary instanceof BinlogOffset)) {
            return Optional.empty();
        }
        BinlogOffset that = (BinlogOffset) emittedBoundary;
        if (this.isNeverStop()
                || that.isNeverStop()
                || this.isTimestampOffset()
                || that.isTimestampOffset()
                || INITIAL_OFFSET.equals(this)
                || INITIAL_OFFSET.equals(that)) {
            return Optional.empty();
        }

        String thisGtidStr = this.getGtidSet();
        String thatGtidStr = that.getGtidSet();
        boolean hasGtidContext =
                StringUtils.isNotEmpty(thisGtidStr)
                        || StringUtils.isNotEmpty(thatGtidStr)
                        || StringUtils.isNotEmpty(currentRecordTxId)
                        || StringUtils.isNotEmpty(emittedBoundaryTxId);

        if (hasGtidContext) {
            // In GTID mode, never fall back to binlog filenames/positions because replicas have
            // independent binlog numbering while preserving the originating server_id.
            if (!isValidSingleGtid(currentRecordTxId) || !isValidSingleGtid(emittedBoundaryTxId)) {
                return Optional.empty();
            }
            if (currentRecordTxId.equalsIgnoreCase(emittedBoundaryTxId)) {
                return Optional.of(compareEventAndRow(this, that) <= 0);
            }
            if (containsSingleGtid(thatGtidStr, currentRecordTxId)) {
                return Optional.of(true);
            }
            if (containsSingleGtid(thisGtidStr, emittedBoundaryTxId)) {
                return Optional.of(false);
            }
            return Optional.empty();
        }

        long thisServerId = this.getServerId();
        long thatServerId = that.getServerId();
        if (thisServerId != 0L && thatServerId != 0L && thisServerId != thatServerId) {
            return Optional.empty();
        }
        String thisFilename = this.getFilename();
        String thatFilename = that.getFilename();
        if (StringUtils.isNotEmpty(thisFilename) && StringUtils.isNotEmpty(thatFilename)) {
            return Optional.of(compareFilePositionEventRow(this, that) <= 0);
        }
        return Optional.empty();
    }

    @Override
    public Optional<Boolean> isAfterWatermark(String currentRecordTxId, Offset watermark) {
        if (!(watermark instanceof BinlogOffset)) {
            return Optional.empty();
        }
        BinlogOffset that = (BinlogOffset) watermark;
        if (this.isNeverStop()
                || that.isNeverStop()
                || this.isTimestampOffset()
                || that.isTimestampOffset()
                || INITIAL_OFFSET.equals(this)
                || INITIAL_OFFSET.equals(that)) {
            return Optional.empty();
        }
        String watermarkGtidStr = that.getGtidSet();
        if (StringUtils.isNotEmpty(watermarkGtidStr) && isValidSingleGtid(currentRecordTxId)) {
            return Optional.of(!containsSingleGtid(watermarkGtidStr, currentRecordTxId));
        }
        return Optional.empty();
    }

    @Override
    public boolean isStrictlyBeforeLegacyBoundary(String currentRecordTxId, Offset boundary) {
        if (!(boundary instanceof BinlogOffset)) {
            return false;
        }
        BinlogOffset that = (BinlogOffset) boundary;
        if (this.isNeverStop()
                || that.isNeverStop()
                || this.isTimestampOffset()
                || that.isTimestampOffset()
                || INITIAL_OFFSET.equals(this)
                || INITIAL_OFFSET.equals(that)) {
            return false;
        }
        String boundaryGtidStr = that.getGtidSet();
        if (StringUtils.isEmpty(boundaryGtidStr) || !isValidSingleGtid(currentRecordTxId)) {
            return false;
        }
        int sep = currentRecordTxId.indexOf(':');
        long txNo = Long.parseLong(currentRecordTxId.substring(sep + 1));
        if (txNo == Long.MAX_VALUE) {
            return false;
        }
        String nextTxId = currentRecordTxId.substring(0, sep + 1) + (txNo + 1L);
        GtidSet boundaryGtidSet = new GtidSet(boundaryGtidStr.toLowerCase(Locale.ROOT));
        // A legacy prefix opened by timestamp seek starts at its first transaction after the seek
        // position, so older transactions of the same server precede the boundary as long as the
        // current stream position has not already passed that first legacy transaction (preserving
        // late-arriving out-of-order replica GTID gap transactions).
        String txUuid = currentRecordTxId.substring(0, sep).toLowerCase(Locale.ROOT);
        GtidSet.UUIDSet boundaryUuidSet = boundaryGtidSet.forServerWithId(txUuid);
        if (boundaryUuidSet != null && !boundaryUuidSet.getIntervals().isEmpty()) {
            long firstStart = boundaryUuidSet.getIntervals().get(0).getStart();
            if (firstStart > 1L
                    && txNo < firstStart
                    && !containsSingleGtid(this.getGtidSet(), txUuid + ":" + firstStart)) {
                return true;
            }
        }
        return boundaryGtidSet.contains(currentRecordTxId.toLowerCase(Locale.ROOT))
                && boundaryGtidSet.contains(nextTxId.toLowerCase(Locale.ROOT));
    }

    private static boolean isValidSingleGtid(String gtid) {
        if (StringUtils.isEmpty(gtid)) {
            return false;
        }
        int sep = gtid.indexOf(':');
        if (sep <= 0 || sep == gtid.length() - 1 || gtid.indexOf(':', sep + 1) >= 0) {
            return false;
        }
        try {
            Long.parseLong(gtid.substring(sep + 1));
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static boolean containsSingleGtid(String gtidSetStr, String singleGtid) {
        if (StringUtils.isEmpty(gtidSetStr) || !isValidSingleGtid(singleGtid)) {
            return false;
        }
        return new GtidSet(gtidSetStr.toLowerCase(Locale.ROOT))
                .contains(singleGtid.toLowerCase(Locale.ROOT));
    }

    private static int compareFilePositionEventRow(BinlogOffset left, BinlogOffset right) {
        int filenameCompare = left.getFilename().compareToIgnoreCase(right.getFilename());
        if (filenameCompare != 0) {
            return filenameCompare;
        }
        int posCompare = Long.compare(left.getPosition(), right.getPosition());
        if (posCompare != 0) {
            return posCompare;
        }
        return compareEventAndRow(left, right);
    }

    private static int compareEventAndRow(BinlogOffset left, BinlogOffset right) {
        int eventCompare = Long.compare(left.getRestartSkipEvents(), right.getRestartSkipEvents());
        if (eventCompare != 0) {
            return eventCompare;
        }
        return Long.compare(left.getRestartSkipRows(), right.getRestartSkipRows());
    }

    public Long getServerId() {
        return longOffsetValue(offset, SERVER_ID_KEY);
    }

    @Override
    public boolean isNeverStop() {
        return NO_STOPPING_OFFSET.equals(this);
    }

    /**
     * This method is inspired by {@link io.debezium.relational.history.HistoryRecordComparator}.
     */
    @Override
    public int compareTo(Offset offset) {
        BinlogOffset that = (BinlogOffset) offset;
        // the NO_STOPPING_OFFSET is the max offset
        if (NO_STOPPING_OFFSET.equals(that) && NO_STOPPING_OFFSET.equals(this)) {
            return 0;
        }
        if (NO_STOPPING_OFFSET.equals(this)) {
            return 1;
        }
        if (NO_STOPPING_OFFSET.equals(that)) {
            return -1;
        }

        if (this.isTimestampOffset() || that.isTimestampOffset()) {
            if (this.isTimestampOffset() && that.isTimestampOffset()) {
                return Long.compare(this.getTimestamp(), that.getTimestamp());
            }
            // A timestamp-only startup placeholder is resolved and filtered by event time when the
            // binlog opens, so it precedes every concrete position read from the binlog (row event
            // timestamps are not monotonic in physical binlog order).
            return this.isTimestampOffset() ? -1 : 1;
        }

        String gtidSetStr = this.getGtidSet();
        String targetGtidSetStr = that.getGtidSet();
        if (StringUtils.isNotEmpty(targetGtidSetStr)) {
            // The target offset uses GTIDs, so we ideally compare using GTIDs ...
            if (StringUtils.isNotEmpty(gtidSetStr)) {
                // Both have GTIDs, so base the comparison entirely on the GTID sets.
                if (gtidSetStr.equalsIgnoreCase(targetGtidSetStr)) {
                    return compareEventAndRow(this, that);
                }
                GtidSet gtidSet = new GtidSet(gtidSetStr.toLowerCase(Locale.ROOT));
                GtidSet targetGtidSet = new GtidSet(targetGtidSetStr.toLowerCase(Locale.ROOT));
                if (gtidSet.equals(targetGtidSet)) {
                    // Same GTID set means both offsets are within the same transaction boundary, so
                    // ordering must also consider per-event and per-row progress.
                    return compareEventAndRow(this, that);
                }
                // The GTIDs are not an exact match, so figure out if this is a subset of the target
                // offset
                // ...
                return gtidSet.isContainedWithin(targetGtidSet) ? -1 : 1;
            }
            // The target offset did use GTIDs while this did not use GTIDs. So, we assume
            // that this offset is older since GTIDs are often enabled but rarely disabled.
            // And if they are disabled,
            // it is likely that this offset would not include GTIDs as we would be trying
            // to read the binlog of a
            // server that no longer has GTIDs. And if they are enabled, disabled, and re-enabled,
            // per
            // https://dev.mysql.com/doc/refman/5.7/en/replication-gtids-failover.html all properly
            // configured slaves that
            // use GTIDs should always have the complete set of GTIDs copied from the master, in
            // which case
            // again we know that this offset not having GTIDs is before the target offset ...
            return -1;
        } else if (StringUtils.isNotEmpty(gtidSetStr)) {
            // This offset has a GTID but the target offset does not, so we need to compare
            // by binlog filename and position instead
            String thisFilename = this.getFilename();
            String thatFilename = that.getFilename();
            if (StringUtils.isNotEmpty(thisFilename) && StringUtils.isNotEmpty(thatFilename)) {
                int filenameCompare = thisFilename.compareToIgnoreCase(thatFilename);
                if (filenameCompare != 0) {
                    return filenameCompare;
                }
                // Same binlog file, compare by position
                return Long.compare(this.getPosition(), that.getPosition());
            }
            // Cannot compare, assume this is newer
            return 1;
        }

        // Both offsets are missing GTIDs. Look at the servers ...
        long serverId = this.getServerId();
        long targetServerId = that.getServerId();

        if (serverId != targetServerId) {
            // These are from different servers, and their binlog coordinates are not related. So
            // the only thing we can do
            // is compare timestamps, and we have to assume that the server timestamps can be
            // compared ...
            long timestamp = this.getTimestamp();
            long targetTimestamp = that.getTimestamp();
            // Timestamps are presupposes that they exist,
            // because timestamps do not exist for low watermark and high watermark.
            // If not judging here results in the really binlog offset comparison to watermark
            // always being true.
            if (timestamp != 0 && targetTimestamp != 0) {
                return Long.compare(timestamp, targetTimestamp);
            }
        }

        // First compare the MySQL binlog filenames
        if (this.getFilename().compareToIgnoreCase(that.getFilename()) != 0) {
            return this.getFilename().compareToIgnoreCase(that.getFilename());
        }

        // The filenames are the same, so compare the positions
        if (this.getPosition() != that.getPosition()) {
            return Long.compare(this.getPosition(), that.getPosition());
        }

        // The positions are the same, so compare the completed events in the transaction ...
        if (this.getRestartSkipEvents() != that.getRestartSkipEvents()) {
            return Long.compare(this.getRestartSkipEvents(), that.getRestartSkipEvents());
        }

        // The completed events are the same, so compare the row number ...
        return Long.compare(this.getRestartSkipRows(), that.getRestartSkipRows());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof BinlogOffset)) {
            return false;
        }
        BinlogOffset that = (BinlogOffset) o;
        return offset.equals(that.offset);
    }
}
