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

import com.github.shyiko.mysql.binlog.GtidSet.Interval;
import com.github.shyiko.mysql.binlog.GtidSet.UUIDSet;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/*
 * Utils for handling GTIDs.
 */
public class GtidUtils {

    public static final String FILE_POSITION_STARTUP = "seatunnel.mysql.file.position.startup";

    private static final Pattern TAG_NAME = Pattern.compile("[a-zA-Z_][a-zA-Z_0-9]{0,31}");
    private static final Pattern TAG = Pattern.compile(":" + TAG_NAME.pattern() + ":");
    private static final Pattern INTERVAL = Pattern.compile("[0-9]+(?:-[0-9]+)?");

    /**
     * The binlog client treats non-numeric tokens as tags and can silently drop a malformed
     * trailing interval. Validate the entire configured position before accepting it.
     */
    public static void validateStartupGtidSet(String value) {
        for (String entry : value.split(",", -1)) {
            String[] parts = entry.split(":", -1);
            if (!UUID.fromString(parts[0]).toString().equalsIgnoreCase(parts[0])) {
                throw new IllegalArgumentException("Invalid GTID server UUID");
            }
            boolean needsInterval = true;
            for (int i = 1; i < parts.length; i++) {
                String part = parts[i];
                if (TAG_NAME.matcher(part).matches() && (i == 1 || !needsInterval)) {
                    needsInterval = true;
                    continue;
                }
                if (!INTERVAL.matcher(part).matches()) {
                    throw new IllegalArgumentException("Invalid GTID interval");
                }
                int dash = part.indexOf('-');
                long start = Long.parseLong(dash < 0 ? part : part.substring(0, dash));
                long end = dash < 0 ? start : Long.parseLong(part.substring(dash + 1));
                if (start == 0 || end < start || end == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("GTID interval out of range");
                }
                needsInterval = false;
            }
            if (needsInterval) {
                throw new IllegalArgumentException("Missing GTID interval");
            }
        }
    }

    public static boolean hasTag(String set) {
        return set != null && TAG.matcher(set).find();
    }

    /**
     * Debezium 1.9 indexes intervals by UUID only. Keep the binlog client's (UUID, tag) identity
     * until the dump request. Never fill gaps or mark a new tag on an existing server as consumed
     * just because its sequence numbers overlap another tag.
     */
    public static String taggedResumeSet(
            String available, String checkpoint, String purged, MySqlConnectorConfig config) {
        return taggedResumeSet(
                available,
                checkpoint,
                purged,
                config.gtidSourceFilter(),
                config.gtidNewChannelPosition()
                        == MySqlConnectorConfig.GtidNewChannelPosition.EARLIEST,
                config.getConfig().getBoolean(FILE_POSITION_STARTUP, false));
    }

    static String taggedResumeSet(
            String available,
            String checkpoint,
            String purged,
            Predicate<String> sourceFilter,
            boolean earliest,
            boolean filePositionStartup) {
        com.github.shyiko.mysql.binlog.GtidSet executed =
                new com.github.shyiko.mysql.binlog.GtidSet(available);
        com.github.shyiko.mysql.binlog.GtidSet restored =
                new com.github.shyiko.mysql.binlog.GtidSet(checkpoint);
        com.github.shyiko.mysql.binlog.GtidSet removed =
                new com.github.shyiko.mysql.binlog.GtidSet(purged);
        com.github.shyiko.mysql.binlog.GtidSet resume =
                new com.github.shyiko.mysql.binlog.GtidSet("");
        boolean legacyPosition = filePositionStartup && !hasTag(checkpoint);
        Set<UUID> restoredServers = new HashSet<>();
        for (UUIDSet stream : restored.getUUIDSets()) {
            if (sourceFilter == null || sourceFilter.test(stream.getUUID())) {
                restoredServers.add(stream.getServerId());
                resume.putUUIDSet(
                        legacyPosition
                                ? restoreStartupPrefix(
                                        stream, executed.getUUIDSet(stream.getUUID()))
                                : stream);
            }
        }
        if (!resume.isContainedWithin(executed)) {
            throw new IllegalStateException("The server is missing checkpoint GTIDs");
        }
        for (UUIDSet stream : executed.getUUIDSets()) {
            boolean excluded = sourceFilter != null && !sourceFilter.test(stream.getUUID());
            if (excluded || (!earliest && !restoredServers.contains(stream.getServerId()))) {
                resume.putUUIDSet(stream);
            }
        }
        if (!removed.isContainedWithin(resume)) {
            throw new IllegalStateException("Required tagged or untagged GTIDs have been purged");
        }
        return resume.toString();
    }

    // Older file-position checkpoints start at the first observed transaction. Include only
    // executed untagged intervals before it. Holes inside the checkpoint still need replication.
    private static UUIDSet restoreStartupPrefix(UUIDSet saved, UUIDSet history) {
        if (history == null || saved.getIntervals().isEmpty()) {
            return saved;
        }
        long first = saved.getIntervals().get(0).getStart();
        if (first <= 1) {
            return saved;
        }
        List<Interval> intervals = new ArrayList<>();
        for (Interval interval : history.getIntervals()) {
            if (interval.getStart() >= first) {
                break;
            }
            intervals.add(
                    new Interval(interval.getStart(), Math.min(interval.getEnd(), first - 1)));
        }
        intervals.addAll(saved.getIntervals());
        return new UUIDSet(saved.getServerId(), intervals);
    }

    /**
     * This method corrects the GTID set that has been restored from a state or checkpoint using the
     * GTID set fetched from the server via SHOW MASTER STATUS. During the correction process, the
     * restored GTID set is adjusted according to the server's GTID set to ensure it does not exceed
     * the latter. For each UUID in the restored GTID set, if it exists in the server's GTID set,
     * then it will be adjusted according to the server's GTID set; if it does not exist in the
     * server's GTID set, it will be directly added to the new GTID set.
     */
    public static GtidSet fixRestoredGtidSet(GtidSet serverGtidSet, GtidSet restoredGtidSet) {
        Map<String, GtidSet.UUIDSet> newSet = new HashMap<>();
        serverGtidSet.getUUIDSets().forEach(uuidSet -> newSet.put(uuidSet.getUUID(), uuidSet));
        for (GtidSet.UUIDSet uuidSet : restoredGtidSet.getUUIDSets()) {
            GtidSet.UUIDSet serverUuidSet = newSet.get(uuidSet.getUUID());
            if (serverUuidSet != null) {
                long restoredIntervalEnd = getIntervalEnd(uuidSet);
                List<com.github.shyiko.mysql.binlog.GtidSet.Interval> newIntervals =
                        new ArrayList<>();
                for (GtidSet.Interval serverInterval : serverUuidSet.getIntervals()) {
                    if (serverInterval.getEnd() <= restoredIntervalEnd) {
                        newIntervals.add(
                                new com.github.shyiko.mysql.binlog.GtidSet.Interval(
                                        serverInterval.getStart(), serverInterval.getEnd()));
                    } else if (serverInterval.getStart() <= restoredIntervalEnd
                            && serverInterval.getEnd() > restoredIntervalEnd) {
                        newIntervals.add(
                                new com.github.shyiko.mysql.binlog.GtidSet.Interval(
                                        serverInterval.getStart(), restoredIntervalEnd));
                    }
                }
                newSet.put(
                        uuidSet.getUUID(),
                        new GtidSet.UUIDSet(
                                new com.github.shyiko.mysql.binlog.GtidSet.UUIDSet(
                                        uuidSet.getUUID(), newIntervals)));
            } else {
                newSet.put(uuidSet.getUUID(), uuidSet);
            }
        }
        return new GtidSet(newSet);
    }

    /**
     * This method merges one GTID set (toMerge) into another (base), without overwriting the
     * existing elements in the base GTID set.
     */
    public static GtidSet mergeGtidSetInto(GtidSet base, GtidSet toMerge) {
        Map<String, GtidSet.UUIDSet> newSet = new HashMap<>();
        base.getUUIDSets().forEach(uuidSet -> newSet.put(uuidSet.getUUID(), uuidSet));
        for (GtidSet.UUIDSet uuidSet : toMerge.getUUIDSets()) {
            if (!newSet.containsKey(uuidSet.getUUID())) {
                newSet.put(uuidSet.getUUID(), uuidSet);
            }
        }
        return new GtidSet(newSet);
    }

    private static long getIntervalEnd(GtidSet.UUIDSet uuidSet) {
        return uuidSet.getIntervals().stream()
                .mapToLong(GtidSet.Interval::getEnd)
                .max()
                .getAsLong();
    }
}
