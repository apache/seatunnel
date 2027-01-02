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

import com.github.shyiko.mysql.binlog.GtidSet;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.MySqlGtid;
import com.github.shyiko.mysql.binlog.event.PreviousGtidSetEventData;

/**
 * Read the requested file once, starting at its header. PREVIOUS_GTIDS also covers inactive tags. A
 * smaller transaction number alone does not prove that it precedes the requested position.
 */
final class TaggedBinlogStartup {
    private final long position;
    private long next = 4;
    private GtidSet completed;
    private MySqlGtid pending;
    private long transactionEnd;
    private boolean failed;
    private boolean complete;

    TaggedBinlogStartup(long position) {
        this.position = Math.max(4, position);
    }

    boolean isComplete() {
        return complete;
    }

    GtidSet completed() {
        return completed;
    }

    boolean consume(Event event) {
        if (failed) {
            return false;
        }
        try {
            return advance(event);
        } catch (RuntimeException failure) {
            failed = true;
            throw failure;
        }
    }

    private boolean advance(Event event) {
        EventHeaderV4 header = event.getHeader();
        EventType type = header.getEventType();
        if ((type == EventType.ROTATE && header.getTimestamp() == 0)
                || type == EventType.HEARTBEAT
                || type == EventType.HEARTBEAT_V2) {
            return false;
        }
        if (header.getPosition() != next
                || type == EventType.ROTATE
                || type == EventType.INCIDENT) {
            throw new IllegalStateException("Discontinuous binlog before startup position");
        }
        next = header.getNextPosition();
        if (type == EventType.FORMAT_DESCRIPTION && completed == null) {
            return false;
        }
        if (completed == null) {
            if (type != EventType.PREVIOUS_GTIDS) {
                throw new IllegalStateException("Missing PREVIOUS_GTIDS at binlog start");
            }
            PreviousGtidSetEventData previous = event.getData();
            completed = new GtidSet(previous.getGtidSet());
            // Positions 0 and 4 both mean the beginning of the file.
            if (position == 4 || position == header.getPosition()) {
                complete = true;
                return true;
            }
        } else if (pending == null) {
            long length;
            if (type == EventType.GTID_TAGGED) {
                GtidTaggedEventData data = event.getData();
                pending = data.getMySqlGtid();
                length = data.getTransactionLength();
            } else if (type == EventType.GTID) {
                GtidEventData data = event.getData();
                pending = data.getMySqlGtid();
                length = data.getTransactionLength();
            } else {
                throw new IllegalStateException("Expected GTID before startup position");
            }
            // MySQL includes the GTID event itself in the transaction length.
            transactionEnd = Math.addExact(header.getPosition(), length);
            if (transactionEnd <= next || transactionEnd > position) {
                throw new IllegalArgumentException(
                        "Tagged GTID startup requires a transaction boundary");
            }
        } else if (next > transactionEnd
                || type == EventType.GTID
                || type == EventType.GTID_TAGGED) {
            throw new IllegalStateException("Inconsistent binlog transaction length");
        } else if (next == transactionEnd) {
            completed.addGtid(pending);
            pending = null;
        }
        if (next < position) {
            return false;
        }
        if (next != position || pending != null) {
            throw new IllegalArgumentException(
                    "Tagged GTID startup requires a transaction boundary");
        }
        complete = true;
        return true;
    }
}
