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
package org.apache.seatunnel.connectors.seatunnel.dixa;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.ArrayList;
import java.util.List;

/**
 * Keeps the frozen Dixa range and the current ordered window position.
 *
 * <p>When response limits force a split, pending ends retain the exact right-hand intervals.
 */
final class DixaSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final String ID = "dixa-conversation-export";

    final String scope;
    final long scanEnd;
    long from;
    long to;
    int windowsRead;
    // The digest covers the full response, including any discarded boundary records.
    int row;
    String digest;
    final List<Long> pendingEnds = new ArrayList<>();

    DixaSplit(String scope, long scanEnd, long from, long to) {
        this.scope = scope;
        this.scanEnd = scanEnd;
        this.from = from;
        this.to = to;
    }

    @Override
    public String splitId() {
        return ID;
    }

    /**
     * Verifies scope and all window positions before restoration opens a request.
     *
     * <p>The pending ends descend toward the current window and cannot enclose data after scanEnd.
     */
    void validate(DixaConfig config) {
        if (!config.scope.equals(scope)
                || config.configuredEnd != null && scanEnd != config.configuredEnd
                || from < config.start
                || from > scanEnd
                || to > config.nextEnd(from, scanEnd)
                || to < from
                || from < scanEnd && to == from
                || windowsRead < 0
                || windowsRead > config.maxWindows
                || row < 0
                || row >= config.maxRecords
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || pendingEnds.size() > 32
                || from == scanEnd && (row != 0 || !pendingEnds.isEmpty())) {
            throw DixaConfig.invalid("checkpoint scope or position");
        }
        Long previous = null;
        for (Long end : pendingEnds) {
            if (end == null
                    || end <= to
                    || end > config.nextEnd(from, scanEnd)
                    || previous != null && end >= previous) {
                throw DixaConfig.invalid("checkpoint window boundaries");
            }
            previous = end;
        }
    }

    DixaSplit copy() {
        DixaSplit snapshot = new DixaSplit(scope, scanEnd, from, to);
        snapshot.windowsRead = windowsRead;
        snapshot.row = row;
        snapshot.digest = digest;
        snapshot.pendingEnds.addAll(pendingEnds);
        return snapshot;
    }

    /**
     * Narrows a fresh oversized window while retaining its exact complementary half.
     *
     * <p>Once a row is published, the original window identity is required for replay.
     */
    void narrow() {
        if (row != 0) {
            throw new DixaException(
                    "checkpoint window changed or exceeds the configured response limits");
        }
        long midpoint = from + (to - from) / 2;
        if (midpoint == from) {
            throw new DixaException("response exceeds limits for a one-millisecond export window");
        }
        ++windowsRead;
        pendingEnds.add(to);
        to = midpoint;
    }

    /**
     * Commits the current exclusive boundary and selects the next unvisited interval.
     *
     * <p>The right half of an adaptively narrowed window takes precedence over a nominal new one.
     */
    void advance(DixaConfig config) {
        ++windowsRead;
        from = to;
        to =
                pendingEnds.isEmpty()
                        ? config.nextEnd(from, scanEnd)
                        : pendingEnds.remove(pendingEnds.size() - 1);
        row = 0;
        digest = null;
    }
}
