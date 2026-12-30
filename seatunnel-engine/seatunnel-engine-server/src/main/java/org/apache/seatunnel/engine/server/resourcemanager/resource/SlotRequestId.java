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

package org.apache.seatunnel.engine.server.resourcemanager.resource;

import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Carries the coordinator identity in an opaque Worker-minted allocation token. */
public final class SlotRequestId {
    private static final String PREFIX = "slot:";
    private static final String ID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
    private static final Pattern REQUEST =
            Pattern.compile(PREFIX + "(" + ID + "):" + ID + ":" + ID + ":(0|[1-9][0-9]{0,9})");
    private static final Pattern ALLOCATION =
            Pattern.compile(ID + "/" + ID + "/(" + PREFIX + ".+)");

    private SlotRequestId() {}

    /** A restarted resource manager has a fresh namespace, even on the same cluster member. */
    public static String namespace(UUID master) {
        return PREFIX + master + ":" + UUID.randomUUID() + ":";
    }

    /** Ordinary requests and historical allocations have no coordinator identity. */
    public static UUID issuer(String request) {
        if (request == null || !request.startsWith(PREFIX)) {
            return null;
        }
        Matcher match = REQUEST.matcher(request);
        if (!match.matches()) {
            return null;
        }
        try {
            Integer.parseInt(match.group(2));
            return UUID.fromString(match.group(1));
        } catch (NumberFormatException invalidIndex) {
            return null;
        }
    }

    /** Untracked calls keep the legacy token. A replay can never reuse a released token. */
    public static String allocation(UUID worker, String request) {
        String sequence = SlotProfile.newAllocationSequence(worker);
        return issuer(request) == null ? sequence : sequence + "/" + request;
    }

    public static String fromAllocation(String sequence) {
        if (sequence == null || !sequence.contains("/" + PREFIX)) {
            return null;
        }
        Matcher match = ALLOCATION.matcher(sequence);
        if (!match.matches()) {
            return null;
        }
        String request = match.group(1);
        return issuer(request) == null ? null : request;
    }
}
