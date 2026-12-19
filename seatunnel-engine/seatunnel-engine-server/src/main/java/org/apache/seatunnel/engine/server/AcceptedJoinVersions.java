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

package org.apache.seatunnel.engine.server;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Versions of members the master has accepted but that are not in the member list yet.
 *
 * <p>Hazelcast collects accepted members for a few seconds before it adds them, so two members that
 * join at the same time are not visible to each other's check through the member list.
 */
final class AcceptedJoinVersions {

    /** Longer than the longest time Hazelcast waits before it adds accepted members. */
    static final long RETENTION_MILLIS = TimeUnit.SECONDS.toMillis(60);

    private final Map<Object, Accepted> accepted = new LinkedHashMap<>();

    /** Remembers that the member with this key was accepted with the given version. */
    synchronized void add(Object memberKey, String version, long nowMillis) {
        accepted.put(memberKey, new Accepted(version, nowMillis));
    }

    /** Returns the versions accepted recently, other than the one of the given member. */
    synchronized List<String> versionsOfOthers(Object memberKey, long nowMillis) {
        List<String> versions = new ArrayList<>();
        Iterator<Map.Entry<Object, Accepted>> entries = accepted.entrySet().iterator();
        while (entries.hasNext()) {
            Map.Entry<Object, Accepted> entry = entries.next();
            if (nowMillis - entry.getValue().acceptedAtMillis > RETENTION_MILLIS) {
                entries.remove();
            } else if (!entry.getKey().equals(memberKey)) {
                versions.add(entry.getValue().version);
            }
        }
        return versions;
    }

    private static final class Accepted {
        private final String version;
        private final long acceptedAtMillis;

        private Accepted(String version, long acceptedAtMillis) {
            this.version = version;
            this.acceptedAtMillis = acceptedAtMillis;
        }
    }
}
