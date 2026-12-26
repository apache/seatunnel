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
import java.util.Collection;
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
 *
 * <p>An entry lives from the accepted join request until the member is in the member list, which is
 * the authority from then on. A waiting member keeps asking, and each request renews its entry. A
 * member that stops while it waits asks no more and is forgotten after the retention.
 */
final class AcceptedJoinVersions {

    /** Time left for the member list to be updated once Hazelcast stops collecting members. */
    static final long MEMBER_LIST_UPDATE_MARGIN_MILLIS = TimeUnit.SECONDS.toMillis(30);

    private final long retentionMillis;

    private final Map<Object, Accepted> accepted = new LinkedHashMap<>();

    /**
     * @param maxWaitBeforeJoinMillis the time after which Hazelcast adds the collected members on
     *     the next join request
     */
    AcceptedJoinVersions(long maxWaitBeforeJoinMillis) {
        this.retentionMillis = maxWaitBeforeJoinMillis + MEMBER_LIST_UPDATE_MARGIN_MILLIS;
    }

    long getRetentionMillis() {
        return retentionMillis;
    }

    /** Remembers that the member with this key was accepted with the given version. */
    synchronized void add(Object memberKey, String version, long nowMillis) {
        accepted.put(memberKey, new Accepted(version, nowMillis));
    }

    /** Forgets the members with these keys, because they are in the member list now. */
    synchronized void removeAll(Collection<?> memberKeys) {
        accepted.keySet().removeAll(memberKeys);
    }

    /** Returns the versions accepted recently, other than the one of the given member. */
    synchronized List<String> versionsOfOthers(Object memberKey, long nowMillis) {
        List<String> versions = new ArrayList<>();
        Iterator<Map.Entry<Object, Accepted>> entries = accepted.entrySet().iterator();
        while (entries.hasNext()) {
            Map.Entry<Object, Accepted> entry = entries.next();
            if (nowMillis - entry.getValue().acceptedAtMillis > retentionMillis) {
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
