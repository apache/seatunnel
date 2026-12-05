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

package org.apache.seatunnel.engine.cluster.hazelcast;

import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;

import java.util.HashMap;
import java.util.Map;

/** Publishes the member's task-group wire capability separately from user-defined slot tags. */
public final class MemberRpcCapabilities {
    private static final String EXTERNAL_ELECTION =
            "org.apache.seatunnel.internal.external-election";

    /** Old clients can keep using the transport coordinator to enter the cluster. */
    public static void advertiseExternalElection(Config config) {
        config.getMemberAttributeConfig().setAttribute(EXTERNAL_ELECTION, "1");
    }

    public static boolean usesExternalElection(Member member) {
        return member != null && "1".equals(member.getAttribute(EXTERNAL_ELECTION));
    }

    private static final String TASK_GROUP_V1 = "org.apache.seatunnel.internal.rpc.task-group.v1";

    private static final String TASK_COMMAND_V1 =
            "org.apache.seatunnel.internal.rpc.task-command.v1";

    private MemberRpcCapabilities() {}

    /**
     * Adds the capability before joining the cluster, so its lifetime matches the member UUID.
     *
     * @param config configuration of a member which implements the version-one receiver
     */
    public static void advertise(Config config) {
        config.getMemberAttributeConfig().setAttribute(TASK_GROUP_V1, "1");
        config.getMemberAttributeConfig().setAttribute(TASK_COMMAND_V1, "1");
    }

    /**
     * Tests this member's join metadata. A released 3.1.0 member has no capability attribute.
     *
     * @param member current target, or null when membership has changed
     * @return true when the version-one receiver is advertised
     */
    public static boolean supportsTaskGroupV1(Member member) {
        return member != null && "1".equals(member.getAttribute(TASK_GROUP_V1));
    }

    /** True only for the member incarnation that registered the version-one mutation handler. */
    public static boolean supportsTaskCommandV1(Member member) {
        return member != null && "1".equals(member.getAttribute(TASK_COMMAND_V1));
    }

    /**
     * Extracts user-visible slot tags, preserving the caller's map.
     *
     * @param attributes member attributes including protocol capabilities
     * @return independent map of scheduling tags
     */
    public static Map<String, String> slotTags(Map<String, String> attributes) {
        Map<String, String> tags = new HashMap<>(attributes);
        tags.remove(EXTERNAL_ELECTION);
        tags.remove(TASK_GROUP_V1);
        tags.remove(TASK_COMMAND_V1);
        return tags;
    }

    static Map<String, String> replaceTags(Member member, Map<String, String> tags) {
        Map<String, String> replacement = slotTags(tags);
        if (usesExternalElection(member)) {
            replacement.put(EXTERNAL_ELECTION, "1");
        }
        if (supportsTaskGroupV1(member)) {
            replacement.put(TASK_GROUP_V1, "1");
        }
        if (supportsTaskCommandV1(member)) {
            replacement.put(TASK_COMMAND_V1, "1");
        }
        return replacement;
    }
}
