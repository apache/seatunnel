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

/** Publishes the member's wire capabilities and keeps them separate from user-defined slot tags. */
public final class MemberRpcCapabilities {
    private static final String MEMBER_FRAMES_V1 =
            "org.apache.seatunnel.internal.rpc.member-frames.v1";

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
        config.getMemberAttributeConfig().setAttribute(MEMBER_FRAMES_V1, "1");
        config.getMemberAttributeConfig().setAttribute(TASK_GROUP_V1, "1");
        config.getMemberAttributeConfig().setAttribute(TASK_COMMAND_V1, "1");
    }

    /**
     * Determines whether to send an engine frame to this live Hazelcast member. Released 3.1.0
     * members do not advertise the receiver and require their original operation format.
     *
     * @param member current target incarnation in the Hazelcast membership
     * @return whether this member accepts version-one engine frames
     */
    public static boolean supportsMemberFrames(Member member) {
        if (member == null) {
            throw new IllegalStateException("RPC target left the membership");
        }
        return "1".equals(member.getAttribute(MEMBER_FRAMES_V1));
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
        tags.remove(MEMBER_FRAMES_V1);
        tags.remove(TASK_GROUP_V1);
        tags.remove(TASK_COMMAND_V1);
        return tags;
    }

    static Map<String, String> replaceTags(Member member, Map<String, String> tags) {
        Map<String, String> replacement = slotTags(tags);
        if (supportsMemberFrames(member)) {
            replacement.put(MEMBER_FRAMES_V1, "1");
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
