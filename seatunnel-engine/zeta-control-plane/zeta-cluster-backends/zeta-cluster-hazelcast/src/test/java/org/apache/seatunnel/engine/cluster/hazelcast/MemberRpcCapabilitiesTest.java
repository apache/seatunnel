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
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MemberRpcCapabilitiesTest {
    @Test
    void keepsNegotiationMetadataOutOfUserTagsAndPreservesItAcrossTagUpdates() {
        Config config = new Config();
        config.getMemberAttributeConfig().setAttribute("rack", "west");
        MemberRpcCapabilities.advertise(config);
        Map<String, String> attributes = config.getMemberAttributeConfig().getAttributes();
        Member member = mock(Member.class);
        when(member.getAttribute(anyString()))
                .thenAnswer(call -> attributes.get((String) call.getArgument(0)));
        assertEquals(Map.of("rack", "west"), MemberRpcCapabilities.slotTags(attributes));
        Map<String, String> updated =
                MemberRpcCapabilities.replaceTags(member, Map.of("rack", "east"));
        assertEquals("east", updated.get("rack"));
        String internalKey =
                attributes.keySet().stream().filter(key -> !key.equals("rack")).findFirst().get();
        assertEquals("1", updated.get(internalKey));
        Member legacy = mock(Member.class);
        assertFalse(MemberRpcCapabilities.supportsTaskGroupV1(legacy));
        assertEquals(Map.of(), MemberRpcCapabilities.replaceTags(legacy, Map.of(internalKey, "1")));
    }
}
