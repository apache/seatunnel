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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

class AcceptedJoinVersionsTest {

    private static final long MAX_WAIT_MILLIS = 20_000;

    @Test
    void testAcceptedMembersAreSeenByTheNextJoinCheck() {
        AcceptedJoinVersions accepted = new AcceptedJoinVersions(MAX_WAIT_MILLIS);
        accepted.add("a", "3.2.0", 1_000);
        accepted.add("b", "3.3.0", 2_000);

        Assertions.assertEquals(
                Arrays.asList("3.2.0", "3.3.0"), accepted.versionsOfOthers("c", 3_000));
    }

    @Test
    void testAMemberThatAsksAgainIsNotComparedWithItself() {
        AcceptedJoinVersions accepted = new AcceptedJoinVersions(MAX_WAIT_MILLIS);
        accepted.add("a", "3.2.0", 1_000);
        accepted.add("a", "3.2.0", 1_500);

        Assertions.assertEquals(Collections.emptyList(), accepted.versionsOfOthers("a", 2_000));
    }

    @Test
    void testAcceptedMembersAreForgottenAfterTheRetention() {
        AcceptedJoinVersions accepted = new AcceptedJoinVersions(MAX_WAIT_MILLIS);
        accepted.add("a", "3.2.0", 1_000);

        long justInside = 1_000 + accepted.getRetentionMillis();
        Assertions.assertEquals(
                Collections.singletonList("3.2.0"), accepted.versionsOfOthers("b", justInside));
        Assertions.assertEquals(
                Collections.emptyList(), accepted.versionsOfOthers("b", justInside + 1));
    }

    @Test
    void testRetentionFollowsTheTimeHazelcastCollectsMembers() {
        Assertions.assertEquals(
                5_000 + AcceptedJoinVersions.MEMBER_LIST_UPDATE_MARGIN_MILLIS,
                new AcceptedJoinVersions(5_000).getRetentionMillis());
        Assertions.assertEquals(
                120_000 + AcceptedJoinVersions.MEMBER_LIST_UPDATE_MARGIN_MILLIS,
                new AcceptedJoinVersions(120_000).getRetentionMillis());
    }

    @Test
    void testAMemberInTheMemberListIsForgotten() {
        AcceptedJoinVersions accepted = new AcceptedJoinVersions(MAX_WAIT_MILLIS);
        accepted.add("a", "3.2.0", 1_000);
        accepted.add("b", "3.3.0", 1_000);

        accepted.removeAll(Arrays.asList("a", "unknown"));

        Assertions.assertEquals(
                Collections.singletonList("3.3.0"), accepted.versionsOfOthers("c", 2_000));
    }
}
