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
import java.util.List;

class MemberVersionCheckTest {

    @Test
    void testSameAndNeighbouringMinorVersionsMayJoin() {
        assertJoins("3.2.0", members("3.2.0"), "3.2.0");
        assertJoins("3.2.0", members("3.2.0"), "3.2.5");
        assertJoins("3.2.0", members("3.2.0"), "3.3.0");
        assertJoins("3.3.0", members("3.3.0", "3.2.1"), "3.2.0");
        assertJoins("3.2.0", members("3.2.0"), "3.3.0-SNAPSHOT");
        assertJoins("3.1.1-SNAPSHOT", members("3.1.1-SNAPSHOT"), "3.1.1-SNAPSHOT");
    }

    @Test
    void testSkippedMinorVersionIsRefused() {
        assertRefused("3.2.0", members("3.2.0"), "3.4.0");
        assertRefused("3.4.0", members("3.4.0"), "3.2.0");
    }

    @Test
    void testThirdMinorVersionIsRefused() {
        // 3.2 and 3.4 would be in one cluster, although each is next to the master's 3.3.
        assertRefused("3.3.0", members("3.3.0", "3.2.0"), "3.4.0");
        assertRefused("3.3.0", members("3.3.0", "3.4.0"), "3.2.0");
    }

    @Test
    void testOtherMajorVersionIsRefused() {
        assertRefused("3.9.0", members("3.9.0"), "4.0.0");
        assertRefused("4.0.0", members("4.0.0"), "3.9.0");
    }

    @Test
    void testMemberWithoutAVersionIsRefused() {
        IllegalStateException missing = assertRefused("3.2.0", members("3.2.0"), null);
        Assertions.assertTrue(missing.getMessage().contains("does not report"));
        assertRefused("3.2.0", members("3.2.0"), "<unknown>");
        assertRefused("3.2.0", members("3.2.0"), "");
    }

    @Test
    void testRefusalDoesNotEchoControlCharactersOrLongText() {
        IllegalStateException lineBreak =
                assertRefused("3.2.0", members("3.2.0"), "9.9\nforged log line");
        Assertions.assertFalse(lineBreak.getMessage().contains("\n"));

        StringBuilder longVersion = new StringBuilder("3.9.");
        for (int i = 0; i < 500; i++) {
            longVersion.append('x');
        }
        IllegalStateException tooLong =
                assertRefused("3.2.0", members("3.2.0"), longVersion.toString());
        Assertions.assertTrue(tooLong.getMessage().length() < 400, tooLong.getMessage());

        // A member that was let in can report such a version as well.
        IllegalStateException fromMember =
                assertRefused("3.2.0", members("3.2.\u001b[2J" + longVersion, "3.2.0"), "3.4.0");
        Assertions.assertFalse(fromMember.getMessage().contains("\u001b"));
        Assertions.assertTrue(fromMember.getMessage().length() < 400, fromMember.getMessage());
    }

    @Test
    void testCurrentMembersWithoutAVersionAreIgnored() {
        assertJoins("3.2.0", members("3.2.0", null, "<unknown>"), "3.3.0");
    }

    @Test
    void testMasterWithoutAVersionDoesNotCheck() {
        assertJoins("<unknown>", members("<unknown>"), "<unknown>");
        assertJoins("<unknown>", members("<unknown>"), null);
        assertJoins(null, Collections.emptyList(), "3.2.0");
    }

    private static List<String> members(String... versions) {
        return Arrays.asList(versions);
    }

    private static void assertJoins(String local, List<String> members, String joining) {
        Assertions.assertDoesNotThrow(
                () -> MemberVersionCheck.validateJoin(local, members, joining));
    }

    private static IllegalStateException assertRefused(
            String local, List<String> members, String joining) {
        return Assertions.assertThrows(
                IllegalStateException.class,
                () -> MemberVersionCheck.validateJoin(local, members, joining));
    }
}
