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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.server.MemberVersionCheck;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class UpdateTagsServiceTest {

    @Test
    void testNewTagsKeepTheMemberVersion() {
        Map<String, String> previous = new HashMap<>();
        previous.put("group", "a");
        previous.put(MemberVersionCheck.VERSION_ATTRIBUTE, "3.2.0");
        Map<String, String> tags = new HashMap<>();
        tags.put("group", "b");

        UpdateTagsService.keepMemberVersion(tags, previous);

        Assertions.assertEquals("b", tags.get("group"));
        Assertions.assertEquals("3.2.0", tags.get(MemberVersionCheck.VERSION_ATTRIBUTE));
        Assertions.assertEquals(2, tags.size());
    }

    @Test
    void testMemberVersionCannotBeSetAsATag() {
        Map<String, String> tags = new HashMap<>();
        tags.put(MemberVersionCheck.VERSION_ATTRIBUTE, "9.9.9");

        UpdateTagsService.keepMemberVersion(
                tags, Collections.singletonMap(MemberVersionCheck.VERSION_ATTRIBUTE, "3.2.0"));
        Assertions.assertEquals("3.2.0", tags.get(MemberVersionCheck.VERSION_ATTRIBUTE));

        UpdateTagsService.keepMemberVersion(tags, Collections.emptyMap());
        Assertions.assertFalse(tags.containsKey(MemberVersionCheck.VERSION_ATTRIBUTE));
    }
}
