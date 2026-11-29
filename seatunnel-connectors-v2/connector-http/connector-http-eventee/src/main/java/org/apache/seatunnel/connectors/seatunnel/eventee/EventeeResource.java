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
package org.apache.seatunnel.connectors.seatunnel.eventee;

import java.util.List;

/**
 * Identifies nine output families and their three native response groups.
 *
 * <p>Seven content arrays share one read; participants retain their native placeholder-capable
 * email identity.
 */
enum EventeeResource {
    HALLS("halls", 0),
    DAYS("days", 0),
    LECTURES("lectures", 0),
    SPEAKERS("speakers", 0),
    WORKSHOPS("workshops", 0),
    PAUSES("pauses", 0),
    TRACKS("tracks", 0),
    PARTNERS("partners", 1),
    PARTICIPANTS("participants", 2);
    final String key;
    final int group;

    EventeeResource(String key, int group) {
        this.key = key;
        this.group = group;
    }

    static List<String> names() {
        return List.of(
                "halls",
                "days",
                "lectures",
                "speakers",
                "workshops",
                "pauses",
                "tracks",
                "partners",
                "participants");
    }

    static EventeeResource find(String key) {
        for (EventeeResource resource : values()) if (resource.key.equals(key)) return resource;
        throw EventeeConfig.invalid("resources");
    }

    EventeeException failure(String reason) {
        return new EventeeException(key + ": " + reason);
    }
}
