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
package org.apache.seatunnel.api.source;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

class SourcePositionTest {

    @Test
    void copiesCoordinatesAndExposesThemReadOnly() {
        Map<String, String> coordinates = new LinkedHashMap<>();
        coordinates.put("file", "mysql-bin.000001");
        coordinates.put("pos", "154");

        SourcePosition position = new SourcePosition("MYSQL_BINLOG", 1, coordinates);
        coordinates.put("pos", "999");
        coordinates.put("gtids", "late");

        Assertions.assertEquals("MYSQL_BINLOG", position.getFamily());
        Assertions.assertEquals(1, position.getSchemaVersion());
        Assertions.assertEquals(
                Arrays.asList("file", "pos"), new ArrayList<>(position.getCoordinates().keySet()));
        Assertions.assertEquals("154", position.getCoordinates().get("pos"));
        Assertions.assertThrows(
                UnsupportedOperationException.class,
                () -> position.getCoordinates().put("pos", "1"));
    }

    @Test
    void rejectsAMissingOrBlankFamily() {
        Map<String, String> coordinates = Collections.singletonMap("lsn", "1");

        Assertions.assertThrows(
                NullPointerException.class, () -> new SourcePosition(null, 1, coordinates));
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> new SourcePosition(" ", 1, coordinates));
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> new SourcePosition("FILE\n", 1, coordinates));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourcePosition("FILE", 1, Collections.singletonMap("a\tb", "1")));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SourcePosition(
                                repeat('F', SourcePosition.MAX_NAME_LENGTH + 1), 1, coordinates));
    }

    @Test
    void rejectsANonPositiveSchemaVersion() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourcePosition("FILE", 0, Collections.singletonMap("rows", "1")));
    }

    @Test
    void rejectsMissingEmptyOrIncompleteCoordinates() {
        Assertions.assertThrows(
                NullPointerException.class, () -> new SourcePosition("FILE", 1, null));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourcePosition("FILE", 1, Collections.emptyMap()));
        Assertions.assertThrows(
                NullPointerException.class,
                () -> new SourcePosition("FILE", 1, Collections.singletonMap("rows", null)));
        Assertions.assertThrows(
                NullPointerException.class,
                () -> new SourcePosition("FILE", 1, Collections.singletonMap(null, "1")));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SourcePosition("FILE", 1, Collections.singletonMap("", "1")));
    }

    @Test
    void boundsTheNumberOfCoordinatesButNotACoordinateValue() {
        Map<String, String> atLimit = new LinkedHashMap<>();
        for (int i = 0; i < SourcePosition.MAX_COORDINATES; i++) {
            atLimit.put("k" + i, "v");
        }
        Map<String, String> overLimit = new LinkedHashMap<>(atLimit);
        overLimit.put("one-more", "v");
        String longGtidSet = repeat('g', 100_000);

        Assertions.assertEquals(
                SourcePosition.MAX_COORDINATES,
                new SourcePosition("TEST", 1, atLimit).getCoordinates().size());
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> new SourcePosition("TEST", 1, overLimit));
        Assertions.assertEquals(
                longGtidSet,
                new SourcePosition(
                                "MYSQL_BINLOG", 1, Collections.singletonMap("gtids", longGtidSet))
                        .getCoordinates()
                        .get("gtids"));
    }

    @Test
    void positionsAreEqualWhenFamilyVersionAndCoordinatesAreEqual() {
        Map<String, String> coordinates = new LinkedHashMap<>();
        coordinates.put("file", "binlog.000003");
        coordinates.put("pos", "154");
        SourcePosition position = new SourcePosition("MYSQL_BINLOG", 1, coordinates);

        Assertions.assertEquals(position, new SourcePosition("MYSQL_BINLOG", 1, coordinates));
        Assertions.assertEquals(
                position.hashCode(), new SourcePosition("MYSQL_BINLOG", 1, coordinates).hashCode());
        Assertions.assertNotEquals(position, new SourcePosition("MYSQL_BINLOG", 2, coordinates));
        Assertions.assertNotEquals(position, new SourcePosition("OTHER", 1, coordinates));
        coordinates.put("pos", "155");
        Assertions.assertNotEquals(position, new SourcePosition("MYSQL_BINLOG", 1, coordinates));
        Assertions.assertEquals("MYSQL_BINLOG/1{file=binlog.000003, pos=154}", position.toString());
    }

    static String repeat(char c, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, c);
        return new String(chars);
    }
}
