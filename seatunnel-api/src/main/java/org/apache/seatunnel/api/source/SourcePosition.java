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

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A position in a source, kept in the connector's own coordinates.
 *
 * <p>The family names how to read the coordinates, for example {@code MYSQL_BINLOG} with {@code
 * file} and {@code pos}, or {@code FILE} with {@code path} and {@code rows}. The schema version
 * changes when a family changes its keys. Positions are comparable only within one family, and a
 * consumer must tolerate different keys within one family: a start position that was configured as
 * a timestamp carries only that timestamp until the first record replaces it with full coordinates.
 *
 * <p>Coordinates are offsets only. They must never contain credentials, connection URLs or other
 * authentication material, because engines ship them between cluster members and store them. A
 * coordinate value is never {@code null}: a coordinate the source has no value for is left out.
 *
 * <p>A position reported here is what a reader has observed. It is not a checkpointed position and
 * is never used for recovery.
 *
 * <p>Instances are immutable: the coordinates are copied at construction and exposed as an
 * unmodifiable map. Two positions are equal when family, schema version and coordinates are equal,
 * so a reader can tell whether its position moved. A position has between 1 and 32 coordinates, and
 * the family and each key have at most 256 characters. Coordinate values are not limited here,
 * since some are long by nature, such as a GTID set; an engine may bound them when it transports a
 * position.
 */
@Experimental
public final class SourcePosition {

    static final int MAX_COORDINATES = 32;
    static final int MAX_NAME_LENGTH = 256;

    private final String family;
    private final int schemaVersion;
    private final Map<String, String> coordinates;

    public SourcePosition(String family, int schemaVersion, Map<String, String> coordinates) {
        this.family = SourceMetricsChecks.name("family", family, MAX_NAME_LENGTH);
        if (schemaVersion < 1) {
            throw new IllegalArgumentException("schemaVersion must be positive");
        }
        this.schemaVersion = schemaVersion;
        Objects.requireNonNull(coordinates, "coordinates must not be null");
        Map<String, String> copy = new LinkedHashMap<>();
        for (Map.Entry<String, String> coordinate : coordinates.entrySet()) {
            if (copy.size() == MAX_COORDINATES) {
                throw new IllegalArgumentException(
                        "a position must not have more than " + MAX_COORDINATES + " coordinates");
            }
            copy.put(
                    SourceMetricsChecks.name(
                            "coordinate key", coordinate.getKey(), MAX_NAME_LENGTH),
                    Objects.requireNonNull(
                            coordinate.getValue(), "coordinate value must not be null"));
        }
        if (copy.isEmpty()) {
            throw new IllegalArgumentException("a position must have at least one coordinate");
        }
        this.coordinates = Collections.unmodifiableMap(copy);
    }

    /** Returns the position family, for example {@code MYSQL_BINLOG}. */
    public String getFamily() {
        return family;
    }

    /** Returns the version of the family's coordinate keys. */
    public int getSchemaVersion() {
        return schemaVersion;
    }

    /** Returns the unmodifiable coordinates, in the order the connector supplied them. */
    public Map<String, String> getCoordinates() {
        return coordinates;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof SourcePosition)) {
            return false;
        }
        SourcePosition that = (SourcePosition) other;
        return schemaVersion == that.schemaVersion
                && family.equals(that.family)
                && coordinates.equals(that.coordinates);
    }

    @Override
    public int hashCode() {
        return Objects.hash(family, schemaVersion, coordinates);
    }

    @Override
    public String toString() {
        return family + "/" + schemaVersion + coordinates;
    }
}
