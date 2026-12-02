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
package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Validates an exact table selection, snapshot and change-feed mode.
 *
 * <p>The resulting scope is compared before restoring a cursor for a different deployment or
 * selection.
 */
final class ConvexSourceOptions implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final int MAX_SELECTION = 512;

    static final Option<Mode> MODE =
            Options.key("read_mode")
                    .enumType(Mode.class)
                    .defaultValue(Mode.SNAPSHOT)
                    .withDescription("SNAPSHOT, SNAPSHOT_AND_DELTAS or STREAMING.");
    static final Option<List<String>> COMPONENTS =
            Options.key("component_paths")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "Optional component paths. The empty string selects the root component.");
    static final Option<List<String>> TABLE_NAMES =
            Options.key("table_names")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription("Optional table-name filter within the selected components.");
    static final Option<Long> START =
            Options.key("start_cursor")
                    .longType()
                    .noDefaultValue()
                    .withDescription("Optional exclusive provider delta timestamp in nanoseconds.");
    static final Option<Integer> MAX_PAGES =
            Options.key("max_pages")
                    .intType()
                    .defaultValue(4096)
                    .withDescription("Maximum pages per snapshot or change catch-up.");
    static final Option<Integer> POLL =
            Options.key("poll_interval_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Delay after reaching the current end in STREAMING mode.");

    final ConvexConnection connection;
    final Mode mode;
    final List<String> components;
    final List<String> tables;
    final Long startCursor;
    final int maxPages;
    final int polling;
    final String scope;

    ConvexSourceOptions(ReadonlyConfig input) {
        connection = new ConvexConnection(input);
        mode = input.get(MODE);
        components = list(input.get(COMPONENTS), ConvexSourceOptions::component, COMPONENTS.key());
        tables = list(input.get(TABLE_NAMES), ConvexConnection::identifier, TABLE_NAMES.key());
        startCursor = input.get(START);
        if (startCursor != null && (mode == Mode.SNAPSHOT || startCursor < 0L)) {
            throw ConvexConnection.invalid(
                    START.key(), "expected a nonnegative cursor in a delta mode");
        }
        maxPages = ConvexConnection.range(input, MAX_PAGES, 1, 20000);
        polling = ConvexConnection.range(input, POLL, 100, 300000);
        scope =
                ConvexConnection.digest(
                        String.join(
                                "\n",
                                "convex-source-v1",
                                connection.scope,
                                mode.name(),
                                components.toString(),
                                tables.toString(),
                                Objects.toString(startCursor, ""),
                                Integer.toString(maxPages)));
    }

    static OptionRule rules() {
        return ConvexConnection.rules()
                .optional(MODE, COMPONENTS, TABLE_NAMES, START, MAX_PAGES, POLL)
                .build();
    }

    static boolean component(String path) {
        return path != null
                && path.length() <= 512
                && (path.isEmpty()
                        || Arrays.stream(path.split("/", -1))
                                .allMatch(ConvexConnection::identifier));
    }

    private static List<String> list(List<String> values, Predicate<String> valid, String key) {
        if (values == null || values.size() > MAX_SELECTION) {
            throw ConvexConnection.invalid(key, "invalid or oversized selection");
        }
        Set<String> unique = new HashSet<>();
        for (String value : values) {
            if (!valid.test(value) || !unique.add(value)) {
                throw ConvexConnection.invalid(key, "expected distinct valid Convex names");
            }
        }
        return unique.stream().sorted().collect(Collectors.toUnmodifiableList());
    }

    /**
     * Controls whether the source stops after the snapshot, after existing deltas, or follows
     * changes.
     *
     * <p>For a saved exclusive cursor the two delta modes can start without bootstrapping.
     */
    enum Mode {
        SNAPSHOT,
        SNAPSHOT_AND_DELTAS,
        STREAMING
    }
}
