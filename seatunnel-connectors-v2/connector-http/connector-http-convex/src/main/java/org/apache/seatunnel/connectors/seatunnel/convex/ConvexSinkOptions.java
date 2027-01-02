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
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;

/**
 * Defines one root-table writer and fences checkpoint reuse to its original mutation scope.
 *
 * <p>Validation fixes the target, key fields and bounded request budgets.
 */
final class ConvexSinkOptions implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String EVENT_ID = "seatunnelEventId";
    static final String GENERATION = "fivetran";
    static final String SYNCED = GENERATION + ".synced";
    static final int MAX_BATCH_BYTES = 4 * 1024 * 1024;

    /**
     * Native append, primary-key reconciliation or generation-scoped replacement.
     *
     * <p>Each mode has its own supported row kinds and replay behavior.
     */
    enum Mode {
        APPEND,
        APPEND_DEDUP,
        OVERWRITE
    }

    static final Option<String> TABLE =
            Options.key("table_name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Root-component table to write.");
    static final Option<Mode> WRITE_MODE =
            Options.key("write_mode")
                    .enumType(Mode.class)
                    .defaultValue(Mode.APPEND)
                    .withDescription(
                            "Append, reconcile by key, or overwrite an exclusive table generation.");
    static final Option<List<String>> KEYS =
            Options.key("primary_keys")
                    .listType(String.class)
                    .defaultValue(List.of())
                    .withDescription("Ordered dotted primary-key paths for APPEND_DEDUP.");
    static final Option<String> APPEND_ID =
            Options.key("append_event_id_field")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional stable unique event key path for APPEND or OVERWRITE.");
    static final Option<Long> EPOCH =
            Options.key("overwrite_epoch_millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Exclusive generation boundary as UTC epoch milliseconds for OVERWRITE.");
    static final Option<Boolean> MANAGE_INDEXES =
            Options.key("manage_indexes")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Create missing native indexes without changing incompatible indexes.");
    static final Option<Integer> BATCH =
            Options.key("batch_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Maximum number of records per native mutation request.");
    static final Option<Integer> SETUP_TIMEOUT =
            Options.key("setup_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Deadline for index readiness and overwrite setup, in milliseconds.");
    static final Option<Integer> VALIDATION_PAGES =
            Options.key("overwrite_validation_max_pages")
                    .intType()
                    .defaultValue(4096)
                    .withDescription("Maximum snapshot pages checked before an overwrite.");

    final ConvexConnection connection;
    final String table;
    final Mode mode;
    final List<String> keys;
    final String appendId;
    final Long epoch;
    final boolean manageIndexes;
    final int batchSize;
    final int setupTimeout;
    final int validationPages;

    ConvexSinkOptions(ReadonlyConfig config) {
        connection = new ConvexConnection(config);
        table = config.get(TABLE);
        if (!ConvexConnection.identifier(table)) {
            throw ConvexConnection.invalid(TABLE.key(), "expected a root table identifier");
        }
        mode = config.get(WRITE_MODE);
        List<String> provided = config.get(KEYS);
        if (mode == Mode.APPEND_DEDUP) {
            if (provided.isEmpty()
                    || provided.size() > 15
                    || new HashSet<>(provided).size() != provided.size()
                    || provided.stream().anyMatch(key -> !fieldPath(key))) {
                throw ConvexConnection.invalid(
                        KEYS.key(), "expected 1 to 15 distinct dotted field paths");
            }
            keys = List.copyOf(provided);
        } else {
            if (!provided.isEmpty()) {
                throw ConvexConnection.invalid(KEYS.key(), "requires APPEND_DEDUP");
            }
            keys = List.of(EVENT_ID);
        }
        appendId = config.get(APPEND_ID);
        if (appendId != null && (mode == Mode.APPEND_DEDUP || !fieldPath(appendId))) {
            throw ConvexConnection.invalid(
                    APPEND_ID.key(), "expected a dotted field path in APPEND or OVERWRITE");
        }
        epoch = config.get(EPOCH);
        if (mode == Mode.OVERWRITE) {
            if (epoch == null || epoch <= 0L || epoch > 253402300799999L) {
                throw ConvexConnection.invalid(
                        EPOCH.key(), "expected a positive epoch in UTC years 1970 to 9999");
            }
        } else if (epoch != null) {
            throw ConvexConnection.invalid(EPOCH.key(), "requires OVERWRITE");
        }
        manageIndexes = config.get(MANAGE_INDEXES);
        batchSize = ConvexConnection.range(config, BATCH, 1, 500);
        setupTimeout = ConvexConnection.range(config, SETUP_TIMEOUT, 100, 900000);
        validationPages = ConvexConnection.range(config, VALIDATION_PAGES, 1, 20000);
    }

    static OptionRule rules() {
        return ConvexConnection.rules()
                .required(TABLE)
                .optional(
                        WRITE_MODE,
                        KEYS,
                        APPEND_ID,
                        EPOCH,
                        MANAGE_INDEXES,
                        BATCH,
                        SETUP_TIMEOUT,
                        VALIDATION_PAGES)
                .build();
    }

    private static boolean fieldPath(String path) {
        if (path == null || path.length() > 512) {
            return false;
        }
        String[] parts = path.split("\\.", -1);
        if (parts.length > 16) {
            return false;
        }
        for (String part : parts) {
            if (!ConvexConnection.identifier(part)) {
                return false;
            }
        }
        return true;
    }

    String checkpointScope(String rowType) {
        StringJoiner parts =
                new StringJoiner("\n")
                        .add(connection.scope)
                        .add(table)
                        .add(mode.name())
                        .add(String.join(",", keys))
                        .add(Objects.toString(appendId, ""))
                        .add(Objects.toString(epoch, ""))
                        .add(rowType);
        return ConvexConnection.digest(parts.toString());
    }
}
