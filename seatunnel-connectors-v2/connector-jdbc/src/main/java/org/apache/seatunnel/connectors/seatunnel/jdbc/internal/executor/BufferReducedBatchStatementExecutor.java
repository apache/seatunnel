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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor;

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Triple;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;

import lombok.NonNull;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

public class BufferReducedBatchStatementExecutor
        implements JdbcBatchStatementExecutor<SeaTunnelRow> {
    @NonNull private final JdbcBatchStatementExecutor<SeaTunnelRow> upsertExecutor;
    @NonNull private final JdbcBatchStatementExecutor<SeaTunnelRow> deleteExecutor;
    @NonNull private final Function<SeaTunnelRow, SeaTunnelRow> keyExtractor;
    @NonNull private final Function<SeaTunnelRow, SeaTunnelRow> valueTransform;
    private final boolean keyOrdered;

    /**
     * Buffered rows by key, so that only the last change of a key is written. The value holds the
     * change flag, the key row and the value row. A key with a NULL field is buffered under a
     * unique identity instead, see {@link #bufferKey(SeaTunnelRow)}.
     */
    @NonNull private final LinkedHashMap<Object, Triple<Boolean, SeaTunnelRow, SeaTunnelRow>> buffer =
            new LinkedHashMap<>();

    // Whether each buffered key existed before this batch, judged from its first change. Only the
    // last change per key is kept, so an INSERT followed by an UPDATE must still be written as an
    // INSERT, and a DELETE followed by an INSERT as an UPDATE.
    @NonNull private final Map<Object, Boolean> existedBeforeBatch = new HashMap<>();

    private boolean flushFailed;
    /** Connection used to lazily prepare DELETE in the current statement lifecycle. */
    private Connection connection;
    /**
     * Whether DELETE was prepared for the current connection. Reset on prepareStatements and gate
     * cleanup so a reconnect never accesses a DELETE statement retained from an old connection.
     */
    private boolean deletePrepared;

    public BufferReducedBatchStatementExecutor(
            @NonNull JdbcBatchStatementExecutor<SeaTunnelRow> upsertExecutor,
            @NonNull JdbcBatchStatementExecutor<SeaTunnelRow> deleteExecutor,
            @NonNull Function<SeaTunnelRow, SeaTunnelRow> keyExtractor,
            @NonNull Function<SeaTunnelRow, SeaTunnelRow> valueTransform) {
        this(upsertExecutor, deleteExecutor, keyExtractor, valueTransform, false);
    }

    public BufferReducedBatchStatementExecutor(
            @NonNull JdbcBatchStatementExecutor<SeaTunnelRow> upsertExecutor,
            @NonNull JdbcBatchStatementExecutor<SeaTunnelRow> deleteExecutor,
            @NonNull Function<SeaTunnelRow, SeaTunnelRow> keyExtractor,
            @NonNull Function<SeaTunnelRow, SeaTunnelRow> valueTransform,
            boolean keyOrdered) {
        this.upsertExecutor = upsertExecutor;
        this.deleteExecutor = deleteExecutor;
        this.keyExtractor = keyExtractor;
        this.valueTransform = valueTransform;
        this.keyOrdered = keyOrdered;
    }

    @Override
    public void prepareStatements(Connection connection) throws SQLException {
        this.connection = connection;
        deletePrepared = false;
        upsertExecutor.prepareStatements(connection);
    }

    @Override
    public void addToBatch(SeaTunnelRow record) throws SQLException {
        if (RowKind.UPDATE_BEFORE.equals(record.getRowKind())) {
            // do nothing
            return;
        }

        SeaTunnelRow key = keyExtractor.apply(record);
        Object bufferKey = bufferKey(key);
        existedBeforeBatch.putIfAbsent(bufferKey, !RowKind.INSERT.equals(record.getRowKind()));
        boolean changeFlag = changeFlag(record.getRowKind());
        SeaTunnelRow value = valueTransform.apply(record);
        buffer.put(bufferKey, Triple.of(changeFlag, key, value));
    }

    /**
     * Returns the key a row is buffered under. In SQL a NULL key value never equals another value,
     * so the database treats rows with a NULL key field (possible for a key taken from a nullable
     * unique key) as different rows, and an upsert or delete by that key never matches them. Such
     * rows get a unique identity so that they are not merged into one row within a batch.
     */
    private static Object bufferKey(SeaTunnelRow key) {
        for (Object field : key.getFields()) {
            if (field == null) {
                return new Object();
            }
        }
        return key;
    }

    @Override
    public void executeBatch() throws SQLException {
        flushFailed = false;
        try {
            // A denied DELETE must surface before an auto-commit upsert can persist a prefix.
            if (!deletePrepared && buffer.values().stream().anyMatch(row -> !row.getLeft())) {
                deleteExecutor.prepareStatements(connection);
                deletePrepared = true;
            }
            Boolean preChangeFlag = null;
            Collection<Map.Entry<Object, Triple<Boolean, SeaTunnelRow, SeaTunnelRow>>> entries =
                    buffer.entrySet();
            if (keyOrdered && buffer.size() > 1) {
                List<Map.Entry<Object, Triple<Boolean, SeaTunnelRow, SeaTunnelRow>>> sorted =
                        new ArrayList<>(buffer.entrySet());
                sorted.sort(
                        (left, right) ->
                                compareKeys(
                                        left.getValue().getMiddle(), right.getValue().getMiddle()));
                entries = sorted;
            }
            for (Map.Entry<Object, Triple<Boolean, SeaTunnelRow, SeaTunnelRow>> entry : entries) {
                Triple<Boolean, SeaTunnelRow, SeaTunnelRow> bufferedRow = entry.getValue();
                Boolean currentChangeFlag = bufferedRow.getLeft();
                if (currentChangeFlag) {
                    if (preChangeFlag != null && !preChangeFlag) {
                        deleteExecutor.executeBatch();
                    }
                    SeaTunnelRow value = bufferedRow.getRight().copy();
                    value.setRowKind(
                            existedBeforeBatch.getOrDefault(entry.getKey(), true)
                                    ? RowKind.UPDATE_AFTER
                                    : RowKind.INSERT);
                    upsertExecutor.addToBatch(value);
                } else {
                    if (preChangeFlag != null && preChangeFlag) {
                        upsertExecutor.executeBatch();
                    }
                    deleteExecutor.addToBatch(bufferedRow.getMiddle());
                }
                preChangeFlag = currentChangeFlag;
            }

            if (preChangeFlag != null) {
                if (preChangeFlag) {
                    upsertExecutor.executeBatch();
                } else {
                    deleteExecutor.executeBatch();
                }
            }
            buffer.clear();
            existedBeforeBatch.clear();
            flushFailed = false;
        } catch (SQLException e) {
            flushFailed = true;
            throw e;
        }
    }

    /**
     * Compares primary-key rows using a deterministic lexicographic order. The type name is part of
     * the comparison when two fields have different Java types, which keeps the comparator
     * transitive even when malformed input mixes numeric and textual values.
     */
    static int compareKeys(SeaTunnelRow left, SeaTunnelRow right) {
        int arity = Math.min(left.getArity(), right.getArity());
        for (int i = 0; i < arity; i++) {
            Object a = left.getField(i);
            Object b = right.getField(i);
            int comparison = compareFields(a, b);
            if (comparison != 0) {
                return comparison;
            }
        }
        return Integer.compare(left.getArity(), right.getArity());
    }

    private static int compareFields(Object left, Object right) {
        if (left == right) {
            return 0;
        }
        if (left == null) {
            return 1;
        }
        if (right == null) {
            return -1;
        }
        if (left instanceof byte[] && right instanceof byte[]) {
            return compareBytes((byte[]) left, (byte[]) right);
        }

        int typeComparison = left.getClass().getName().compareTo(right.getClass().getName());
        if (typeComparison != 0) {
            return typeComparison;
        }
        if (left instanceof Comparable) {
            @SuppressWarnings("unchecked")
            Comparable<Object> comparable = (Comparable<Object>) left;
            int valueComparison = comparable.compareTo(right);
            if (valueComparison != 0) {
                return valueComparison;
            }
        }
        return 0;
    }

    private static int compareBytes(byte[] left, byte[] right) {
        int length = Math.min(left.length, right.length);
        for (int i = 0; i < length; i++) {
            int comparison = Integer.compare(left[i] & 0xFF, right[i] & 0xFF);
            if (comparison != 0) {
                return comparison;
            }
        }
        return Integer.compare(left.length, right.length);
    }

    @Override
    public void closeStatements() throws SQLException {
        try {
            if (!buffer.isEmpty() && !flushFailed) {
                executeBatch();
            } else if (flushFailed) {
                // A child executor may still contain a partially submitted JDBC batch. Never let
                // its close method execute that batch after the transaction has failed.
                resetForTransactionConflictRetry();
            }
        } finally {
            upsertExecutor.closeStatements();
            if (deletePrepared) {
                deleteExecutor.closeStatements();
            }
        }
    }

    @Override
    public void clearBatch() throws SQLException {
        buffer.clear();
        existedBeforeBatch.clear();
        resetForTransactionConflictRetry();
    }

    @Override
    public boolean supportsTransactionConflictRetry() {
        return true;
    }

    @Override
    public void resetForTransactionConflictRetry() throws SQLException {
        upsertExecutor.clearBatch();
        if (deletePrepared) {
            deleteExecutor.clearBatch();
        }
    }

    private boolean changeFlag(RowKind rowKind) {
        switch (rowKind) {
            case INSERT:
            case UPDATE_AFTER:
                return true;
            case DELETE:
            case UPDATE_BEFORE:
                return false;
            default:
                throw new JdbcConnectorException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        "Unsupported rowKind: " + rowKind);
        }
    }
}
