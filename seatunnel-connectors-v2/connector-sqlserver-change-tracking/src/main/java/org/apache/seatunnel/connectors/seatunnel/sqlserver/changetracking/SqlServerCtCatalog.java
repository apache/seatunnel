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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.sqlserver.SqlServerTypeConverter;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Discovers and verifies tracked table schemas in the connected database only.
 *
 * <p>Group selection uses bound identifiers and patterns. A checkpoint cannot continue with a
 * different table generation, primary key or output shape.
 */
final class SqlServerCtCatalog {
    private static final String GROUP_QUERY =
            "SELECT TOP (?) t.object_id, s.name, t.name, ct.begin_version "
                    + "FROM sys.tables t INNER JOIN sys.schemas s ON s.schema_id=t.schema_id "
                    + "INNER JOIN sys.change_tracking_tables ct ON ct.object_id=t.object_id "
                    + "WHERE s.name = ? AND t.name LIKE ? ORDER BY t.object_id";
    private static final String TABLE_STATE =
            "SELECT ct.begin_version, CHANGE_TRACKING_MIN_VALID_VERSION(ct.object_id) "
                    + "FROM sys.change_tracking_tables ct WHERE ct.object_id=?";
    private static final String TABLE_COLUMNS =
            "SELECT c.column_id, c.name, COALESCE(base.name, typ.name), "
                    + "c.max_length, c.precision, c.scale, c.is_nullable, "
                    + "CASE WHEN pk.column_id IS NULL THEN 0 ELSE pk.key_ordinal END "
                    + "FROM sys.columns c "
                    + "INNER JOIN sys.types typ ON c.user_type_id=typ.user_type_id "
                    + "LEFT JOIN sys.types base ON c.system_type_id=base.user_type_id "
                    + "LEFT JOIN (SELECT k.object_id, k.column_id, k.key_ordinal "
                    + "FROM sys.indexes i INNER JOIN sys.index_columns k "
                    + "ON i.object_id=k.object_id AND i.index_id=k.index_id "
                    + "WHERE i.is_primary_key=1 AND k.key_ordinal>0) pk "
                    + "ON c.object_id=pk.object_id AND c.column_id=pk.column_id "
                    + "WHERE c.object_id=? ORDER BY c.column_id";

    private SqlServerCtCatalog() {}

    /**
     * Discovers only the configured groups and captures their immutable initial baselines.
     *
     * <p>An absolute or future-only starting version is derived inside the catalog snapshot.
     */
    static Metadata discover(SqlServerCtConfig config, SqlServerCtDatabase db) throws SQLException {
        db.begin();
        String actualDatabase = readDatabase(db);
        Map<Integer, Candidate> candidates = new LinkedHashMap<>();
        for (SqlServerCtTableGroup group : config.groups) {
            collectGroup(db, group, candidates);
        }
        if (candidates.isEmpty()) {
            throw SqlServerCtDatabase.failure("no enabled tables matched table_groups");
        }

        List<Candidate> ordered = new ArrayList<>(candidates.values());
        if (config.alphabetical) {
            ordered.sort(
                    Comparator.comparing((Candidate table) -> table.schema)
                            .thenComparing(table -> table.name));
        }
        List<Columns> shapes = new ArrayList<>();
        for (Candidate candidate : ordered) {
            minimum(db, candidate.objectId, candidate.begin, candidate.label());
            shapes.add(columns(db, candidate.objectId, config.includeCurrent, candidate.label()));
        }
        long upper = db.version();
        List<SqlServerCtTable> tables = new ArrayList<>();
        Set<String> tableIds = new HashSet<>();
        for (int index = 0; index < ordered.size(); index++) {
            Candidate candidate = ordered.get(index);
            Columns shape = shapes.get(index);
            long baseline = candidate.initial < 0 ? upper : candidate.initial;
            SqlServerCtTable table =
                    new SqlServerCtTable(
                            actualDatabase,
                            candidate.schema,
                            candidate.name,
                            candidate.objectId,
                            candidate.begin,
                            baseline,
                            shape.primaryKey,
                            shape.output,
                            shape.signature,
                            config.includeCurrent);
            if (!tableIds.add(table.tableId())) {
                throw SqlServerCtDatabase.failure(
                        "two tracked tables share the same SeaTunnel table ID");
            }
            tables.add(table);
        }
        db.complete();

        List<String> identity = new ArrayList<>();
        identity.add(config.host.toLowerCase(Locale.ROOT));
        identity.add(Integer.toString(config.port));
        identity.add(actualDatabase);
        identity.add(config.generation);
        identity.add(Boolean.toString(config.includeCurrent));
        identity.add(Boolean.toString(config.scanOnce));
        for (int index = 0; index < tables.size(); index++) {
            SqlServerCtTable table = tables.get(index);
            Candidate candidate = ordered.get(index);
            identity.add(table.qualified);
            identity.add(Integer.toString(table.objectId));
            identity.add(Long.toString(table.beginVersion));
            identity.add(Long.toString(candidate.initial));
            identity.add(table.columnFingerprint);
        }
        return new Metadata(List.copyOf(tables), fingerprint(identity));
    }

    private static String readDatabase(SqlServerCtDatabase db) throws SQLException {
        try (PreparedStatement statement =
                        db.statement(
                                "SELECT name, snapshot_isolation_state FROM sys.databases WHERE database_id=DB_ID()");
                ResultSet row = statement.executeQuery()) {
            if (!row.next() || row.getInt(2) != 1) {
                throw SqlServerCtDatabase.failure(
                        "require ALLOW_SNAPSHOT_ISOLATION ON in the source database");
            }
            return row.getString(1);
        }
    }

    private static void collectGroup(
            SqlServerCtDatabase db, SqlServerCtTableGroup group, Map<Integer, Candidate> candidates)
            throws SQLException {
        try (PreparedStatement statement = db.statement(GROUP_QUERY)) {
            statement.setInt(1, SqlServerCtConfig.MAX_CANDIDATES + 1);
            statement.setNString(2, group.schema);
            statement.setNString(3, group.tablePattern);
            try (ResultSet rows = statement.executeQuery()) {
                int count = 0;
                int matched = 0;
                while (rows.next()) {
                    db.check();
                    if (++count > SqlServerCtConfig.MAX_CANDIDATES) {
                        throw SqlServerCtDatabase.failure(
                                "table group exceeds the catalog candidate limit");
                    }
                    String schema = rows.getString(2);
                    String name = rows.getString(3);
                    if (group.excludes(name)) {
                        continue;
                    }
                    matched++;
                    Candidate table =
                            new Candidate(
                                    schema,
                                    name,
                                    rows.getInt(1),
                                    rows.getLong(4),
                                    group.initialVersion);
                    Candidate existing = candidates.putIfAbsent(table.objectId, table);
                    if (existing != null && existing.initial != table.initial) {
                        throw SqlServerCtDatabase.failure(
                                "overlapping groups supplied conflicting initial_version values");
                    }
                    if (candidates.size() > SqlServerCtConfig.MAX_TABLES) {
                        throw SqlServerCtDatabase.failure(
                                "table_groups selects more than 128 tracked tables");
                    }
                }
                if (matched == 0) {
                    throw SqlServerCtDatabase.failure("no enabled tables matched a table group");
                }
            }
        }
    }

    /**
     * Checks that the table still belongs to the planned tracking generation before using its
     * retention floor. A version from an earlier generation cannot establish continuity.
     */
    static long minimum(SqlServerCtDatabase db, int objectId, long begin, String table)
            throws SQLException {
        try (PreparedStatement statement = db.statement(TABLE_STATE)) {
            statement.setInt(1, objectId);
            try (ResultSet row = statement.executeQuery()) {
                if (!row.next() || row.getLong(1) != begin) {
                    throw SqlServerCtDatabase.failure("tracking generation changed for " + table);
                }
                long minimum = row.getLong(2);
                if (row.wasNull() || minimum < 0) {
                    throw SqlServerCtDatabase.failure(
                            "cannot read minimum valid version for "
                                    + table
                                    + "; check Change Tracking and permissions");
                }
                return minimum;
            }
        }
    }

    static void validateRange(String table, long baseline, long minimum, long upper)
            throws SQLException {
        if (baseline < minimum) {
            throw SqlServerCtDatabase.failure(
                    "version for "
                            + table
                            + " is below the minimum valid "
                            + "Change Tracking version; reinitialize synchronization");
        }
        if (baseline > upper) {
            throw SqlServerCtDatabase.failure(
                    "version for "
                            + table
                            + " exceeds the database's current "
                            + "Change Tracking version; check database restore or initial_version");
        }
    }

    /**
     * Reconstructs the selected output and primary key signature for comparison at each snapshot.
     * Tracking-only reads depend on the key and omit other columns from this signature.
     */
    static Columns columns(
            SqlServerCtDatabase db, int objectId, boolean includeCurrent, String label)
            throws SQLException {
        try (PreparedStatement statement = db.statement(TABLE_COLUMNS)) {
            statement.setInt(1, objectId);
            try (ResultSet rows = statement.executeQuery()) {
                List<Column> output = new ArrayList<>();
                List<String> signature = new ArrayList<>();
                String primary = null;
                int count = 0;
                while (rows.next()) {
                    db.check();
                    if (++count > 1024) {
                        throw SqlServerCtDatabase.failure("too many columns for " + label);
                    }
                    String name = rows.getString(2);
                    boolean pk = rows.getInt(8) > 0;
                    if (pk && primary != null) {
                        throw SqlServerCtDatabase.failure(
                                "require a single numeric primary key for " + label);
                    }
                    if (!includeCurrent && !pk) {
                        continue;
                    }
                    boolean nullable = !pk;
                    String type = rows.getString(3);
                    int bytes = rows.getInt(4);
                    int precision = rows.getInt(5);
                    int scale = rows.getInt(6);
                    if (SqlServerCtTable.CT_FIELDS.contains(name.toUpperCase(Locale.ROOT))) {
                        throw SqlServerCtDatabase.failure(
                                "column collides with Change Tracking metadata in " + label);
                    }
                    Column column;
                    try {
                        long length = bytes == -1 ? Integer.MAX_VALUE : bytes;
                        if (bytes > 0
                                && ("nvarchar".equalsIgnoreCase(type)
                                        || "nchar".equalsIgnoreCase(type))) {
                            length = bytes / 2L;
                        }
                        column =
                                SqlServerTypeConverter.INSTANCE.convert(
                                        BasicTypeDefine.builder()
                                                .name(name)
                                                .columnType(type)
                                                .dataType(type)
                                                .length(length)
                                                .precision((long) precision)
                                                .scale(scale)
                                                .nullable(nullable)
                                                .build());
                    } catch (RuntimeException ignored) {
                        throw SqlServerCtDatabase.failure("unsupported column type in " + label);
                    }
                    if (pk) {
                        primary = name;
                        if (!SqlServerCtTable.NUMERIC_KEYS.contains(
                                column.getDataType().getSqlType())) {
                            throw SqlServerCtDatabase.failure(
                                    "require a single numeric primary key for " + label);
                        }
                    }
                    signature.add(Integer.toString(rows.getInt(1)));
                    signature.add(name);
                    signature.add(type);
                    signature.add(Integer.toString(bytes));
                    signature.add(Integer.toString(precision));
                    signature.add(Integer.toString(scale));
                    signature.add(Boolean.toString(rows.getBoolean(7)));
                    signature.add(Boolean.toString(pk));
                    output.add(column);
                }
                if (primary == null) {
                    throw SqlServerCtDatabase.failure(
                            "require a visible single numeric primary key for " + label);
                }
                return new Columns(primary, output, fingerprint(signature));
            }
        }
    }

    private static String fingerprint(List<String> values) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String value : values) {
                byte[] data = value.getBytes(StandardCharsets.UTF_8);
                for (int shift = 24; shift >= 0; shift -= 8) {
                    digest.update((byte) (data.length >>> shift));
                }
                digest.update(data);
            }
            StringBuilder result = new StringBuilder(64);
            for (byte value : digest.digest()) {
                result.append(Character.forDigit((value >>> 4) & 15, 16))
                        .append(Character.forDigit(value & 15, 16));
            }
            return result.toString();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    /**
     * Freezes the ordered tables and checkpoint scope discovered before creating readers.
     *
     * <p>Only schema shapes and context are retained from the planning session.
     */
    static final class Metadata {
        final List<SqlServerCtTable> tables;
        final String scope;

        Metadata(List<SqlServerCtTable> tables, String scope) {
            this.tables = tables;
            this.scope = scope;
        }
    }

    /**
     * Holds selected columns and their native catalog signature for revalidation.
     *
     * <p>The serialized scope can compare column identity without reading any data values.
     */
    static final class Columns {
        final String primaryKey;
        final List<Column> output;
        final String signature;

        Columns(String primaryKey, List<Column> output, String signature) {
            this.primaryKey = primaryKey;
            this.output = output;
            this.signature = signature;
        }
    }

    /**
     * Identifies one tracked table candidate and its explicit or future-only starting mode.
     *
     * <p>The catalog deduplicates by object ID before selecting physical columns.
     */
    private static final class Candidate {
        final String schema;
        final String name;
        final int objectId;
        final long begin;
        final long initial;

        Candidate(String schema, String name, int objectId, long begin, long initial) {
            this.schema = schema;
            this.name = name;
            this.objectId = objectId;
            this.begin = begin;
            this.initial = initial;
        }

        String label() {
            return SqlServerCtTable.quote(schema) + "." + SqlServerCtTable.quote(name);
        }
    }
}
