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

package org.apache.seatunnel.connectors.seatunnel.iceberg.catalog;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergCatalogLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCommonOptions;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.types.Types;

import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IcebergTimestampDeleteTest {
    @Test
    void deleteOffsetTimestampWindowPreservesOtherRecords() throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "test");
        config.put(IcebergCommonOptions.CATALOG_PROPS.key(), Collections.emptyMap());
        // Keep real Iceberg commits and Parquet I/O without Hadoop's native filesystem tools.
        try (InMemoryCatalog setup = new InMemoryCatalog();
                MockedConstruction<IcebergCatalogLoader> ignored =
                        Mockito.mockConstruction(
                                IcebergCatalogLoader.class,
                                (loader, context) ->
                                        Mockito.when(loader.loadCatalog()).thenReturn(setup))) {
            setup.initialize("test", Collections.emptyMap());
            setup.createNamespace(Namespace.of("test"));
            IcebergCatalog catalog = new IcebergCatalog("test", ReadonlyConfig.fromMap(config));
            Schema schema =
                    new Schema(
                            Types.NestedField.required(1, "id", Types.IntegerType.get()),
                            Types.NestedField.optional(
                                    2, "event_time", Types.TimestampType.withZone()));
            Table table =
                    setup.createTable(
                            TableIdentifier.of("test", "events"),
                            schema,
                            PartitionSpec.unpartitioned());
            OffsetDateTime boundary = OffsetDateTime.parse("2026-09-12T04:30:00.123456Z");
            appendRecord(table, 1, boundary.minusNanos(1000));
            appendRecord(table, 2, boundary);
            appendRecord(table, 3, boundary.plusNanos(1000));
            appendRecord(table, 4, null);
            catalog.open();
            try {
                TablePath path = TablePath.of("test", "events");
                long snapshotId = table.currentSnapshot().snapshotId();
                assertThrows(
                        DateTimeParseException.class,
                        () ->
                                catalog.executeSql(
                                        path,
                                        "DELETE FROM test.events WHERE event_time >= 'invalid'"));
                table.refresh();
                assertEquals(snapshotId, table.currentSnapshot().snapshotId());
                assertEquals(new HashSet<>(Arrays.asList(1, 2, 3, 4)), readIds(table));
                catalog.executeSql(
                        path,
                        "DELETE FROM test.events WHERE event_time >= '2026-09-12 10:00:00.123456+05:30' AND event_time < '2026-09-11 23:30:00.123457-05:00'");
                table.refresh();
                assertEquals(new HashSet<>(Arrays.asList(1, 3, 4)), readIds(table));
                appendRecords(table, 5, new OffsetDateTime[] {boundary, boundary.plusNanos(1000)});
                long mixedFileSnapshotId = table.currentSnapshot().snapshotId();
                assertThrows(
                        ValidationException.class,
                        () ->
                                catalog.executeSql(
                                        path,
                                        "DELETE FROM test.events WHERE event_time = '2026-09-12 10:00:00.123456+05:30'"));
                table.refresh();
                assertEquals(mixedFileSnapshotId, table.currentSnapshot().snapshotId());
                assertEquals(new HashSet<>(Arrays.asList(1, 3, 4, 5, 6)), readIds(table));
            } finally {
                catalog.close();
            }
        }
    }

    @Test
    void deleteWithLowercasePredicateMatchesUppercaseSchemaColumns() throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "test");
        config.put(IcebergCommonOptions.CATALOG_PROPS.key(), Collections.emptyMap());
        try (InMemoryCatalog setup = new InMemoryCatalog();
                MockedConstruction<IcebergCatalogLoader> ignored =
                        Mockito.mockConstruction(
                                IcebergCatalogLoader.class,
                                (loader, context) ->
                                        Mockito.when(loader.loadCatalog()).thenReturn(setup))) {
            setup.initialize("test", Collections.emptyMap());
            setup.createNamespace(Namespace.of("test"));
            IcebergCatalog catalog = new IcebergCatalog("test", ReadonlyConfig.fromMap(config));
            Schema schema =
                    new Schema(
                            Types.NestedField.required(1, "id", Types.IntegerType.get()),
                            Types.NestedField.optional(2, "TRADEDATE", Types.IntegerType.get()),
                            Types.NestedField.optional(3, "OBJECT_ID", Types.StringType.get()));
            Table table =
                    setup.createTable(
                            TableIdentifier.of("test", "events"),
                            schema,
                            PartitionSpec.unpartitioned());
            appendCaseRecord(table, 1, 20170102, "keep");
            appendCaseRecord(table, 2, 20161231, "keep");
            appendCaseRecord(table, 3, 20170102, "other");
            appendCaseRecord(table, 4, null, "keep");
            catalog.open();
            try {
                catalog.executeSql(
                        TablePath.of("test", "events"),
                        "DELETE FROM test.events WHERE tradedate >= 20170101"
                                + " AND object_id = 'keep'");
                table.refresh();
                assertEquals(new HashSet<>(Arrays.asList(2, 3, 4)), readIds(table));
            } finally {
                catalog.close();
            }
        }
    }

    @Test
    void deleteFromUnqualifiedTargetBindsFullyQualifiedPredicate() throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "test");
        config.put(IcebergCommonOptions.CATALOG_PROPS.key(), Collections.emptyMap());
        try (InMemoryCatalog setup = new InMemoryCatalog();
                MockedConstruction<IcebergCatalogLoader> ignored =
                        Mockito.mockConstruction(
                                IcebergCatalogLoader.class,
                                (loader, context) ->
                                        Mockito.when(loader.loadCatalog()).thenReturn(setup))) {
            setup.initialize("test", Collections.emptyMap());
            setup.createNamespace(Namespace.of("test"));
            IcebergCatalog catalog = new IcebergCatalog("test", ReadonlyConfig.fromMap(config));
            Schema schema =
                    new Schema(
                            Types.NestedField.required(1, "id", Types.IntegerType.get()),
                            Types.NestedField.optional(2, "TRADEDATE", Types.IntegerType.get()),
                            Types.NestedField.optional(3, "OBJECT_ID", Types.StringType.get()));
            Table table =
                    setup.createTable(
                            TableIdentifier.of("test", "object_id"),
                            schema,
                            PartitionSpec.unpartitioned());
            appendCaseRecord(table, 1, 20170102, "a");
            appendCaseRecord(table, 2, 20170115, "b");
            appendCaseRecord(table, 3, 20170131, "c");
            appendCaseRecord(table, 4, 20161231, "d");
            appendCaseRecord(table, 5, 20170201, "e");
            catalog.open();
            try {
                // The DELETE target is written unqualified, but it resolves to
                // test.object_id; the fully qualified predicate (in either
                // column casing) must bind against that resolved path even
                // though the table name matches the OBJECT_ID column.
                catalog.executeSql(
                        TablePath.of("test", "object_id"),
                        "DELETE FROM object_id WHERE test.object_id.TRADEDATE >= 20170101"
                                + " AND test.object_id.tradedate < 20170201");
                table.refresh();
                assertEquals(new HashSet<>(Arrays.asList(4, 5)), readIds(table));
            } finally {
                catalog.close();
            }
        }
    }

    @Test
    void deleteWithAliasMatchingScalarColumnBindsPredicate() throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "test");
        config.put(IcebergCommonOptions.CATALOG_PROPS.key(), Collections.emptyMap());
        try (InMemoryCatalog setup = new InMemoryCatalog();
                MockedConstruction<IcebergCatalogLoader> ignored =
                        Mockito.mockConstruction(
                                IcebergCatalogLoader.class,
                                (loader, context) ->
                                        Mockito.when(loader.loadCatalog()).thenReturn(setup))) {
            setup.initialize("test", Collections.emptyMap());
            setup.createNamespace(Namespace.of("test"));
            IcebergCatalog catalog = new IcebergCatalog("test", ReadonlyConfig.fromMap(config));
            Schema schema =
                    new Schema(
                            Types.NestedField.required(1, "id", Types.IntegerType.get()),
                            Types.NestedField.optional(2, "TRADEDATE", Types.IntegerType.get()),
                            Types.NestedField.optional(3, "OBJECT_ID", Types.StringType.get()));
            Table table =
                    setup.createTable(
                            TableIdentifier.of("test", "events"),
                            schema,
                            PartitionSpec.unpartitioned());
            appendCaseRecord(table, 1, 20170102, "a");
            appendCaseRecord(table, 2, 20170115, "b");
            appendCaseRecord(table, 3, 20170131, "c");
            appendCaseRecord(table, 4, 20161231, "d");
            appendCaseRecord(table, 5, 20170201, "e");
            catalog.open();
            try {
                // The explicit alias object_id matches the scalar OBJECT_ID
                // column; it must still bind as the table qualifier, in
                // either column casing, not as a nested reference.
                catalog.executeSql(
                        TablePath.of("test", "events"),
                        "DELETE FROM test.events AS object_id"
                                + " WHERE object_id.TRADEDATE >= 20170101"
                                + " AND object_id.tradedate <= 20170131");
                table.refresh();
                assertEquals(new HashSet<>(Arrays.asList(4, 5)), readIds(table));
            } finally {
                catalog.close();
            }
        }
    }

    @Test
    void deleteWithUnresolvedNestedReferenceFailsBeforeCommit() throws Exception {
        for (boolean caseSensitive : new boolean[] {false, true}) {
            assertUnresolvedDeleteFailsBeforeCommit(caseSensitive);
        }
    }

    private void assertUnresolvedDeleteFailsBeforeCommit(boolean caseSensitive) throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "test");
        config.put(IcebergCommonOptions.CATALOG_PROPS.key(), Collections.emptyMap());
        config.put(IcebergCommonOptions.KEY_CASE_SENSITIVE.key(), caseSensitive);
        try (InMemoryCatalog setup = new InMemoryCatalog();
                MockedConstruction<IcebergCatalogLoader> ignored =
                        Mockito.mockConstruction(
                                IcebergCatalogLoader.class,
                                (loader, context) ->
                                        Mockito.when(loader.loadCatalog()).thenReturn(setup))) {
            setup.initialize("test", Collections.emptyMap());
            setup.createNamespace(Namespace.of("test"));
            IcebergCatalog catalog = new IcebergCatalog("test", ReadonlyConfig.fromMap(config));
            Schema schema =
                    new Schema(
                            Types.NestedField.required(1, "id", Types.IntegerType.get()),
                            Types.NestedField.optional(2, "name", Types.StringType.get()),
                            Types.NestedField.optional(
                                    3,
                                    "info",
                                    Types.StructType.of(
                                            Types.NestedField.optional(
                                                    4, "other", Types.StringType.get()))));
            Table table =
                    setup.createTable(
                            TableIdentifier.of("test", "events"),
                            schema,
                            PartitionSpec.unpartitioned());
            // Row 1 would match a degraded top-level `name IS NULL` predicate.
            appendNestedRecord(table, 1, null, "a");
            appendNestedRecord(table, 2, "keep", null);
            catalog.open();
            try {
                TablePath path = TablePath.of("test", "events");
                long snapshotId = table.currentSnapshot().snapshotId();
                for (String column : new String[] {"info.name", "INFO.name"}) {
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    catalog.executeSql(
                                            path,
                                            "DELETE FROM test.events WHERE "
                                                    + column
                                                    + " IS NULL"));
                    table.refresh();
                    assertEquals(snapshotId, table.currentSnapshot().snapshotId());
                    assertEquals(new HashSet<>(Arrays.asList(1, 2)), readIds(table));
                }
            } finally {
                catalog.close();
            }
        }
    }

    private void appendNestedRecord(Table table, int id, String name, String other)
            throws Exception {
        DataWriter<Record> writer =
                new GenericAppenderFactory(table.schema(), table.spec())
                        .newDataWriter(
                                EncryptedFiles.plainAsEncryptedOutput(
                                        table.io()
                                                .newOutputFile(
                                                        table.location()
                                                                + "/data/nested-"
                                                                + id
                                                                + ".parquet")),
                                FileFormat.PARQUET,
                                null);
        try (DataWriter<Record> closeable = writer) {
            GenericRecord info =
                    GenericRecord.create(table.schema().findField("info").type().asStructType());
            info.setField("other", other);
            GenericRecord record = GenericRecord.create(table.schema());
            record.setField("id", id);
            record.setField("name", name);
            record.setField("info", info);
            closeable.write(record);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private void appendCaseRecord(Table table, int id, Integer tradedate, String objectId)
            throws Exception {
        DataWriter<Record> writer =
                new GenericAppenderFactory(table.schema(), table.spec())
                        .newDataWriter(
                                EncryptedFiles.plainAsEncryptedOutput(
                                        table.io()
                                                .newOutputFile(
                                                        table.location()
                                                                + "/data/case-"
                                                                + id
                                                                + ".parquet")),
                                FileFormat.PARQUET,
                                null);
        try (DataWriter<Record> closeable = writer) {
            GenericRecord record = GenericRecord.create(table.schema());
            record.setField("id", id);
            record.setField("TRADEDATE", tradedate);
            record.setField("OBJECT_ID", objectId);
            closeable.write(record);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private void appendRecord(Table table, int id, OffsetDateTime timestamp) throws Exception {
        appendRecords(table, id, new OffsetDateTime[] {timestamp});
    }

    private void appendRecords(Table table, int id, OffsetDateTime[] timestamps) throws Exception {
        DataWriter<Record> writer =
                new GenericAppenderFactory(table.schema(), table.spec())
                        .newDataWriter(
                                EncryptedFiles.plainAsEncryptedOutput(
                                        table.io()
                                                .newOutputFile(
                                                        table.location()
                                                                + "/data/"
                                                                + id
                                                                + ".parquet")),
                                FileFormat.PARQUET,
                                null);
        try (DataWriter<Record> closeable = writer) {
            for (OffsetDateTime timestamp : timestamps) {
                GenericRecord record = GenericRecord.create(table.schema());
                record.setField("id", id++);
                record.setField("event_time", timestamp);
                closeable.write(record);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private Set<Integer> readIds(Table table) throws Exception {
        Set<Integer> ids = new HashSet<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
            for (Record record : records) {
                ids.add((Integer) record.getField("id"));
            }
        }
        return ids;
    }
}
