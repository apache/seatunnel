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

package mongodb;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.exception.MongodbConnectorException;
import org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.sender.MongoDBConnectorDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.utils.MongodbRecordUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.hdfs.HdfsStorage;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.COLL_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.DB_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.DOCUMENT_KEY;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.FULL_DOCUMENT;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.ID_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.NS_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.OPERATION_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.OPERATION_TYPE_INSERT;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.SNAPSHOT_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.SNAPSHOT_TRUE;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.SOURCE_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.config.MongodbSourceConstants.TS_MS_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mongodb.utils.MongodbUtils.getCurrentClusterTime;
import static org.testcontainers.shaded.org.awaitility.Awaitility.await;
import static org.testcontainers.shaded.org.awaitility.Awaitility.with;
import static org.testcontainers.shaded.org.awaitility.Durations.TWO_SECONDS;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK},
        disabledReason = "Currently SPARK do not support cdc")
public class MongodbCDCIT extends TestSuiteBase implements TestResource {

    // ----------------------------------------------------------------------------
    // mongodb
    protected static final String MONGODB_DATABASE = "inventory";

    protected static final String MONGODB_COLLECTION_1 = "products";
    protected static final String MONGODB_COLLECTION_2 = "orders";
    protected MongoDBContainer mongodbContainer;

    protected MongoClient client;

    // ----------------------------------------------------------------------------
    // mysql
    private static final String MYSQL_HOST = "mysql_e2e";

    private static final String MYSQL_USER_NAME = "st_user";

    private static final String MYSQL_USER_PASSWORD = "seatunnel";

    private static final String MYSQL_DATABASE = "mongodb_cdc";

    private static final String DEFAULT_CHECKPOINT_PATH = "/tmp/seatunnel/checkpoint_snapshot";

    private static final String SNAPSHOT_READ_FAIL_POINT = "waitInFindBeforeMakingBatch";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer();

    // mysql sink table query sql
    private static final String SINK_SQL_PRODUCTS = "select name,description,weight from products";

    private static final String SINK_SQL_ORDERS =
            "select order_number,order_date,quantity,product_id from orders order by order_number asc";

    private final UniqueDatabase inventoryDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, MYSQL_DATABASE);

    private static MySqlContainer createMySqlContainer() {
        MySqlContainer mySqlContainer = new MySqlContainer(MySqlVersion.V8_0);
        mySqlContainer.withNetwork(NETWORK);
        mySqlContainer.withNetworkAliases(MYSQL_HOST);
        mySqlContainer.withDatabaseName(MYSQL_DATABASE);
        mySqlContainer.withUsername(MYSQL_USER_NAME);
        mySqlContainer.withPassword(MYSQL_USER_PASSWORD);
        mySqlContainer.withLogConsumer(
                new Slf4jLogConsumer(DockerLoggerFactory.getLogger("Mysql-Docker-Image")));
        return mySqlContainer;
    }

    @TestContainerExtension
    private final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/Jdbc/lib");

    @BeforeAll
    @Override
    public void startUp() {
        log.info("The first stage:Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        inventoryDatabase.createAndInitialize();
        log.info("Mysql ddl-a execution is complete");

        log.info("The second stage:Starting Mongodb containers...");
        mongodbContainer = new MongoDBContainer(NETWORK);
        mongodbContainer.withCommand(
                MongoDBContainer.ShardingClusterRole.startupCommand(
                                MongoDBContainer.ShardingClusterRole.NONE)
                        + " --setParameter enableTestCommands=1");
        mongodbContainer.withLogConsumer(
                new Slf4jLogConsumer(DockerLoggerFactory.getLogger("Mongodb-Docker-Image")));

        Startables.deepStart(Stream.of(mongodbContainer)).join();
        mongodbContainer.executeCommandFileInSeparateDatabase(MONGODB_DATABASE);
        initConnection();
        log.info("Mongodb Container are started");
    }

    @Test
    @Timeout(60)
    public void testDecimalOverflowAfterRounding() {
        String collectionName = "decimal_overflow_after_rounding";
        MongoCollection<Document> amounts =
                client.getDatabase(MONGODB_DATABASE).getCollection(collectionName);
        amounts.insertOne(new Document("amount", Decimal128.parse("999.995")));
        try {
            BsonDocument document = amounts.withDocumentClass(BsonDocument.class).find().first();
            Assertions.assertNotNull(document);
            CatalogTable table =
                    CatalogTable.of(
                            TableIdentifier.of("mongodb", MONGODB_DATABASE, collectionName),
                            TableSchema.builder()
                                    .column(
                                            new PhysicalColumn(
                                                    "amount",
                                                    new DecimalType(5, 2),
                                                    5L,
                                                    2,
                                                    true,
                                                    null,
                                                    ""))
                                    .build(),
                            Collections.emptyMap(),
                            Collections.emptyList(),
                            "");
            List<CatalogTable> tables = Collections.singletonList(table);
            MongoDBConnectorDeserializationSchema schema =
                    new MongoDBConnectorDeserializationSchema(tables);
            MongoDBConnectorDeserializationSchema.DeserializationRuntimeConverter converter =
                    schema.createConverter(tables).get(table.getTablePath().toString());
            Assertions.assertNotNull(converter);

            MongodbConnectorException overflow =
                    Assertions.assertThrows(
                            MongodbConnectorException.class, () -> converter.convert(document));
            Assertions.assertTrue(overflow.getMessage().contains("DECIMAL(5, 2)"));
            // the routine failure message must not copy the stored document value
            Assertions.assertFalse(overflow.getMessage().contains("999.995"));

            // a true BSON null keeps the declared null semantics of the CDC adapter
            Assertions.assertNull(
                    ((SeaTunnelRow) converter.convert(new BsonDocument("amount", BsonNull.VALUE)))
                            .getField(0));

            // the same overflow must surface through the runtime entry the CDC
            // source invokes for every change event, so a failing value kills the
            // job with the readable DECIMAL(p, s) message instead of flowing on
            SourceRecord changeEvent = buildDecimalOverflowChangeEvent(collectionName, document);
            MongodbConnectorException jobVisible =
                    Assertions.assertThrows(
                            MongodbConnectorException.class,
                            () -> schema.deserialize(changeEvent, new RowCollector()));
            Assertions.assertTrue(jobVisible.getMessage().contains("DECIMAL(5, 2)"));
            Assertions.assertFalse(jobVisible.getMessage().contains("999.995"));
        } finally {
            amounts.drop();
        }
    }

    /** Builds a real-shaped MongoDB change-event record carrying the overflow value. */
    private SourceRecord buildDecimalOverflowChangeEvent(
            String collectionName, BsonDocument originalDocument) {
        BsonInt64 documentId = new BsonInt64(10000000000001L);
        BsonDocument documentKey = new BsonDocument(ID_FIELD, documentId);
        Schema keySchema =
                SchemaBuilder.struct().name("key").field(ID_FIELD, Schema.STRING_SCHEMA).build();
        Struct key = new Struct(keySchema).put(ID_FIELD, documentKey.toJson());
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("source")
                        .field(TS_MS_FIELD, Schema.INT64_SCHEMA)
                        .field(SNAPSHOT_FIELD, Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        Schema nsSchema =
                SchemaBuilder.struct()
                        .name("ns")
                        .field(DB_FIELD, Schema.STRING_SCHEMA)
                        .field(COLL_FIELD, Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("decimal_overflow_change_event")
                        .field(ID_FIELD, Schema.STRING_SCHEMA)
                        .field(OPERATION_TYPE, Schema.OPTIONAL_STRING_SCHEMA)
                        .field(FULL_DOCUMENT, Schema.OPTIONAL_STRING_SCHEMA)
                        .field(SOURCE_FIELD, sourceSchema)
                        .field(TS_MS_FIELD, Schema.OPTIONAL_INT64_SCHEMA)
                        .field(NS_FIELD, nsSchema)
                        .field(DOCUMENT_KEY, Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        Struct source =
                new Struct(sourceSchema).put(TS_MS_FIELD, 0L).put(SNAPSHOT_FIELD, SNAPSHOT_TRUE);
        Struct ns =
                new Struct(nsSchema)
                        .put(DB_FIELD, MONGODB_DATABASE)
                        .put(COLL_FIELD, collectionName);
        // the full document of the change event is the document actually stored in
        // the collection, carrying the overflowing Decimal128 under "amount"
        BsonDocument fullDocument = originalDocument;
        Struct value =
                new Struct(valueSchema)
                        .put(ID_FIELD, documentKey.toJson())
                        .put(OPERATION_TYPE, OPERATION_TYPE_INSERT)
                        .put(FULL_DOCUMENT, fullDocument.toJson())
                        .put(SOURCE_FIELD, source)
                        .put(TS_MS_FIELD, System.currentTimeMillis())
                        .put(NS_FIELD, ns)
                        .put(DOCUMENT_KEY, documentKey.toJson());
        return new SourceRecord(
                MongodbRecordUtils.createPartitionMap(
                        "localhost:27017", MONGODB_DATABASE, collectionName),
                MongodbRecordUtils.createSourceOffsetMap(documentKey, true),
                MONGODB_DATABASE + "." + collectionName,
                keySchema,
                key,
                valueSchema,
                value);
    }

    private static final class RowCollector implements Collector<SeaTunnelRow> {
        @Override
        public void collect(SeaTunnelRow record) {
            // no row is expected: the change event must fail before emitting
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "This regression test requires Zeta job status and cancellation APIs")
    public void testMongodbCdcNonExactlyOnceSnapshotWithConcurrentChanges(TestContainer container)
            throws Exception {
        assertSnapshotWithConcurrentChanges(container, false);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "This regression test requires Zeta job status and cancellation APIs")
    public void testMongodbCdcExactlyOnceSnapshotWithConcurrentChanges(TestContainer container)
            throws Exception {
        assertSnapshotWithConcurrentChanges(container, true);
    }

    private void assertSnapshotWithConcurrentChanges(TestContainer container, boolean exactlyOnce)
            throws Exception {
        cleanSourceTable();
        String collectionName = "snapshot_products_" + exactlyOnce;
        MongoCollection<Document> products =
                client.getDatabase(MONGODB_DATABASE).getCollection(collectionName);
        products.drop();
        int snapshotSize = 512;
        List<Document> snapshotDocuments = new ArrayList<>();
        for (int i = 0; i < snapshotSize; i++) {
            snapshotDocuments.add(
                    new Document("_id", new ObjectId(String.format("%024x", i + 1)))
                            .append("name", "snapshot-" + i)
                            .append("description", "snapshot regression")
                            .append("weight", "1"));
        }
        products.insertMany(snapshotDocuments);
        long failPointCount =
                ((Number) configureSnapshotReadFailPoint(collectionName, true).get("count"))
                        .longValue();
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/mongodbcdc_snapshot_with_concurrent_changes.conf",
                                        jobId,
                                        "collection=" + collectionName,
                                        "exactly_once=" + exactlyOnce);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });
        try {
            await().pollInterval(50, TimeUnit.MILLISECONDS)
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        jobFuture.isDone(),
                                        () ->
                                                "Snapshot job exited: "
                                                        + jobFuture.join().getStderr());
                                Assertions.assertTrue(
                                        snapshotWatermarkLogged(
                                                container, collectionName, "Snapshot step 1"));
                            });

            client.getDatabase("admin")
                    .runCommand(
                            new Document("waitForFailPoint", SNAPSHOT_READ_FAIL_POINT)
                                    .append("timesEntered", failPointCount + 1)
                                    .append("maxTimeMS", 10_000));
            try {
                // The snapshot find is paused after LOW. Generate more changes than the
                // 32-slot queue can hold before allowing the snapshot to reach HIGH.
                products.updateMany(
                        Filters.in(
                                "_id",
                                snapshotDocuments.subList(0, 128).stream()
                                        .map(document -> document.getObjectId("_id"))
                                        .collect(Collectors.toList())),
                        Updates.set("weight", "2"));
                Assertions.assertFalse(
                        snapshotWatermarkLogged(container, collectionName, "Snapshot step 3"),
                        "Concurrent changes must finish before the snapshot HIGH watermark");
            } finally {
                configureSnapshotReadFailPoint(collectionName, false);
            }

            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        jobFuture.isDone(),
                                        () ->
                                                "Snapshot job exited: "
                                                        + jobFuture.join().getStderr());
                                Assertions.assertEquals(
                                        Collections.singletonList(
                                                Collections.singletonList((long) snapshotSize)),
                                        querySql("select count(*) from products"));
                                Assertions.assertEquals(
                                        Collections.singletonList(Collections.singletonList(128L)),
                                        querySql(
                                                "select count(*) from products where weight = '2'"));
                            });

            products.insertOne(
                    new Document("_id", new ObjectId("200000000000000000000001"))
                            .append("name", "after-snapshot")
                            .append("description", "incremental regression")
                            .append("weight", "1"));
            products.updateOne(
                    Filters.eq("_id", snapshotDocuments.get(0).getObjectId("_id")),
                    Updates.set("weight", "3"));
            products.deleteOne(Filters.eq("_id", snapshotDocuments.get(1).getObjectId("_id")));
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals("RUNNING", container.getJobStatus(jobId));
                                Assertions.assertEquals(
                                        Collections.singletonList(
                                                Collections.singletonList((long) snapshotSize)),
                                        querySql("select count(*) from products"));
                                Assertions.assertEquals(
                                        Arrays.asList(
                                                Arrays.asList("after-snapshot", "1"),
                                                Arrays.asList("snapshot-0", "3")),
                                        querySql(
                                                "select name, weight from products "
                                                        + "where name in ('after-snapshot', 'snapshot-0', 'snapshot-1') order by name"));
                            });
        } finally {
            try {
                configureSnapshotReadFailPoint(collectionName, false);
                if (!jobFuture.isDone()) {
                    Container.ExecResult cancelled = container.cancelJob(jobId);
                    Assertions.assertEquals(0, cancelled.getExitCode(), cancelled.getStderr());
                }
                jobFuture.get(60, TimeUnit.SECONDS);
            } finally {
                products.drop();
            }
        }
    }

    /** Pauses snapshot reads of the test collection until concurrent writes have completed. */
    private Document configureSnapshotReadFailPoint(String collectionName, boolean enabled) {
        return client.getDatabase("admin")
                .runCommand(
                        new Document("configureFailPoint", SNAPSHOT_READ_FAIL_POINT)
                                .append("mode", enabled ? "alwaysOn" : "off")
                                .append(
                                        "data",
                                        new Document("nss", MONGODB_DATABASE + "." + collectionName)
                                                .append("shouldCheckForInterrupt", true)));
    }

    private boolean snapshotWatermarkLogged(
            TestContainer container, String collectionName, String step) {
        return Arrays.stream(container.getServerLogs().split("\n"))
                .anyMatch(line -> line.contains(step) && line.contains(collectionName));
    }

    @TestTemplate
    public void testMongodbCdcToMysqlCheckDataE2e(TestContainer container)
            throws InterruptedException {
        cleanSourceTable();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mongodbcdc_to_mysql.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException();
                    }
                    return null;
                });
        TimeUnit.SECONDS.sleep(10);
        // insert update delete
        upsertDeleteSourceTable();
        TimeUnit.SECONDS.sleep(20);
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);

        cleanSourceTable();
        TimeUnit.SECONDS.sleep(20);
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason =
                    "Currently FLINK and SPARK do not support restore and bounded incremental split termination")
    public void testMongodbCdcTimestampStopMode(TestContainer container) throws Exception {
        cleanSourceTable();

        long startupTimestamp = currentClusterTimeMillis();

        MongoCollection<Document> products =
                client.getDatabase(MONGODB_DATABASE).getCollection(MONGODB_COLLECTION_1);
        products.insertMany(
                Arrays.asList(
                        new Document("_id", new ObjectId("100000000000000000000130"))
                                .append("name", "bounded-before-1")
                                .append("description", "before stop timestamp")
                                .append("weight", "10"),
                        new Document("_id", new ObjectId("100000000000000000000131"))
                                .append("name", "bounded-before-2")
                                .append("description", "before stop timestamp")
                                .append("weight", "20")));

        long stopTimestamp = currentClusterTimeMillis() + TimeUnit.SECONDS.toMillis(240);
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String[] variables = {
            "startup_timestamp=" + startupTimestamp, "stop_timestamp=" + stopTimestamp
        };

        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/mongodbcdc_stop_mode_timestamp.conf", jobId, variables);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });

        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            if (jobFuture.isDone()) {
                                Container.ExecResult jobResult = jobFuture.get();
                                Assertions.fail(
                                        "The bounded MongoDB CDC job terminated before reaching RUNNING: "
                                                + jobResult.getStderr());
                            }
                            Assertions.assertEquals("RUNNING", container.getJobStatus(jobId));
                        });

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        Arrays.asList(
                                                Collections.singletonList("bounded-before-1"),
                                                Collections.singletonList("bounded-before-2")),
                                        querySql(
                                                "select name from products where name like 'bounded-before-%' order by name")));

        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        products.insertOne(
                new Document("_id", new ObjectId("100000000000000000000133"))
                        .append("name", "bounded-after-restore")
                        .append("description", "after savepoint restore")
                        .append("weight", "25"));

        CompletableFuture<Container.ExecResult> restoredJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(
                                        "/mongodbcdc_stop_mode_timestamp.conf", jobId, variables);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        Collections.singletonList(
                                                Collections.singletonList("bounded-after-restore")),
                                        querySql(
                                                "select name from products where name = 'bounded-after-restore'")));

        await().atMost(240, TimeUnit.SECONDS)
                .until(() -> currentClusterTimeMillis() > stopTimestamp);
        products.insertOne(
                new Document("_id", new ObjectId("100000000000000000000132"))
                        .append("name", "bounded-after")
                        .append("description", "after stop timestamp")
                        .append("weight", "30"));

        Container.ExecResult result = restoredJobFuture.get(120, TimeUnit.SECONDS);
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals("FINISHED", container.getJobStatus(jobId)));
        Assertions.assertIterableEquals(
                Arrays.asList(
                        Collections.singletonList("bounded-after-restore"),
                        Collections.singletonList("bounded-before-1"),
                        Collections.singletonList("bounded-before-2")),
                querySql("select name from products where name like 'bounded-%' order by name"),
                "the bounded result must contain only events before the stop timestamp");
    }

    private long currentClusterTimeMillis() {
        // Use the MongoDB server clock and retain its second precision to match the stop offset.
        return Integer.toUnsignedLong(getCurrentClusterTime(client).getTime()) * 1000L;
    }

    @TestTemplate
    public void testMongodbCdcMultiTableToMysqlE2e(TestContainer container)
            throws InterruptedException {
        cleanSourceTable();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mongodb_multi_table_cdc_to_mysql.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException();
                    }
                    return null;
                });
        TimeUnit.SECONDS.sleep(20);
        // insert update delete
        upsertDeleteSourceTable();
        TimeUnit.SECONDS.sleep(20);
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
        assertionsSourceAndSink(MONGODB_COLLECTION_2, SINK_SQL_ORDERS);

        cleanSourceTable();
        TimeUnit.SECONDS.sleep(20);
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
        assertionsSourceAndSink(MONGODB_COLLECTION_2, SINK_SQL_ORDERS);

        mongodbContainer.executeCommandFileInDatabase("inventory", MONGODB_DATABASE);

        // test drop collection
        mongodbContainer.executeCommandInDatabase(
                "db." + MONGODB_COLLECTION_2 + ".drop", MONGODB_DATABASE);

        MongoDatabase mongoDatabase = client.getDatabase(MONGODB_DATABASE);
        MongoCollection<Document> collection1 = mongoDatabase.getCollection(MONGODB_COLLECTION_1);

        Document document = new Document();
        document.put("name", "soap5677");
        document.put("description", "versatile cleaning essential for home and industry");
        document.put("weight", "4000");
        collection1.insertOne(document);

        collection1.updateOne(
                Filters.eq("name", "soap5677"),
                Updates.set("description", "versatile cleaning essential"));

        TimeUnit.SECONDS.sleep(10);
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
    }

    @TestTemplate
    public void testMongodbCdcMultiTaskConcurrentSubmission(TestContainer container)
            throws InterruptedException {
        cleanSourceTable();

        // Submit two independent CDC tasks concurrently, each reading from different collections
        CompletableFuture<Void> task1 =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                container.executeJob("/mongodbcdc_to_mysql.conf");
                            } catch (Exception e) {
                                log.error("Task 1 (products) exception: " + e.getMessage());
                                throw new RuntimeException(e);
                            }
                            return null;
                        });

        CompletableFuture<Void> task2 =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                container.executeJob("/mongodbcdc_to_mysql_orders.conf");
                            } catch (Exception e) {
                                log.error("Task 2 (orders) exception: " + e.getMessage());
                                throw new RuntimeException(e);
                            }
                            return null;
                        });

        TimeUnit.SECONDS.sleep(20);
        assertTaskNotCompletedExceptionally(task1, "products");
        assertTaskNotCompletedExceptionally(task2, "orders");

        // insert update delete operations
        upsertDeleteSourceTable();

        TimeUnit.SECONDS.sleep(20);

        // Verify both tasks work correctly without cache interference
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
        assertionsSourceAndSink(MONGODB_COLLECTION_2, SINK_SQL_ORDERS);
        assertTaskNotCompletedExceptionally(task1, "products");
        assertTaskNotCompletedExceptionally(task2, "orders");

        // Append incremental changes and verify again to ensure CDC continues to work
        appendIncrementalSourceTableData();
        TimeUnit.SECONDS.sleep(20);
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
        assertionsSourceAndSink(MONGODB_COLLECTION_2, SINK_SQL_ORDERS);
        assertTaskNotCompletedExceptionally(task1, "products");
        assertTaskNotCompletedExceptionally(task2, "orders");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "This case requires obtaining the task health status and manually canceling the canceled task, which is currently only supported by the zeta engine.")
    public void testMongodbCdcMetadataTrans(TestContainer container) throws InterruptedException {
        cleanSourceTable();
        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mongodbcdc_metadata_trans.conf", String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException();
                    }
                    return null;
                });
        TimeUnit.SECONDS.sleep(10);
        // insert update delete
        upsertDeleteSourceTable();
        TimeUnit.SECONDS.sleep(20);
        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            String jobStatus = container.getJobStatus(String.valueOf(jobId));
                            Assertions.assertEquals("RUNNING", jobStatus);
                        });

        try {
            Container.ExecResult cancelJobResult = container.cancelJob(String.valueOf(jobId));
            Assertions.assertEquals(0, cancelJobResult.getExitCode(), cancelJobResult.getStderr());
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testSavepointRecovery(TestContainer container)
            throws InterruptedException, IOException {
        cleanSourceTable();
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mongodbcdc_to_mysql.conf";
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException();
                    }
                    return null;
                });
        TimeUnit.SECONDS.sleep(10);
        upsertDeleteSourceTable();
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        TimeUnit.SECONDS.sleep(10);
        // restore 1
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        mongodbContainer.executeCommandFileInDatabase("inventory", MONGODB_DATABASE);
        TimeUnit.SECONDS.sleep(10);
        // Verify data consistency after recovery
        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
    }

    @TestTemplate
    @DisabledOnOs(OS.WINDOWS)
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testResumeTokenFailureRecovery(TestContainer container) throws Exception {
        cleanSourceTable();
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mongodbcdc_to_mysql.conf";

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        TimeUnit.SECONDS.sleep(10);

        upsertDeleteSourceTable();

        TimeUnit.SECONDS.sleep(20);

        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);

        // savepoint
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        TimeUnit.SECONDS.sleep(5);

        // modify resume token
        modifyResumeTokenInCheckpoint(jobId, container);

        // restore
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Restore task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        TimeUnit.SECONDS.sleep(30);

        mongodbContainer.executeCommandFileInDatabase("inventory", MONGODB_DATABASE);

        TimeUnit.SECONDS.sleep(20);

        assertionsSourceAndSink(MONGODB_COLLECTION_1, SINK_SQL_PRODUCTS);
    }

    /**
     * Directly modifying the resume-token in the checkpoint is to simulate a scenario where the
     * resume-token fails, as it is not possible to directly specify the savepoint file storage
     * location, and dynamic table additions and deletions cannot normally reproduce this exception
     *
     * @param jobId jobId
     * @param container container
     * @throws Exception
     */
    public void modifyResumeTokenInCheckpoint(String jobId, TestContainer container)
            throws Exception {
        ContainerExtendedFactory containerExtendedFactory =
                new ContainerExtendedFactory() {
                    @Override
                    public void extend(GenericContainer<?> container)
                            throws IOException, InterruptedException {
                        FileUtils.createNewDir(DEFAULT_CHECKPOINT_PATH);
                        container.execInContainer(
                                "sh",
                                "-c",
                                "cd "
                                        + DEFAULT_CHECKPOINT_PATH
                                        + " && tar -czvf checkpoint.tar.gz "
                                        + jobId);
                        container.copyFileFromContainer(
                                DEFAULT_CHECKPOINT_PATH + "/checkpoint.tar.gz",
                                DEFAULT_CHECKPOINT_PATH + "/checkpoint.tar.gz");
                        extractFiles();
                    }

                    private void extractFiles() {
                        ProcessBuilder processBuilder = new ProcessBuilder();
                        processBuilder.command(
                                "sh",
                                "-c",
                                "cd "
                                        + DEFAULT_CHECKPOINT_PATH
                                        + "/"
                                        + " && tar -zxvf checkpoint.tar.gz");
                        try {
                            Process process = processBuilder.start();
                            int exitCode = process.waitFor();
                            if (exitCode == 0) {
                                log.info("Extract files successful.");
                            } else {
                                log.error("Extract files failed with exit code " + exitCode);
                            }
                        } catch (IOException | InterruptedException e) {
                            e.printStackTrace();
                        }
                    }
                };

        container.executeExtraCommands(containerExtendedFactory);

        Map<String, String> config = new HashMap<>();
        config.put("storage.type", "hdfs");
        config.put("namespace", DEFAULT_CHECKPOINT_PATH);
        config.put("fs.defaultFS", "file:///tmp/");
        HdfsStorage hdfsStorage = new HdfsStorage(config);

        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        PipelineState pipelineState =
                hdfsStorage.getLatestCheckpointByJobIdAndPipelineId(jobId, "1");
        CompletedCheckpoint checkpoint =
                serializer.deserialize(pipelineState.getStates(), CompletedCheckpoint.class);

        Map<ActionStateKey, ActionState> taskStates = checkpoint.getTaskStates();

        taskStates.entrySet().stream()
                .findFirst()
                .ifPresent(
                        entry -> {
                            ActionState state = entry.getValue();
                            state.getSubtaskStates().stream()
                                    .findFirst()
                                    .ifPresent(
                                            subtaskState -> {
                                                List<byte[]> stateBytes = subtaskState.getState();
                                                DefaultSerializer<IncrementalSplit>
                                                        mongoSplitSerializer =
                                                                new DefaultSerializer<>();
                                                IncrementalSplit incrementalSplit = null;
                                                try {
                                                    incrementalSplit =
                                                            mongoSplitSerializer.deserialize(
                                                                    stateBytes.get(0));
                                                    log.info(
                                                            "before modify incrementalSplit result {}",
                                                            incrementalSplit);
                                                    for (Map.Entry<String, String> entry1 :
                                                            incrementalSplit
                                                                    .getStartupOffset()
                                                                    .getOffset()
                                                                    .entrySet()) {
                                                        if (entry1.getValue().contains("_data")) {
                                                            entry1.setValue(
                                                                    entry1.getValue()
                                                                                    .substring(
                                                                                            0, 21)
                                                                            + "FF"
                                                                            + entry1.getValue()
                                                                                    .substring(23));
                                                            subtaskState
                                                                    .getState()
                                                                    .set(
                                                                            0,
                                                                            mongoSplitSerializer
                                                                                    .serialize(
                                                                                            incrementalSplit));
                                                        }
                                                    }
                                                } catch (IOException e) {
                                                    throw new RuntimeException(e);
                                                }
                                                log.info(
                                                        "after modify incrementalSplit result {}",
                                                        incrementalSplit);
                                            });
                        });

        byte[] states = serializer.serialize(checkpoint);
        hdfsStorage.storeCheckPoint(
                PipelineState.builder()
                        .checkpointId(checkpoint.getCheckpointId())
                        .jobId(String.valueOf(jobId))
                        .pipelineId(checkpoint.getPipelineId())
                        .states(states)
                        .build());

        // copy latestFileName to container
        List<String> fileNames = hdfsStorage.getFileNames(DEFAULT_CHECKPOINT_PATH + "/" + jobId);
        String latestFileName =
                hdfsStorage.getLatestCheckpointFileNameByJobIdAndPipelineId(fileNames, "1");

        String latestFilePath = DEFAULT_CHECKPOINT_PATH + "/" + jobId + "/" + latestFileName;
        container.copyAbsolutePathToContainer(latestFilePath, latestFilePath);
    }

    private void assertionsSourceAndSink(String mongodbCollection, String sinkMysqlQuery) {
        List<List<Object>> expected =
                readMongodbData(mongodbCollection).stream()
                        .peek(e -> e.remove("_id"))
                        .map(Document::entrySet)
                        .map(Set::stream)
                        .map(
                                entryStream ->
                                        entryStream
                                                .map(
                                                        entry -> {
                                                            Object value = entry.getValue();
                                                            if (value instanceof Long) {
                                                                return new Long(value.toString());
                                                            }
                                                            if (value instanceof Number) {
                                                                return new BigDecimal(
                                                                                value.toString())
                                                                        .intValue();
                                                            }
                                                            if (value instanceof ObjectId) {
                                                                return ((ObjectId) value)
                                                                        .toString();
                                                            }
                                                            return value;
                                                        })
                                                .collect(Collectors.toCollection(ArrayList::new)))
                        .collect(Collectors.toList());
        log.info("Print mongodb source data: \n{}", expected);
        with().pollInterval(TWO_SECONDS)
                .pollDelay(500, TimeUnit.MILLISECONDS)
                .await()
                .atMost(450, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(expected, querySql(sinkMysqlQuery));
                        });
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    private List<List<Object>> querySql(String querySql) {
        try (Connection connection = getJdbcConnection();
                ResultSet resultSet = connection.createStatement().executeQuery(querySql)) {
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    objects.add(resultSet.getObject(i));
                }
                log.info("Print mysql sink data: {} ", objects);
                result.add(objects);
            }
            log.info("============================= mysql data ================================");
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void truncateMysqlTable(String tableName) {
        String checkTableExistsSql =
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?";
        String truncateTableSql = String.format("TRUNCATE TABLE %s", tableName);

        try (Connection connection = getJdbcConnection();
                PreparedStatement checkStmt = connection.prepareStatement(checkTableExistsSql)) {
            checkStmt.setString(1, MYSQL_DATABASE);
            checkStmt.setString(2, tableName);
            try (ResultSet rs = checkStmt.executeQuery()) {
                if (rs.next() && rs.getInt(1) > 0) {
                    try (Statement truncateStmt = connection.createStatement()) {
                        truncateStmt.executeUpdate(truncateTableSql);
                    }
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException("Error checking if table exists: " + tableName, e);
        }
    }

    private void upsertDeleteSourceTable() {
        mongodbContainer.executeCommandFileInDatabase("inventoryDDL", MONGODB_DATABASE);
    }

    private void appendIncrementalSourceTableData() {
        MongoDatabase mongoDatabase = client.getDatabase(MONGODB_DATABASE);
        MongoCollection<Document> products = mongoDatabase.getCollection(MONGODB_COLLECTION_1);
        MongoCollection<Document> orders = mongoDatabase.getCollection(MONGODB_COLLECTION_2);

        ObjectId productId = new ObjectId("100000000000000000000120");
        Document product = new Document();
        product.put("_id", productId);
        product.put("name", "usb-c cable");
        product.put("description", "durable usb-c charging cable");
        product.put("weight", "50");
        products.insertOne(product);
        products.updateOne(
                Filters.eq("_id", productId), Updates.set("description", "durable usb-c cable 1m"));

        Document order = new Document();
        order.put("_id", new ObjectId("100000000000000000000121"));
        order.put("order_number", 102600);
        order.put("order_date", "2023-11-18");
        order.put("quantity", 7);
        order.put("product_id", productId);
        orders.insertOne(order);
    }

    private void cleanSourceTable() {
        mongodbContainer.executeCommandFileInDatabase("inventoryClean", MONGODB_DATABASE);
        truncateMysqlTable(MONGODB_COLLECTION_1);
        truncateMysqlTable(MONGODB_COLLECTION_2);
    }

    private void assertTaskNotCompletedExceptionally(
            CompletableFuture<Void> task, String taskName) {
        if (!task.isCompletedExceptionally()) {
            return;
        }
        try {
            task.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new AssertionError(
                    String.format(
                            "Concurrent MongoDB CDC task for [%s] failed during submission",
                            taskName),
                    cause);
        }
    }

    public void initConnection() {
        String ipAddress = mongodbContainer.getHost();
        Integer port = mongodbContainer.getFirstMappedPort();
        String url =
                String.format(
                        "mongodb://%s:%s@%s:%d/%s?authSource=admin",
                        "superuser", "superpw", ipAddress, port, MONGODB_DATABASE);
        client = MongoClients.create(url);
    }

    protected List<Document> readMongodbData(String collection) {
        MongoCollection<Document> sinkTable =
                client.getDatabase(MONGODB_DATABASE).getCollection(collection);
        // If the cursor has been traversed, it will automatically close without explicitly closing.
        MongoCursor<Document> cursor = sinkTable.find().sort(Sorts.ascending("_id")).cursor();
        List<Document> documents = new ArrayList<>();
        while (cursor.hasNext()) {
            documents.add(cursor.next());
        }
        return documents;
    }

    @AfterAll
    @Override
    public void tearDown() {
        // close Container
        if (Objects.nonNull(client)) {
            client.close();
        }
        MYSQL_CONTAINER.close();
        if (mongodbContainer != null) {
            mongodbContainer.close();
        }
    }
}
