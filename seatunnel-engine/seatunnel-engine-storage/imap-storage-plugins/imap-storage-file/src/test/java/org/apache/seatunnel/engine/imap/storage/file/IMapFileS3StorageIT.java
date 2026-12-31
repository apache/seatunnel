/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.imap.storage.file;

import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.common.FileConstants.FileInitProperties;
import org.apache.seatunnel.engine.imap.storage.file.config.S3Configuration;
import org.apache.seatunnel.engine.imap.storage.file.wal.reader.DefaultReader;

import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.s3a.S3AFileSystem;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import com.amazonaws.AmazonClientException;
import com.amazonaws.Request;
import com.amazonaws.Response;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.handlers.RequestHandler2;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3Client;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.AmazonS3Exception;
import com.amazonaws.services.s3.model.PutObjectRequest;

import java.io.IOException;
import java.net.SocketException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** S3A uploads these small WAL segments with a single PUT on stream close. */
@Timeout(30)
class IMapFileS3StorageIT {
    private static final String MINIO_IMAGE =
            "ghcr.io/teableio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e";
    private static final String BUCKET = "imap-wal";
    private static final String MINIO_USER = "minioadmin";
    private static final String MINIO_PASSWORD = "minioadmin";
    private static final GenericContainer<?> MINIO =
            new GenericContainer<>(DockerImageName.parse(MINIO_IMAGE))
                    .withEnv("MINIO_ROOT_USER", MINIO_USER)
                    .withEnv("MINIO_ROOT_PASSWORD", MINIO_PASSWORD)
                    .withCommand("server", "/data")
                    .withExposedPorts(9000)
                    .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));

    private static String endpoint;
    private final String namespace = "/" + UUID.randomUUID();
    private IMapFileStorage storage;
    private Path segment;

    @BeforeAll
    static void startMinio() {
        MINIO.start();
        endpoint = "http://" + MINIO.getHost() + ":" + MINIO.getMappedPort(9000);
        AmazonS3 admin =
                AmazonS3ClientBuilder.standard()
                        .withCredentials(
                                new AWSStaticCredentialsProvider(
                                        new BasicAWSCredentials(MINIO_USER, MINIO_PASSWORD)))
                        .withEndpointConfiguration(
                                new AwsClientBuilder.EndpointConfiguration(endpoint, "us-east-1"))
                        .withPathStyleAccessEnabled(true)
                        .build();
        try {
            admin.createBucket(BUCKET);
        } finally {
            admin.shutdown();
        }
    }

    @AfterAll
    static void stopMinio() {
        MINIO.close();
    }

    @BeforeEach
    void openStorage() {
        Map<String, Object> config = new HashMap<>();
        config.put("storage.type", "s3");
        config.put(S3Configuration.S3_BUCKET_KEY, "s3a://" + BUCKET);
        config.put("fs.s3a.endpoint", endpoint);
        config.put("fs.s3a.access.key", MINIO_USER);
        config.put("fs.s3a.secret.key", MINIO_PASSWORD);
        config.put("fs.s3a.path.style.access", true);
        config.put("fs.s3a.connection.ssl.enabled", false);
        // Each restart must discard the previous client and its fault handler. Neither S3A
        // nor the AWS SDK may retry a failed PUT before we inspect the durable segment.
        config.put("fs.s3a.impl.disable.cache", true);
        config.put("fs.s3a.attempts.maximum", 0);
        config.put("fs.s3a.retry.limit", 0);
        config.put(FileInitProperties.NAMESPACE_KEY, namespace);
        config.put(FileInitProperties.CLUSTER_NAME, "cluster");
        config.put(FileInitProperties.BUSINESS_KEY, "map");
        IMapFileStorage fresh = new IMapFileStorage();
        fresh.initialize(config);
        storage = fresh;
    }

    @AfterEach
    void stopStorage() throws IOException {
        if (storage == null) {
            return;
        }
        try {
            storage.destroy(false);
        } finally {
            storage.fs.close();
            storage = null;
        }
    }

    private void restart() throws IOException {
        stopStorage();
        openStorage();
    }

    @Test
    void recoversAcknowledgedVersionsBeforeAnyRetry() throws IOException {
        List<IMapFileData> acknowledged = writeAcknowledgedVersions();
        rejectOverwrite();

        // Keep the fault installed until the writer and its S3A client have stopped.
        restart();
        assertEquals(acknowledged, readOriginalSegment());
        assertEquals(Map.of("k1", "v1_v2", "k2", "v2"), storage.loadAll());

        assertTrue(storage.store("k3", "v3"));
        restart();
        assertEquals(Map.of("k1", "v1_v2", "k2", "v2", "k3", "v3"), storage.loadAll());
    }

    @Test
    void continuesWritingOnTheSameWorkerAfterRejectedOverwrite() throws IOException {
        List<IMapFileData> acknowledged = writeAcknowledgedVersions();
        RejectOverwrite fault = rejectOverwrite();
        client().removeRequestHandler(fault);
        assertTrue(storage.store("k3", "v3"));

        restart();
        assertAppendedRecord(acknowledged, "k3", "v3");
        assertEquals(Map.of("k1", "v1_v2", "k2", "v2", "k3", "v3"), storage.loadAll());
    }

    @Test
    void recoversAnUnacknowledgedPutWhenOnlyTheResponseWasLost() throws IOException {
        List<IMapFileData> acknowledged = writeAcknowledgedVersions();
        client().addRequestHandler(new LosePutResponse());
        assertFalse(storage.store("uncertain", "committed"));

        // A false acknowledgement cannot rule out a commit when the response was lost.
        restart();
        assertAppendedRecord(acknowledged, "uncertain", "committed");
        assertEquals(
                Map.of("k1", "v1_v2", "k2", "v2", "uncertain", "committed"), storage.loadAll());
        assertTrue(storage.store("k3", "v3"));
        restart();
        assertEquals(
                Map.of("k1", "v1_v2", "k2", "v2", "uncertain", "committed", "k3", "v3"),
                storage.loadAll());
    }

    private List<IMapFileData> writeAcknowledgedVersions() throws IOException {
        assertTrue(storage.store("k1", "v1"));
        long firstWrite = System.currentTimeMillis();
        assertTrue(storage.store("k2", "v2"));
        // WAL versions use millisecond timestamps. Avoid a tie even on coarse clocks.
        await().until(() -> System.currentTimeMillis() > firstWrite);
        assertTrue(storage.store("k1", "v1_v2"));

        RemoteIterator<LocatedFileStatus> files = storage.fs.listFiles(new Path(namespace), true);
        segment = files.next().getPath();
        assertFalse(files.hasNext(), "All writes must target one active WAL segment");
        List<IMapFileData> records = readOriginalSegment();
        assertEquals(3, records.size());
        assertRecord(records.get(0), "k1", "v1");
        assertRecord(records.get(1), "k2", "v2");
        assertRecord(records.get(2), "k1", "v1_v2");
        assertTrue(records.get(0).getTimestamp() < records.get(2).getTimestamp());
        assertEquals(Map.of("k1", "v1_v2", "k2", "v2"), storage.loadAll());
        return records;
    }

    private void assertAppendedRecord(List<IMapFileData> acknowledged, String key, String value)
            throws IOException {
        List<IMapFileData> records = readOriginalSegment();
        assertEquals(acknowledged.size() + 1, records.size());
        // IMapFileData equality includes both versions of k1 and their original timestamps.
        assertEquals(acknowledged, records.subList(0, acknowledged.size()));
        assertRecord(records.get(acknowledged.size()), key, value);
    }

    private void assertRecord(IMapFileData record, String key, String value) throws IOException {
        assertEquals(key, storage.serializer.deserialize(record.getKey(), String.class));
        assertEquals(value, storage.serializer.deserialize(record.getValue(), String.class));
    }

    private List<IMapFileData> readOriginalSegment() throws IOException {
        DefaultReader reader = new DefaultReader();
        reader.initialize(storage.fs, storage.serializer);
        return reader.readAllData(segment);
    }

    private AmazonS3Client client() {
        return (AmazonS3Client)
                ((S3AFileSystem) storage.fs).getAmazonS3ClientForTesting("Inject WAL PUT failure");
    }

    private RejectOverwrite rejectOverwrite() {
        RejectOverwrite fault = new RejectOverwrite();
        client().addRequestHandler(fault);
        assertFalse(storage.store("rejected", "never committed"));
        assertEquals(412, fault.status);
        return fault;
    }

    /** Make MinIO reject the actual PUT because the active segment already exists. */
    private static final class RejectOverwrite extends RequestHandler2 {
        private volatile int status;

        @Override
        public void beforeRequest(Request<?> request) {
            if (request.getOriginalRequest() instanceof PutObjectRequest) {
                request.addHeader("If-None-Match", "*");
            }
        }

        @Override
        public void afterError(Request<?> request, Response<?> response, Exception error) {
            if (request.getOriginalRequest() instanceof PutObjectRequest
                    && error instanceof AmazonS3Exception) {
                status = ((AmazonS3Exception) error).getStatusCode();
            }
        }
    }

    /** Let MinIO commit the PUT, then fail the close before S3A sees its success. */
    private static final class LosePutResponse extends RequestHandler2 {
        @Override
        public void afterResponse(Request<?> request, Response<?> response) {
            if (request.getOriginalRequest() instanceof PutObjectRequest) {
                throw new AmazonClientException(
                        "Lost PUT response", new SocketException("Connection reset"));
            }
        }
    }
}
