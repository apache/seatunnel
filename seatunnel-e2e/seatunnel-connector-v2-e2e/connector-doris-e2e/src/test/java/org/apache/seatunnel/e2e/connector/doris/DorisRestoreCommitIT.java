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

package org.apache.seatunnel.e2e.connector.doris;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.sink.committer.DorisAggregatedCommitInfo;
import org.apache.seatunnel.connectors.doris.sink.committer.DorisCommitInfo;
import org.apache.seatunnel.connectors.doris.sink.committer.DorisCommitter;

import org.apache.http.HttpHeaders;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What {@link DorisCommitter#restoreCommit} does against a real Doris for each state the
 * pre-committed transaction of a restored checkpoint can be in. Zeta calls it on every restore:
 * committed now or before must succeed with the rows visible once; aborted must fail; a transaction
 * Doris no longer knows must fail too, as Doris cannot tell whether it was committed or aborted.
 * The local committer of a Flink 1.13 to 1.18 sink commits restored transactions through {@link
 * DorisCommitter#commit}, so every case runs through both methods.
 *
 * <p>The test runs on the host, and the BE of the all-in-one image advertises an address inside the
 * container network, so the pre-commit and the committer go straight to the BE's mapped HTTP port,
 * as a sink with {@code direct_to_be} does. The visibility check goes to the FE.
 */
@Slf4j
public class DorisRestoreCommitIT extends AbstractDorisIT {

    private static final String DATABASE = "restore_commit";
    private static final String TABLE = "restore_commit_rows";
    /** Zeta commits the transactions of a restored checkpoint through restoreCommit. */
    private static final String RESTORE_COMMIT = "restoreCommit";

    /**
     * The local committer of a Flink 1.13 to 1.18 sink commits restored transactions through
     * commit.
     */
    private static final String COMMIT = "commit";

    private static final Pattern TXN_ID = Pattern.compile("\"TxnId\"\\s*:\\s*(\\d+)");

    private DorisCommitter committer;
    private String backend;

    @BeforeAll
    public void createTableAndCommitter() throws Exception {
        try (Statement statement = jdbcConnection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
            statement.execute(
                    "CREATE TABLE IF NOT EXISTS "
                            + DATABASE
                            + "."
                            + TABLE
                            + " (k INT, v VARCHAR(32)) DUPLICATE KEY(k)"
                            + " DISTRIBUTED BY HASH(k) BUCKETS 1"
                            + " PROPERTIES (\"replication_num\" = \"1\")");
        }
        backend = container.getHost() + ":" + container.getMappedPort(BE_HTTP_PORT);
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", container.getHost() + ":" + container.getMappedPort(HTTP_PORT));
        options.put("benodes", backend);
        options.put("direct_to_be", true);
        options.put("sink.enable-2pc", true);
        options.put("sink.max-retries", 1);
        options.put("username", USERNAME);
        options.put("password", PASSWORD);
        options.put("database", DATABASE);
        options.put("table", TABLE);
        options.put("sink.label-prefix", "restore_commit_it");
        committer = new DorisCommitter(DorisSinkConfig.of(ReadonlyConfig.fromMap(options)));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testOpenTransactionIsCommittedOnRestore(String method) throws Exception {
        DorisCommitInfo info =
                preCommit("restore_open_" + method, keys(method, 1), keys(method, 2));
        // The commit after checkpoint completion never ran (failed or lost with its worker).
        commitRestored(method, oneCheckpoint(info));
        Assertions.assertEquals(2, rowsBetween(keys(method, 1), keys(method, 2)));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testCommittedTransactionIsCommittedAgainAndVisibleOnce(String method)
            throws Exception {
        DorisCommitInfo info =
                preCommit("restore_committed_" + method, keys(method, 10), keys(method, 12));
        committer.commit(oneCheckpoint(info));
        commitRestored(method, oneCheckpoint(info));
        commitRestored(method, oneCheckpoint(info));
        Assertions.assertEquals(3, rowsBetween(keys(method, 10), keys(method, 12)));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testAbortedTransactionFailsTheRestore(String method) throws Exception {
        DorisCommitInfo info =
                preCommit("restore_aborted_" + method, keys(method, 20), keys(method, 21));
        committer.abort(oneCheckpoint(info));
        Exception e =
                Assertions.assertThrows(
                        Exception.class, () -> commitRestored(method, oneCheckpoint(info)));
        log.info("{} of an aborted transaction failed with: {}", method, e.toString());
        Assertions.assertEquals(0, rowsBetween(keys(method, 20), keys(method, 21)));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testUnknownTransactionFailsTheRestore(String method) throws Exception {
        // Like restoring an old checkpoint whose transaction Doris has removed.
        DorisCommitInfo info =
                new DorisCommitInfo(
                        backend, DATABASE, 987654321L, "restore_unknown_label_" + method);
        Exception e =
                Assertions.assertThrows(
                        Exception.class, () -> commitRestored(method, oneCheckpoint(info)));
        Assertions.assertTrue(e.getMessage().contains("no longer known"), e.getMessage());
    }

    /** Commits the transactions of a restored checkpoint the way the given engine route does. */
    private void commitRestored(String method, List<DorisAggregatedCommitInfo> checkpoint)
            throws IOException {
        if (RESTORE_COMMIT.equals(method)) {
            committer.restoreCommit(checkpoint);
        } else {
            committer.commit(checkpoint);
        }
    }

    /** Keeps the rows of the two methods apart in the shared table. */
    private static int keys(String method, int key) {
        return RESTORE_COMMIT.equals(method) ? key : key + 100;
    }

    /** A 2PC stream load of keys from..to, left pre-committed like a checkpoint's transaction. */
    private DorisCommitInfo preCommit(String label, int from, int to) throws Exception {
        StringBuilder rows = new StringBuilder();
        for (int k = from; k <= to; k++) {
            rows.append(k).append(",v").append(k).append('\n');
        }
        HttpPut put =
                new HttpPut(
                        String.format(
                                "http://%s/api/%s/%s/_stream_load", backend, DATABASE, TABLE));
        put.setHeader(
                HttpHeaders.AUTHORIZATION,
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        (USERNAME + ":" + PASSWORD)
                                                .getBytes(StandardCharsets.UTF_8)));
        put.setHeader(HttpHeaders.EXPECT, "100-continue");
        put.setHeader("label", label);
        put.setHeader("two_phase_commit", "true");
        put.setHeader("column_separator", ",");
        put.setEntity(new StringEntity(rows.toString(), StandardCharsets.UTF_8));
        try (CloseableHttpClient client = HttpClients.createDefault();
                CloseableHttpResponse response = client.execute(put)) {
            String body = EntityUtils.toString(response.getEntity());
            log.info("pre-commit {}: {}", label, body);
            Matcher matcher = TXN_ID.matcher(body);
            Assertions.assertTrue(matcher.find(), "no TxnId in " + body);
            Assertions.assertTrue(body.contains("\"Success\""), body);
            return new DorisCommitInfo(backend, DATABASE, Long.parseLong(matcher.group(1)), label);
        }
    }

    private int rowsBetween(int from, int to) throws Exception {
        try (Statement statement = jdbcConnection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                String.format(
                                        "SELECT COUNT(*) FROM %s.%s WHERE k BETWEEN %d AND %d",
                                        DATABASE, TABLE, from, to))) {
            resultSet.next();
            return resultSet.getInt(1);
        }
    }

    private static List<DorisAggregatedCommitInfo> oneCheckpoint(DorisCommitInfo commitInfo) {
        return Collections.singletonList(
                new DorisAggregatedCommitInfo(Collections.singletonList(commitInfo)));
    }
}
