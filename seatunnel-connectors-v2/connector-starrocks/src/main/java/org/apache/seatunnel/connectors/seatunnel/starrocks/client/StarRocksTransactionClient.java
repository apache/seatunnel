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

package org.apache.seatunnel.connectors.seatunnel.starrocks.client;

import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SinkConfig;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSinkOptions;

import org.apache.http.client.methods.HttpPost;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** StarRocks Stream Load transaction requests. Only a prepared label can be committed. */
public final class StarRocksTransactionClient {
    private static final String TRANSACTION_PATH = "/api/transaction/";
    static final int MAX_CONNECT_TIMEOUT_MS = 5_000;

    private final SinkConfig config;
    private final HttpHelper http;

    public StarRocksTransactionClient(SinkConfig config) {
        this(config, new HttpHelper(config));
    }

    StarRocksTransactionClient(SinkConfig config, HttpHelper http) {
        this.config = config;
        this.http = http;
    }

    void begin(String label) throws IOException {
        postSingleAttempt("begin", label, startDeadlineNanos());
    }

    void load(String label, byte[] data, Map<String, String> headers) throws IOException {
        long deadlineNanos = startDeadlineNanos();
        String host = selectHost(deadlineNanos, "load", label);
        headers.put("db", config.getDatabase());
        headers.put("table", config.getTable());
        int remainingMs = remainingBudgetMs(deadlineNanos, "load", label);
        int connectMs = Math.min(MAX_CONNECT_TIMEOUT_MS, remainingMs);
        checkResponse(
                "load",
                label,
                http.doHttpPut(
                        host + TRANSACTION_PATH + "load", data, headers, connectMs, remainingMs));
    }

    void prepare(String label) throws IOException {
        postSingleAttempt("prepare", label, startDeadlineNanos());
    }

    /** A lost commit response is safe only when the FE confirms a durable outcome. */
    public void commit(String label) throws IOException {
        long deadlineNanos = startDeadlineNanos();
        List<String> nodes = requireNodes();
        Exception lastFailure = null;
        for (int i = 0; i < nodes.size(); i++) {
            int remainingMs = remainingBudgetMs(deadlineNanos, "commit", label);
            int probeTimeoutMs = connectTimeoutMs(remainingMs, nodes.size() - i);
            String host = "http://" + nodes.get(i);
            if (!http.tryHttpConnection(host, probeTimeoutMs)) {
                continue;
            }
            remainingMs = remainingBudgetMs(deadlineNanos, "commit", label);
            int remainingNodes = nodes.size() - i;
            int connectMs = connectTimeoutMs(remainingMs, remainingNodes);
            int readMs = readTimeoutMs(remainingMs, remainingNodes);
            try {
                HttpPost post = new HttpPost(host + TRANSACTION_PATH + "commit");
                checkResponse(
                        "commit",
                        label,
                        http.executeStreamLoadRequest(post, headers(label), connectMs, readMs));
                return;
            } catch (IOException | RuntimeException failure) {
                LoadStateOutcome outcome = lookupLoadState(label, failure, deadlineNanos, i);
                if (outcome == LoadStateOutcome.COMMITTED) {
                    return;
                }
                if (outcome == LoadStateOutcome.ABORTED) {
                    rethrow(failure);
                }
                lastFailure = recordFailure(lastFailure, failure);
            }
        }
        rethrowFailure("commit", label, lastFailure);
    }

    public void rollback(String label) throws IOException {
        long deadlineNanos = startDeadlineNanos();
        List<String> nodes = requireNodes();
        Exception lastFailure = null;
        for (int i = 0; i < nodes.size(); i++) {
            int remainingMs = remainingBudgetMs(deadlineNanos, "rollback", label);
            int probeTimeoutMs = connectTimeoutMs(remainingMs, nodes.size() - i);
            String host = "http://" + nodes.get(i);
            if (!http.tryHttpConnection(host, probeTimeoutMs)) {
                continue;
            }
            remainingMs = remainingBudgetMs(deadlineNanos, "rollback", label);
            int remainingNodes = nodes.size() - i;
            int connectMs = connectTimeoutMs(remainingMs, remainingNodes);
            int readMs = readTimeoutMs(remainingMs, remainingNodes);
            try {
                HttpPost post = new HttpPost(host + TRANSACTION_PATH + "rollback");
                checkResponse(
                        "rollback",
                        label,
                        http.executeStreamLoadRequest(post, headers(label), connectMs, readMs));
                return;
            } catch (IOException | RuntimeException failure) {
                lastFailure = recordFailure(lastFailure, failure);
            }
        }
        rethrowFailure("rollback", label, lastFailure);
    }

    private enum LoadStateOutcome {
        COMMITTED,
        ABORTED,
        INDETERMINATE
    }

    private LoadStateOutcome lookupLoadState(
            String label, Exception commitFailure, long deadlineNanos, int failedNodeIndex) {
        List<String> nodes = config.getNodeUrls();
        if (nodes == null || nodes.isEmpty()) {
            return LoadStateOutcome.INDETERMINATE;
        }
        int totalNodes = nodes.size();
        for (int offset = 0; offset < totalNodes; offset++) {
            // Query healthy sibling FEs before retrying the FE whose commit request just failed.
            int nodeIndex = (failedNodeIndex + 1 + offset) % totalNodes;
            long remainingMsLong = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMsLong <= 0) {
                return LoadStateOutcome.INDETERMINATE;
            }
            int remainingMs = (int) Math.min(Integer.MAX_VALUE, remainingMsLong);
            int remainingNodes = totalNodes - offset;
            int connectMs = connectTimeoutMs(remainingMs, remainingNodes);
            int readMs = readTimeoutMs(remainingMs, remainingNodes);
            String host = "http://" + nodes.get(nodeIndex);
            if (nodeIndex != failedNodeIndex && !http.tryHttpConnection(host, connectMs)) {
                continue;
            }
            try {
                String url =
                        host + "/api/" + config.getDatabase() + "/get_load_state?label=" + label;
                Map<String, Object> result = http.doHttpGet(url, headers(label), connectMs, readMs);
                Object state = result == null ? null : result.get("state");
                if ("VISIBLE".equals(state) || "COMMITTED".equals(state)) {
                    return LoadStateOutcome.COMMITTED;
                }
                if ("ABORTED".equals(state)) {
                    return LoadStateOutcome.ABORTED;
                }
                if (state != null) {
                    return LoadStateOutcome.INDETERMINATE;
                }
            } catch (IOException | RuntimeException lookupFailure) {
                commitFailure.addSuppressed(lookupFailure);
            }
        }
        return LoadStateOutcome.INDETERMINATE;
    }

    private void postSingleAttempt(String operation, String label, long deadlineNanos)
            throws IOException {
        String host = selectHost(deadlineNanos, operation, label);
        int remainingMs = remainingBudgetMs(deadlineNanos, operation, label);
        int connectMs = Math.min(MAX_CONNECT_TIMEOUT_MS, remainingMs);
        HttpPost post = new HttpPost(host + TRANSACTION_PATH + operation);
        checkResponse(
                operation,
                label,
                http.executeStreamLoadRequest(post, headers(label), connectMs, remainingMs));
    }

    private String selectHost(long deadlineNanos, String operation, String label)
            throws IOException {
        List<String> nodes = requireNodes();
        for (int i = 0; i < nodes.size(); i++) {
            int remainingMs = remainingBudgetMs(deadlineNanos, operation, label);
            int probeTimeoutMs = connectTimeoutMs(remainingMs, nodes.size() - i);
            String host = "http://" + nodes.get(i);
            if (http.tryHttpConnection(host, probeTimeoutMs)) {
                return host;
            }
        }
        throw new IOException(
                String.format(
                        "No StarRocks FE available for %s.%s (label %s) within %d ms",
                        config.getDatabase(), config.getTable(), label, operationTimeoutMs()));
    }

    private List<String> requireNodes() throws IOException {
        List<String> nodes = config.getNodeUrls();
        if (nodes == null || nodes.isEmpty()) {
            throw new IOException(
                    "No StarRocks FE configured for "
                            + config.getDatabase()
                            + "."
                            + config.getTable());
        }
        return nodes;
    }

    private int operationTimeoutMs() {
        int configured = config.getHttpSocketTimeout();
        return configured > 0
                ? configured
                : StarRocksSinkOptions.HTTP_SOCKET_TIMEOUT_MS.defaultValue();
    }

    private long startDeadlineNanos() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(operationTimeoutMs());
    }

    private int remainingBudgetMs(long deadlineNanos, String operation, String label)
            throws IOException {
        long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
        if (remainingMs <= 0) {
            throw new IOException(
                    String.format(
                            "StarRocks transaction %s timed out for %s.%s (label %s) after %d ms",
                            operation,
                            config.getDatabase(),
                            config.getTable(),
                            label,
                            operationTimeoutMs()));
        }
        return (int) Math.min(Integer.MAX_VALUE, remainingMs);
    }

    private static int connectTimeoutMs(int remainingMs, int remainingNodes) {
        // Reserve budget across remaining frontends plus the request itself so one stalled FE
        // cannot consume the entire deadline before a healthy FE is reached.
        int fairShareMs = Math.max(1, remainingMs / Math.max(1, remainingNodes + 1));
        return Math.min(MAX_CONNECT_TIMEOUT_MS, fairShareMs);
    }

    private static int readTimeoutMs(int remainingMs, int remainingNodes) {
        return Math.max(1, remainingMs / Math.max(1, remainingNodes));
    }

    private static Exception recordFailure(Exception previous, Exception current) {
        if (previous != null) {
            current.addSuppressed(previous);
        }
        return current;
    }

    private void rethrowFailure(String operation, String label, Exception lastFailure)
            throws IOException {
        if (lastFailure != null) {
            rethrow(lastFailure);
        }
        throw new IOException(
                String.format(
                        "No StarRocks FE available for %s.%s (%s label %s) within %d ms",
                        config.getDatabase(),
                        config.getTable(),
                        operation,
                        label,
                        operationTimeoutMs()));
    }

    private static void rethrow(Exception failure) throws IOException {
        if (failure instanceof IOException) {
            throw (IOException) failure;
        }
        if (failure instanceof RuntimeException) {
            throw (RuntimeException) failure;
        }
        throw new IOException(failure);
    }

    private Map<String, String> headers(String label) {
        Map<String, String> headers = new HashMap<>();
        config.getStreamLoadProps()
                .forEach((key, value) -> headers.put(key, String.valueOf(value)));
        headers.put(
                "Authorization",
                StarRocksStreamLoadVisitor.getBasicAuthHeader(
                        config.getUsername(), config.getPassword()));
        headers.put("db", config.getDatabase());
        headers.put("table", config.getTable());
        headers.put("label", label);
        headers.put("Expect", "100-continue");
        return headers;
    }

    private void checkResponse(String operation, String label, Map<String, Object> result)
            throws IOException {
        if (result == null
                || !"OK".equals(result.get("Status"))
                || !label.equals(result.get("Label"))) {
            throw new IOException(
                    String.format(
                            "StarRocks transaction %s failed for %s.%s (label %s): %s",
                            operation, config.getDatabase(), config.getTable(), label, result));
        }
    }
}
