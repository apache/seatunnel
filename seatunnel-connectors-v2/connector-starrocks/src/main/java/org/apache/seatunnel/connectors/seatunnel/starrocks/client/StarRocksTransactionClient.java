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

import org.apache.http.client.methods.HttpPost;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/** StarRocks Stream Load transaction requests. Only a prepared label can be committed. */
public final class StarRocksTransactionClient {
    private static final String TRANSACTION_PATH = "/api/transaction/";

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
        post("begin", label);
    }

    void load(String label, byte[] data, Map<String, String> headers) throws IOException {
        headers.put("db", config.getDatabase());
        headers.put("table", config.getTable());
        checkResponse(
                "load", label, http.doHttpPut(host() + TRANSACTION_PATH + "load", data, headers));
    }

    void prepare(String label) throws IOException {
        post("prepare", label);
    }

    /** A lost commit response is safe only when the FE confirms a durable outcome. */
    public void commit(String label) throws IOException {
        try {
            post("commit", label);
        } catch (IOException | RuntimeException failure) {
            if (!isCommitted(label, failure)) {
                throw failure;
            }
        }
    }

    public void rollback(String label) throws IOException {
        post("rollback", label);
    }

    private boolean isCommitted(String label, Exception commitFailure) {
        try {
            String url = host() + "/api/" + config.getDatabase() + "/get_load_state?label=" + label;
            Map<String, Object> result =
                    http.doHttpGet(url, headers(label), config.getHttpSocketTimeout());
            Object state = result == null ? null : result.get("state");
            return "VISIBLE".equals(state) || "COMMITTED".equals(state);
        } catch (IOException | RuntimeException lookupFailure) {
            commitFailure.addSuppressed(lookupFailure);
            return false;
        }
    }

    private void post(String operation, String label) throws IOException {
        HttpPost post = new HttpPost(host() + TRANSACTION_PATH + operation);
        checkResponse(operation, label, http.executeStreamLoadRequest(post, headers(label)));
    }

    private String host() throws IOException {
        for (String node : config.getNodeUrls()) {
            String host = "http://" + node;
            if (http.tryHttpConnection(host)) {
                return host;
            }
        }
        throw new IOException(
                "No StarRocks FE available for " + config.getDatabase() + "." + config.getTable());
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
