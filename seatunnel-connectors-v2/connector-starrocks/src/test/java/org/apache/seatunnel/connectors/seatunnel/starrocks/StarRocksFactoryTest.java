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

package org.apache.seatunnel.connectors.seatunnel.starrocks;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.starrocks.sink.StarRocksSinkFactory;
import org.apache.seatunnel.connectors.seatunnel.starrocks.source.StarRocksSourceFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

class StarRocksFactoryTest {

    @Test
    void optionRule() {
        Assertions.assertTrue(
                new StarRocksSinkFactory()
                        .optionRule()
                        .getOptionalOptions()
                        .contains(StarRocksSinkOptions.SINK_ENABLE_2PC));
        StarRocksSourceFactory sourceFactory = new StarRocksSourceFactory();
        Assertions.assertNotNull(sourceFactory.optionRule());
        Assertions.assertTrue(
                sourceFactory
                        .optionRule()
                        .getOptionalOptions()
                        .contains(StarRocksSourceOptions.BE_HOST_PORT_MAPPING));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void registersCommitterAndSerializersOnlyWhen2pcIsEnabled(boolean enabled) throws IOException {
        Map<String, Object> options = new HashMap<>();
        options.put("nodeUrls", List.of("localhost:8030"));
        options.put("base-url", "jdbc:mysql://localhost:9030");
        options.put("database", "test");
        options.put("username", "root");
        options.put("password", "");
        if (enabled) {
            options.put("sink.enable-2pc", true);
        }
        TableSinkFactoryContext context =
                new TableSinkFactoryContext(
                        CatalogTableUtil.buildSimpleTextTable(),
                        ReadonlyConfig.fromMap(options),
                        getClass().getClassLoader());
        SeaTunnelSink<?, ?, ?, ?> sink =
                new StarRocksSinkFactory().createSink(context).createSink();
        Assertions.assertEquals(enabled, sink.createAggregatedCommitter().isPresent());
        Assertions.assertEquals(enabled, sink.getCommitInfoSerializer().isPresent());
        Assertions.assertEquals(enabled, sink.getAggregatedCommitInfoSerializer().isPresent());
        if (enabled) {
            Assertions.assertDoesNotThrow(() -> sink.createAggregatedCommitter().get().abort(null));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void abortAttemptsAllLabelsEvenWhenFirstRollbackFails() throws Exception {
        List<String> rolledBack = new CopyOnWriteArrayList<>();
        HttpServer fe = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fe.createContext(
                "/api/transaction/rollback",
                exchange -> {
                    String label = exchange.getRequestHeaders().getFirst("label");
                    rolledBack.add(label);
                    byte[] body =
                            ("label-1".equals(label)
                                            ? "{\"Status\":\"TXN_NOT_EXISTS\",\"Label\":\""
                                                    + label
                                                    + "\"}"
                                            : "{\"Status\":\"OK\",\"Label\":\"" + label + "\"}")
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(body);
                    }
                });
        fe.createContext(
                "/",
                exchange -> {
                    exchange.sendResponseHeaders(200, -1);
                    exchange.close();
                });
        fe.start();
        try {
            Map<String, Object> options = new HashMap<>();
            options.put("nodeUrls", List.of("127.0.0.1:" + fe.getAddress().getPort()));
            options.put("base-url", "jdbc:mysql://localhost:9030");
            options.put("database", "test");
            options.put("username", "root");
            options.put("password", "");
            options.put("sink.enable-2pc", true);
            TableSinkFactoryContext context =
                    new TableSinkFactoryContext(
                            CatalogTableUtil.buildSimpleTextTable(),
                            ReadonlyConfig.fromMap(options),
                            getClass().getClassLoader());
            SeaTunnelSink<?, ?, ?, ?> sink =
                    new StarRocksSinkFactory().createSink(context).createSink();
            SinkAggregatedCommitter<String, String[]> committer =
                    (SinkAggregatedCommitter<String, String[]>)
                            sink.createAggregatedCommitter().get();
            String[] labels = committer.combine(Arrays.asList("label-1", "label-2"));
            Assertions.assertThrows(
                    IOException.class, () -> committer.abort(Collections.singletonList(labels)));
            Assertions.assertEquals(Arrays.asList("label-1", "label-2"), rolledBack);
        } finally {
            fe.stop(0);
        }
    }
}
