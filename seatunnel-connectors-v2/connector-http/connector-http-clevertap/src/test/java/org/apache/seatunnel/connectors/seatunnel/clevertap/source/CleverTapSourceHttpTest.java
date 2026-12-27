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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.clevertap.source.config.CleverTapSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/** Runs the reader and the real HTTP client against a local stand-in for the CleverTap API. */
public class CleverTapSourceHttpTest {

    private static final String ACCOUNT = "TEST-ACCOUNT-ID";
    private static final String PASSCODE = "TEST-PASSCODE";

    private HttpServer server;
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private volatile boolean firstPageInProgress;

    @BeforeEach
    public void startServer() throws IOException {
        firstPageInProgress = true;
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/1/events.json", this::handle);
        server.start();
    }

    @AfterEach
    public void stopServer() {
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        String query = exchange.getRequestURI().getRawQuery();
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        requests.add(exchange.getRequestMethod() + " " + query + " " + body);
        boolean authorized =
                ACCOUNT.equals(exchange.getRequestHeaders().getFirst("X-CleverTap-Account-Id"))
                        && PASSCODE.equals(
                                exchange.getRequestHeaders().getFirst("X-CleverTap-Passcode"));
        if (!authorized) {
            reply(
                    exchange,
                    401,
                    "{\"status\":\"fail\",\"error\":\"Invalid credentials\",\"code\":401}");
        } else if ("POST".equals(exchange.getRequestMethod())) {
            reply(exchange, 200, "{\"status\":\"success\",\"cursor\":\"ab%2Fcd\"}");
        } else if ("cursor=ab%2Fcd".equals(query) && firstPageInProgress) {
            firstPageInProgress = false;
            reply(exchange, 202, "{\"status\":\"fail\",\"error\":\"in progress\",\"code\":2}");
        } else if ("cursor=ab%2Fcd".equals(query)) {
            reply(
                    exchange,
                    200,
                    "{\"status\":\"success\",\"next_cursor\":\"x/y+z=\",\"records\":[{\"ts\":1},{\"ts\":2}]}");
        } else if ("cursor=x%2Fy%2Bz%3D".equals(query)) {
            reply(exchange, 200, "{\"status\":\"success\",\"records\":[{\"ts\":3}]}");
        } else {
            reply(
                    exchange,
                    400,
                    "{\"status\":\"fail\",\"error\":\"Invalid cursor\",\"code\":4004}");
        }
    }

    private static void reply(HttpExchange exchange, int code, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private List<SeaTunnelRow> read(String passcode) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("base_url", "http://127.0.0.1:" + server.getAddress().getPort());
        options.put("account_id", ACCOUNT);
        options.put("passcode", passcode);
        options.put("event_name", "App Launched");
        options.put("from_date", 20240101);
        options.put("to_date", 20240131);
        options.put("batch_size", 2);
        CleverTapSourceParameter parameter = new CleverTapSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(options));

        CleverTapSourceReader reader =
                new CleverTapSourceReader(
                        parameter, new NoopContext(), new JsonTextDeserializationSchema());
        reader.setInProgressWaitMs(0);
        List<SeaTunnelRow> rows = new ArrayList<>();
        reader.open();
        try {
            reader.pollNext(
                    new Collector<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow record) {
                            rows.add(record);
                        }

                        @Override
                        public Object getCheckpointLock() {
                            return this;
                        }
                    });
        } finally {
            reader.close();
        }
        return rows;
    }

    @Test
    public void testReadAllPagesOverHttp() throws Exception {
        List<SeaTunnelRow> rows = read(PASSCODE);

        Assertions.assertEquals(3, rows.size());
        Assertions.assertEquals("{\"ts\":3}", rows.get(2).getField(0));
        Assertions.assertEquals(
                "POST batch_size=2 {\"event_name\":\"App Launched\",\"from\":20240101,\"to\":20240131}",
                requests.get(0));
        // cursor request, in-progress page, retried page, last page
        Assertions.assertEquals(4, requests.size());
        // a cursor CleverTap returns already escaped goes out unchanged; a raw one is escaped once
        Assertions.assertEquals("GET cursor=ab%2Fcd ", requests.get(1));
        Assertions.assertEquals("GET cursor=x%2Fy%2Bz%3D ", requests.get(3));
    }

    @Test
    public void testWrongPasscodeFailsWithoutLeakingIt() {
        HttpConnectorException e =
                Assertions.assertThrows(HttpConnectorException.class, () -> read("WRONG-PASSCODE"));

        Assertions.assertTrue(e.getMessage().contains("HTTP 401"));
        Assertions.assertFalse(e.getMessage().contains("WRONG-PASSCODE"));
        Assertions.assertEquals(1, requests.size());
    }

    private static final class JsonTextDeserializationSchema
            implements DeserializationSchema<SeaTunnelRow> {

        private final SeaTunnelRowType producedType =
                new SeaTunnelRowType(
                        new String[] {"json"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});

        @Override
        public SeaTunnelRow deserialize(byte[] message) {
            return new SeaTunnelRow(new Object[] {new String(message, StandardCharsets.UTF_8)});
        }

        @Override
        public SeaTunnelDataType<SeaTunnelRow> getProducedType() {
            return producedType;
        }
    }

    private static final class NoopContext extends SingleSplitReaderContext {

        private NoopContext() {
            super(null);
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void signalNoMoreElement() {}
    }
}
