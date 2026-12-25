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

package org.apache.seatunnel.e2e.connector.quickbooks;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

public class QuickBooksIT extends TestSuiteBase implements TestResource {

    private static HttpServer httpServer;
    private static int serverPort;

    @BeforeAll
    @Override
    public void startUp() throws IOException {
        httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverPort = httpServer.getAddress().getPort();
        Testcontainers.exposeHostPorts(serverPort);

        httpServer.createContext(
                "/v3/company/123/query",
                exchange -> {
                    String query = exchange.getRequestURI().getQuery().replace('+', ' ');
                    String invoices;
                    if ("query=SELECT * FROM Invoice ORDERBY TxnDate ASC, Id ASC STARTPOSITION 1 MAXRESULTS 2"
                            .equals(query)) {
                        invoices =
                                "[{\"Id\":\"1\",\"TotalAmt\":12.34},{\"Id\":\"2\",\"TotalAmt\":0}]";
                    } else if ("query=SELECT * FROM Invoice ORDERBY TxnDate ASC, Id ASC STARTPOSITION 3 MAXRESULTS 2"
                            .equals(query)) {
                        invoices =
                                "[{\"Id\":\"3\",\"TotalAmt\":0.000001,\"TxnDate\":\"2026-01-02\"}]";
                    } else {
                        exchange.sendResponseHeaders(400, -1);
                        exchange.close();
                        return;
                    }
                    byte[] bytes =
                            ("{\"QueryResponse\":{\"Invoice\":" + invoices + "}}")
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, bytes.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(bytes);
                    }
                });

        httpServer.start();
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (httpServer != null) {
            httpServer.stop(0);
        }
    }

    @TestTemplate
    public void testQuickBooksSourceE2E(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/quickbooks_source_to_assert.conf",
                        Collections.singletonList("quickbooks.test.port=" + serverPort));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }
}
