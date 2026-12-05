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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.engine.protocol.ZetaJobProtocol;

import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.BasicAuthenticator;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.Authenticator;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ZetaRpcClientTest {

    private final AtomicLong activeJob = new AtomicLong(47);

    @Test
    void executesCommandsThroughAuthenticatedHttp() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String path = "/engine" + ZetaRpcClient.PATH;
        HttpContext context = server.createContext(path, this::query);
        context.setAuthenticator(
                new BasicAuthenticator("zeta") {
                    @Override
                    public boolean checkCredentials(String username, String password) {
                        return username.equals("client") && password.equals("test");
                    }
                });
        server.start();
        try {
            Authenticator credentials =
                    new Authenticator() {
                        @Override
                        protected PasswordAuthentication getPasswordAuthentication() {
                            return new PasswordAuthentication("client", "test".toCharArray());
                        }
                    };
            ZetaRpcClient client =
                    new ZetaRpcClient(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort() + path),
                            Duration.ofSeconds(5),
                            credentials);
            assertEquals("RUNNING", client.getJobStatus(47));
            assertEquals("UNKNOWABLE", client.getJobStatus(48));
            client.submitJob(48, new byte[] {'{', '}'});
            assertEquals("RUNNING", client.getJobStatus(48));
            client.cancelJob(48, false);
            assertEquals("UNKNOWABLE", client.getJobStatus(48));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void oldServerIsDetectedBeforeMutation() throws IOException {
        AtomicInteger posts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    if ("POST".equals(exchange.getRequestMethod())) {
                        posts.incrementAndGet();
                    }
                    exchange.sendResponseHeaders(404, -1);
                    exchange.close();
                });
        server.start();
        try {
            ZetaRpcClient client =
                    new ZetaRpcClient(
                            URI.create(
                                    "http://127.0.0.1:"
                                            + server.getAddress().getPort()
                                            + ZetaRpcClient.PATH),
                            Duration.ofSeconds(5));
            assertFalse(client.supportsProtocol());
            assertThrows(IOException.class, () -> client.submitJob(48, new byte[] {'{', '}'}));
            assertThrows(IOException.class, () -> client.cancelJob(48, true));
            assertEquals(0, posts.get());
        } finally {
            server.stop(0);
        }
    }

    private void query(HttpExchange exchange) throws IOException {
        try {
            if ("OPTIONS".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set(ZetaRpcClient.VERSION_HEADER, "1");
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            ZetaJobProtocol.Request message =
                    ZetaJobProtocol.readRequest(exchange.getRequestBody());
            exchange.getResponseHeaders().set("Content-Type", ZetaJobProtocol.MEDIA_TYPE);
            exchange.sendResponseHeaders(200, 0);
            long id = message.getJobId();
            switch (message.getCommand()) {
                case GET_JOB_STATUS:
                    ZetaJobProtocol.writeStatusResponse(
                            exchange.getResponseBody(),
                            id,
                            activeJob.get() == id ? "RUNNING" : "UNKNOWABLE");
                    return;
                case SUBMIT_JOB:
                    activeJob.set(id);
                    break;
                case CANCEL_JOB:
                    activeJob.compareAndSet(id, 0);
                    break;
                default:
                    throw new AssertionError(message.getCommand());
            }
            ZetaJobProtocol.writeAcknowledgment(
                    exchange.getResponseBody(), message.getCommand(), id);
        } finally {
            exchange.close();
        }
    }
}
