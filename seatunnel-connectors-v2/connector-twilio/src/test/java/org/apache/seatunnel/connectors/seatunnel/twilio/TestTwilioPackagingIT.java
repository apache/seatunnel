/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.twilio;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs after package, loading the connector from the built artifact without parent-classloader
 * fallback for connector classes, and proving the factory and the authenticated transport are
 * usable from that isolated loader: the packaged transport sends the Basic header and the server
 * accepts the request.
 */
class TestTwilioPackagingIT {
    private HttpServer server;
    private final AtomicReference<String> seenAuthorization = new AtomicReference<>();

    private static final String SID = "AC00000000000000000000000000000000";

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/2010-04-01/Accounts/",
                exchange -> {
                    try {
                        seenAuthorization.set(
                                exchange.getRequestHeaders().getFirst("Authorization"));
                        byte[] page =
                                "{\"messages\":[],\"next_page_uri\":null}"
                                        .getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().set("Content-Type", "application/json");
                        exchange.sendResponseHeaders(200, page.length);
                        exchange.getResponseBody().write(page);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void packagedArtifactLoadsFactoryAndAuthenticatedTransport() throws Exception {
        Path artifact = Paths.get(System.getProperty("twilio.jar"));
        String own = "org.apache.seatunnel.connectors.seatunnel.twilio.";
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();

        try (URLClassLoader loader =
                new URLClassLoader(
                        new URL[] {artifact.toUri().toURL()}, getClass().getClassLoader()) {
                    @Override
                    protected Class<?> loadClass(String name, boolean resolve)
                            throws ClassNotFoundException {
                        if (!name.startsWith(own)) {
                            return super.loadClass(name, resolve);
                        }
                        synchronized (getClassLoadingLock(name)) {
                            Class<?> type = findLoadedClass(name);
                            if (type == null) {
                                type = findClass(name);
                            }
                            if (resolve) {
                                resolveClass(type);
                            }
                            return type;
                        }
                    }
                }) {
            Map<String, Object> options = TwilioSourceReaderTest.options("messages", "2024-01-02");
            options.put("base_url", origin);
            // The packaging shim serves plain http, like the e2e mock container.
            options.put("allow_insecure_url", true);
            options.put("account_sid", SID);
            options.put("auth_token", "packaged-token");
            ReadonlyConfig config = ReadonlyConfig.fromMap(options);

            TableSourceFactory factory =
                    (TableSourceFactory)
                            loader.loadClass(own + "TwilioSourceFactory")
                                    .getConstructor()
                                    .newInstance();
            Assertions.assertEquals("Twilio", factory.factoryIdentifier());
            Assertions.assertEquals(
                    "Twilio",
                    factory.createSource(new TableSourceFactoryContext(config, loader))
                            .createSource()
                            .getPluginName());

            Class<?> configType = loader.loadClass(own + "TwilioConfig");
            Constructor<?> configConstructor =
                    configType.getDeclaredConstructor(ReadonlyConfig.class);
            configConstructor.setAccessible(true);
            Object parsed = configConstructor.newInstance(config);

            Class<?> transportType = loader.loadClass(own + "TwilioHttpTransport");
            Constructor<?> transportConstructor = transportType.getDeclaredConstructor(configType);
            transportConstructor.setAccessible(true);
            Object transport = transportConstructor.newInstance(parsed);
            try {
                Method get = transportType.getDeclaredMethod("get", String.class);
                get.setAccessible(true);
                Object response =
                        get.invoke(
                                transport,
                                "/2010-04-01/Accounts/" + SID + "/Messages.json?PageSize=2");
                Field status = response.getClass().getDeclaredField("status");
                status.setAccessible(true);
                Assertions.assertEquals(200, status.getInt(response));
                Assertions.assertEquals(
                        "Basic "
                                + Base64.getEncoder()
                                        .encodeToString(
                                                (SID + ":packaged-token")
                                                        .getBytes(StandardCharsets.UTF_8)),
                        seenAuthorization.get(),
                        "the packaged transport sends the HTTP Basic header");
            } finally {
                ((Closeable) transport).close();
            }
        }
    }
}
