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

package org.apache.seatunnel.connectors.seatunnel.openai;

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
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs after package, loading the connector from the built artifact without parent-classloader
 * fallback for connector classes, and proving the factory and the Bearer transport are usable from
 * that isolated loader: the packaged transport sends the Authorization header and the server
 * accepts the request.
 */
class TestOpenAIPackagingIT {
    private HttpServer server;
    private final AtomicReference<String> seenPath = new AtomicReference<>();
    private final AtomicReference<String> seenAuthorization = new AtomicReference<>();

    private static final String API_KEY = "sk-000000000000000000000000000000000000000000000000";

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v1/files",
                exchange -> {
                    try {
                        seenPath.set(exchange.getRequestURI().toString());
                        seenAuthorization.set(
                                exchange.getRequestHeaders().getFirst("Authorization"));
                        byte[] page =
                                ("{\"object\":\"list\",\"data\":[],\"first_id\":null,"
                                                + "\"last_id\":null,\"has_more\":false}")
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
    void packagedArtifactLoadsFactoryAndBearerTransport() throws Exception {
        Path artifact = Paths.get(System.getProperty("openai.jar"));
        String own = "org.apache.seatunnel.connectors.seatunnel.openai.";
        String origin = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";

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
            Map<String, Object> options = OpenAISourceReaderTest.filesOptions();
            options.put("base_url", origin);
            options.put("allow_insecure_url", true);
            options.put("api_key", API_KEY);
            ReadonlyConfig config = ReadonlyConfig.fromMap(options);

            TableSourceFactory factory =
                    (TableSourceFactory)
                            loader.loadClass(own + "OpenAISourceFactory")
                                    .getConstructor()
                                    .newInstance();
            Assertions.assertEquals("OpenAI", factory.factoryIdentifier());
            Assertions.assertEquals(
                    "OpenAI",
                    factory.createSource(new TableSourceFactoryContext(config, loader))
                            .createSource()
                            .getPluginName());

            Class<?> configType = loader.loadClass(own + "OpenAIConfig");
            Constructor<?> configConstructor =
                    configType.getDeclaredConstructor(ReadonlyConfig.class);
            configConstructor.setAccessible(true);
            Object parsed = configConstructor.newInstance(config);

            Class<?> transportType = loader.loadClass(own + "OpenAIHttpTransport");
            Constructor<?> transportConstructor = transportType.getDeclaredConstructor(configType);
            transportConstructor.setAccessible(true);
            Object transport = transportConstructor.newInstance(parsed);
            try {
                Method get = transportType.getDeclaredMethod("get", String.class);
                get.setAccessible(true);
                Object response = get.invoke(transport, "/files?limit=2&order=desc");
                Field status = response.getClass().getDeclaredField("status");
                status.setAccessible(true);
                Assertions.assertEquals(200, status.getInt(response));
                Assertions.assertEquals(
                        "Bearer " + API_KEY,
                        seenAuthorization.get(),
                        "the packaged transport authenticates with the Bearer header");
                Assertions.assertFalse(
                        seenPath.get().contains("sk-"), "the API key never joins the request URL");
                Assertions.assertEquals(
                        "/v1/files?limit=2&order=desc",
                        seenPath.get(),
                        "the packaged transport sends the documented request shape");
            } finally {
                ((Closeable) transport).close();
            }
        }
    }
}
