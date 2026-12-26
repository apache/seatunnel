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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import java.io.Closeable;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

/** Runs after shading without parent fallback for connector or relocated third-party classes. */
class TestGoogleDrivePackagingIT {
    @Test
    void shadedArtifactLoadsFactoryAndBoundedHttp() throws Exception {
        Path artifact = Paths.get(System.getProperty("gdrive.jar"));
        Assertions.assertTrue(artifact.toFile().isFile(), "missing shaded artifact " + artifact);
        String own = "org.apache.seatunnel.connectors.seatunnel.google.drive.";
        String shaded = "org.apache.seatunnel.shade.google.drive.";
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/drive/v3/files/root-folder",
                exchange -> {
                    Assertions.assertEquals(
                            "Bearer packaged-token",
                            exchange.getRequestHeaders().getFirst("Authorization"));
                    byte[] body =
                            "{\"id\":\"root-folder\",\"mimeType\":\"application/vnd.google-apps.folder\",\"trashed\":false}"
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        try (URLClassLoader loader =
                new URLClassLoader(
                        new URL[] {artifact.toUri().toURL()}, getClass().getClassLoader()) {
                    @Override
                    protected Class<?> loadClass(String name, boolean resolve)
                            throws ClassNotFoundException {
                        if (!name.startsWith(own) && !name.startsWith(shaded)) {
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
            Class<?> credentialType =
                    loader.loadClass(shaded + "com.google.auth.oauth2.ServiceAccountCredentials");
            Assertions.assertEquals(
                    artifact.toUri().toURL(),
                    credentialType.getProtectionDomain().getCodeSource().getLocation());

            TableSourceFactory factory =
                    (TableSourceFactory)
                            loader.loadClass(own + "GoogleDriveSourceFactory")
                                    .getConstructor()
                                    .newInstance();
            Assertions.assertEquals("GoogleDrive", factory.factoryIdentifier());
            Map<String, Object> options = new LinkedHashMap<>();
            options.put("folder_id", "root-folder");
            options.put("api_endpoint", origin);
            Object source =
                    factory.createSource(
                                    new TableSourceFactoryContext(
                                            ReadonlyConfig.fromMap(options), loader))
                            .createSource();
            Assertions.assertEquals(
                    "GoogleDrive", source.getClass().getMethod("getPluginName").invoke(source));

            Class<?> configType = loader.loadClass(own + "GoogleDriveConfig");
            Constructor<?> configConstructor =
                    configType.getDeclaredConstructor(ReadonlyConfig.class);
            configConstructor.setAccessible(true);
            Object config = configConstructor.newInstance(ReadonlyConfig.fromMap(options));
            Class<?> transportType = loader.loadClass(own + "GoogleDriveHttpTransport");
            Constructor<?> transportConstructor = transportType.getDeclaredConstructor();
            transportConstructor.setAccessible(true);
            try (Closeable transport = (Closeable) transportConstructor.newInstance()) {
                Method get =
                        transportType.getDeclaredMethod(
                                "get", String.class, String.class, long.class);
                get.setAccessible(true);
                Object response =
                        get.invoke(
                                transport,
                                origin + "/drive/v3/files/root-folder",
                                "packaged-token",
                                1024L);
                java.lang.reflect.Field status = response.getClass().getDeclaredField("status");
                status.setAccessible(true);
                Assertions.assertEquals(200, status.getInt(response));
            }
        } finally {
            server.stop(0);
        }
    }
}
