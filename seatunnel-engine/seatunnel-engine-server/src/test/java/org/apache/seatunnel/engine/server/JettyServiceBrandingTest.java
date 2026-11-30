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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;
import org.apache.seatunnel.shade.org.eclipse.jetty.server.ServerConnector;
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.ServletContextHandler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

/** The branding folder is served read-only at /branding/ and nothing else in config/ is exposed. */
class JettyServiceBrandingTest {

    @TempDir File configDir;

    private Server server;
    private int port;

    @BeforeEach
    void startServer() throws Exception {
        File branding = new File(configDir, "branding");
        Assertions.assertTrue(branding.mkdirs());
        Files.write(
                new File(branding, "branding.json").toPath(),
                "{\"token\":{\"brandAppName\":\"Acme\"}}".getBytes(StandardCharsets.UTF_8));
        Files.write(
                new File(branding, "logo.svg").toPath(),
                "<svg xmlns=\"http://www.w3.org/2000/svg\"/>".getBytes(StandardCharsets.UTF_8));
        Files.write(
                new File(configDir, "seatunnel.yaml").toPath(),
                "secret: value".getBytes(StandardCharsets.UTF_8));

        server = new Server();
        ServerConnector connector = new ServerConnector(server);
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        context.addServlet(JettyService.createBrandingServlet(configDir), "/branding/*");
        server.setHandler(context);
        server.start();
        port = connector.getLocalPort();
    }

    @AfterEach
    void stopServer() throws Exception {
        server.stop();
    }

    private HttpURLConnection get(String path) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection) new URL("http://127.0.0.1:" + port + path).openConnection();
        connection.setInstanceFollowRedirects(false);
        return connection;
    }

    @Test
    void shouldServeBrandingJsonWithoutCaching() throws IOException {
        HttpURLConnection connection = get("/branding/branding.json");

        Assertions.assertEquals(200, connection.getResponseCode());
        Assertions.assertEquals("no-cache", connection.getHeaderField("Cache-Control"));
        String body =
                new String(connection.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        Assertions.assertTrue(body.contains("\"brandAppName\":\"Acme\""));
    }

    @Test
    void shouldServeLogoFiles() throws IOException {
        HttpURLConnection connection = get("/branding/logo.svg");

        Assertions.assertEquals(200, connection.getResponseCode());
        Assertions.assertTrue(connection.getContentType().contains("svg"));
    }

    @Test
    void shouldNotExposeOtherConfigFilesOrDirectoryListings() throws IOException {
        Assertions.assertEquals(404, get("/seatunnel.yaml").getResponseCode());
        Assertions.assertEquals(404, get("/branding/../seatunnel.yaml").getResponseCode());
        Assertions.assertEquals(404, get("/branding/%2e%2e/seatunnel.yaml").getResponseCode());
        Assertions.assertNotEquals(200, get("/branding/").getResponseCode());
    }

    @Test
    void shouldServeThroughASymlinkedHomeDirectory() throws Exception {
        File link = new File(Files.createTempDirectory("st-home-link").toFile(), "config");
        Files.createSymbolicLink(link.toPath(), configDir.toPath());
        Server other = new Server();
        ServerConnector connector = new ServerConnector(other);
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        other.addConnector(connector);
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.addServlet(JettyService.createBrandingServlet(link), "/branding/*");
        other.setHandler(context);
        other.start();
        try {
            HttpURLConnection connection =
                    (HttpURLConnection)
                            new URL(
                                            "http://127.0.0.1:"
                                                    + connector.getLocalPort()
                                                    + "/branding/branding.json")
                                    .openConnection();
            Assertions.assertEquals(200, connection.getResponseCode());
        } finally {
            other.stop();
            Files.delete(link.toPath());
            Files.delete(link.getParentFile().toPath());
        }
    }

    @Test
    void shouldAnswerNotFoundWhenThereIsNoBrandingFolder() throws Exception {
        File emptyConfig = Files.createTempDirectory(configDir.toPath(), "empty").toFile();
        Server other = new Server();
        ServerConnector connector = new ServerConnector(other);
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        other.addConnector(connector);
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.addServlet(JettyService.createBrandingServlet(emptyConfig), "/branding/*");
        other.setHandler(context);
        other.start();
        try {
            HttpURLConnection connection =
                    (HttpURLConnection)
                            new URL(
                                            "http://127.0.0.1:"
                                                    + connector.getLocalPort()
                                                    + "/branding/branding.json")
                                    .openConnection();
            Assertions.assertEquals(404, connection.getResponseCode());
        } finally {
            other.stop();
        }
    }
}
