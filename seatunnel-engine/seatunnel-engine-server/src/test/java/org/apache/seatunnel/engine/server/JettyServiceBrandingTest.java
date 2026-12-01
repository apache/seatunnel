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
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.FilterHolder;
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.ServletContextHandler;

import org.apache.seatunnel.engine.server.rest.filter.BrandingAssetFilter;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.servlet.DispatcherType;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;

/**
 * The branding folder is served read-only at /branding/. Only branding.json and images are served,
 * and nothing else in config/ is reachable. (The same route inside the full Zeta HTTP service, with
 * Basic Auth and a context path, is covered by BrandingRouteTest.)
 */
class JettyServiceBrandingTest {

    @TempDir File configDir;

    private final List<Server> servers = new ArrayList<>();
    private int port;

    @BeforeEach
    void prepareConfigDirectory() throws Exception {
        File branding = new File(configDir, "branding");
        Assertions.assertTrue(new File(branding, "sub").mkdirs());
        write(new File(branding, "branding.json"), "{\"token\":{\"brandAppName\":\"Acme\"}}");
        write(new File(branding, "logo.svg"), "<svg xmlns=\"http://www.w3.org/2000/svg\"/>");
        write(new File(branding, "sub/nested.png"), "png");
        write(new File(branding, "page.html"), "<script>alert(1)</script>");
        write(new File(branding, "app.js"), "alert(1)");
        write(new File(branding, "other.json"), "{}");
        write(new File(branding, ".hidden.png"), "secret");
        write(new File(configDir, "seatunnel.yaml"), "secret: value");
        port = start(configDir);
    }

    @AfterEach
    void stopServers() throws Exception {
        for (Server server : servers) {
            server.stop();
        }
    }

    private static void write(File file, String content) throws IOException {
        Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
    }

    private int start(File config) throws Exception {
        Server server = new Server();
        ServerConnector connector = new ServerConnector(server);
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        context.addFilter(
                new FilterHolder(new BrandingAssetFilter()),
                "/branding/*",
                EnumSet.of(DispatcherType.REQUEST));
        context.addServlet(JettyService.createBrandingServlet(config), "/branding/*");
        server.setHandler(context);
        server.start();
        servers.add(server);
        return connector.getLocalPort();
    }

    private static HttpURLConnection get(int port, String path) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection) new URL("http://127.0.0.1:" + port + path).openConnection();
        connection.setInstanceFollowRedirects(false);
        return connection;
    }

    @Test
    void shouldServeBrandingJsonWithoutCachingAndWithSafetyHeaders() throws IOException {
        HttpURLConnection connection = get(port, "/branding/branding.json");

        Assertions.assertEquals(200, connection.getResponseCode());
        Assertions.assertEquals("no-cache", connection.getHeaderField("Cache-Control"));
        Assertions.assertEquals("nosniff", connection.getHeaderField("X-Content-Type-Options"));
        Assertions.assertTrue(
                connection.getHeaderField("Content-Security-Policy").contains("sandbox"));
        String body =
                new String(connection.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        Assertions.assertTrue(body.contains("\"brandAppName\":\"Acme\""));
    }

    @Test
    void shouldServeImagesIncludingNestedOnes() throws IOException {
        HttpURLConnection logo = get(port, "/branding/logo.svg");
        Assertions.assertEquals(200, logo.getResponseCode());
        Assertions.assertTrue(logo.getContentType().contains("svg"));

        Assertions.assertEquals(200, get(port, "/branding/sub/nested.png").getResponseCode());
    }

    @Test
    void shouldNotServeActiveDocumentsOtherJsonOrHiddenFiles() throws IOException {
        Assertions.assertEquals(404, get(port, "/branding/page.html").getResponseCode());
        Assertions.assertEquals(404, get(port, "/branding/app.js").getResponseCode());
        Assertions.assertEquals(404, get(port, "/branding/other.json").getResponseCode());
        Assertions.assertEquals(404, get(port, "/branding/.hidden.png").getResponseCode());
    }

    @Test
    void shouldNotExposeOtherConfigFilesOrDirectoryListings() throws IOException {
        Assertions.assertEquals(404, get(port, "/seatunnel.yaml").getResponseCode());
        Assertions.assertEquals(404, get(port, "/branding/../seatunnel.yaml").getResponseCode());
        Assertions.assertEquals(
                404, get(port, "/branding/%2e%2e/seatunnel.yaml").getResponseCode());
        Assertions.assertEquals(
                404, get(port, "/branding/sub/../../seatunnel.yaml").getResponseCode());
        Assertions.assertEquals(404, get(port, "/branding/").getResponseCode());
        Assertions.assertEquals(404, get(port, "/branding/sub/").getResponseCode());
    }

    @Test
    void shouldServeThroughASymlinkedHomeDirectory() throws Exception {
        File link = new File(Files.createTempDirectory("st-home-link").toFile(), "config");
        try {
            Files.createSymbolicLink(link.toPath(), configDir.toPath());
        } catch (IOException | UnsupportedOperationException | SecurityException e) {
            Assumptions.assumeTrue(false, "this system cannot create symbolic links: " + e);
        }
        try {
            Assertions.assertEquals(
                    200, get(start(link), "/branding/branding.json").getResponseCode());
        } finally {
            Files.delete(link.toPath());
            Files.delete(link.getParentFile().toPath());
        }
    }

    @Test
    void shouldAnswerNotFoundWhenThereIsNoBrandingFolder() throws Exception {
        File emptyConfig = Files.createTempDirectory(configDir.toPath(), "empty").toFile();

        Assertions.assertEquals(
                404, get(start(emptyConfig), "/branding/branding.json").getResponseCode());
    }

    @Test
    void shouldPickUpABrandingFolderCreatedAfterStartup() throws Exception {
        File lateConfig = Files.createTempDirectory(configDir.toPath(), "late").toFile();
        int latePort = start(lateConfig);
        Assertions.assertEquals(404, get(latePort, "/branding/branding.json").getResponseCode());

        File branding = new File(lateConfig, "branding");
        Assertions.assertTrue(branding.mkdirs());
        write(new File(branding, "branding.json"), "{}");

        Assertions.assertEquals(200, get(latePort, "/branding/branding.json").getResponseCode());
    }

    @Test
    void shouldOnlyAllowTheConfigFileAndImages() {
        Assertions.assertTrue(BrandingAssetFilter.isAllowed("/branding.json"));
        Assertions.assertTrue(BrandingAssetFilter.isAllowed("/BRANDING.JSON"));
        for (String ok :
                new String[] {
                    "/a.png", "/a.JPG", "/a.jpeg", "/a.gif", "/a.webp", "/a.ico", "/s/a.svg"
                }) {
            Assertions.assertTrue(BrandingAssetFilter.isAllowed(ok), ok);
        }
        for (String bad :
                new String[] {
                    null,
                    "",
                    "/",
                    "/a",
                    "/a.html",
                    "/a.htm",
                    "/a.js",
                    "/a.xml",
                    "/a.json",
                    "/a.svg.html",
                    "/.png",
                    "/.hidden/a.png",
                    "/../a.png",
                    "/a/./b.png",
                    "/dir.png/"
                }) {
            Assertions.assertFalse(BrandingAssetFilter.isAllowed(bad), String.valueOf(bad));
        }
    }
}
