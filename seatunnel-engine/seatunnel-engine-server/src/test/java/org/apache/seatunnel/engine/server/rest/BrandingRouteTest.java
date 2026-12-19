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

package org.apache.seatunnel.engine.server.rest;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelProperties;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Base64;

/**
 * The branding route inside the real Zeta HTTP service: Basic Auth on, a non-root context path, the
 * Web UI's default servlet registered, and the config directory resolved from seatunnel.home.
 */
public class BrandingRouteTest extends AbstractSeaTunnelServerTest<BrandingRouteTest> {

    private static final String CONTEXT = "/console";
    private static final String USER = "admin";
    private static final String PASSWORD = "branding-test-pass";
    private static final String HOME_PROPERTY = SeaTunnelProperties.SEATUNNEL_HOME.getName();

    private static final int HTTP_PORT = TestUtils.getAvailablePort(100);

    private static String previousHome;
    private static File home;

    @BeforeAll
    @Override
    public void before() {
        try {
            home = Files.createTempDirectory("seatunnel-home").toFile();
            File branding = new File(home, "config/branding");
            Assertions.assertTrue(new File(branding, "sub").mkdirs());
            write(new File(branding, "branding.json"), "{\"token\":{\"brandAppName\":\"Acme\"}}");
            write(new File(branding, "logo.svg"), "<svg xmlns=\"http://www.w3.org/2000/svg\"/>");
            write(new File(branding, "sub/nested.png"), "png");
            write(new File(branding, "page.html"), "<script>alert(1)</script>");
            write(new File(home, "config/seatunnel.yaml"), "secret: value");
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        previousHome = System.getProperty(HOME_PROPERTY);
        System.setProperty(HOME_PROPERTY, home.getAbsolutePath());
        super.before();
    }

    @AfterAll
    static void restoreHome() {
        if (previousHome == null) {
            System.clearProperty(HOME_PROPERTY);
        } else {
            System.setProperty(HOME_PROPERTY, previousHome);
        }
    }

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        HttpConfig http = new HttpConfig();
        http.setEnabled(true);
        http.setPort(HTTP_PORT);
        http.setEnableDynamicPort(true);
        http.setContextPath(CONTEXT);
        http.setEnableBasicAuth(true);
        http.setBasicAuthUsername(USER);
        http.setBasicAuthPassword(PASSWORD);
        config.getEngineConfig().setHttpConfig(http);
        return config;
    }

    private static void write(File file, String content) throws IOException {
        Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
    }

    private HttpURLConnection get(String path, boolean authenticated) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection)
                        new URL("http://127.0.0.1:" + server.getHttpPort() + path).openConnection();
        connection.setInstanceFollowRedirects(false);
        if (authenticated) {
            String token =
                    Base64.getEncoder()
                            .encodeToString(
                                    (USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
            connection.setRequestProperty("Authorization", "Basic " + token);
        }
        return connection;
    }

    @Test
    public void testBrandingRouteNeedsBasicAuth() throws IOException {
        Assertions.assertEquals(
                401, get(CONTEXT + "/branding/branding.json", false).getResponseCode());
        Assertions.assertEquals(401, get(CONTEXT + "/branding/logo.svg", false).getResponseCode());
    }

    @Test
    public void testBrandingFilesAreServedBelowTheContextPath() throws IOException {
        HttpURLConnection json = get(CONTEXT + "/branding/branding.json", true);
        Assertions.assertEquals(200, json.getResponseCode());
        Assertions.assertEquals("no-cache", json.getHeaderField("Cache-Control"));
        Assertions.assertEquals("nosniff", json.getHeaderField("X-Content-Type-Options"));
        Assertions.assertTrue(
                new String(json.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                        .contains("Acme"));

        Assertions.assertEquals(200, get(CONTEXT + "/branding/logo.svg", true).getResponseCode());
        Assertions.assertEquals(
                200, get(CONTEXT + "/branding/sub/nested.png", true).getResponseCode());

        // outside the context path the route does not exist
        Assertions.assertEquals(404, get("/branding/branding.json", true).getResponseCode());
    }

    @Test
    public void testOnlyBrandingAssetsAreReachable() throws IOException {
        Assertions.assertEquals(404, get(CONTEXT + "/branding/page.html", true).getResponseCode());
        Assertions.assertEquals(404, get(CONTEXT + "/branding/", true).getResponseCode());
        Assertions.assertEquals(
                404, get(CONTEXT + "/branding/../seatunnel.yaml", true).getResponseCode());
        Assertions.assertEquals(
                404, get(CONTEXT + "/branding/%2e%2e/seatunnel.yaml", true).getResponseCode());
        Assertions.assertEquals(404, get(CONTEXT + "/seatunnel.yaml", true).getResponseCode());
    }

    @Test
    public void testWebUiAndRestApiStillWorkBesideTheBrandingRoute() throws IOException {
        // the default servlet still serves the UI below the context path
        Assertions.assertEquals(200, get(CONTEXT + "/index.html", true).getResponseCode());
        Assertions.assertEquals(401, get(CONTEXT + "/index.html", false).getResponseCode());
    }
}
