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

package org.apache.seatunnel.e2e.connector.google.drive;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;

/**
 * Offline Zeta E2E test: an in-network fixture serves both the mock OAuth token endpoint and Drive
 * API v3, while mock service-account credentials are placed at the worker's ADC well-known path.
 */
public class GoogleDriveIT extends TestSuiteBase implements TestResource {
    private static final String FIXTURE = "python:3.11-alpine";
    private static final String ADC_PATH =
            "/root/.config/gcloud/application_default_credentials.json";

    private GenericContainer<?> fixture;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse(FIXTURE))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("drive-fixture")
                        .withExposedPorts(8080)
                        .withCopyFileToContainer(
                                MountableFile.forHostPath(
                                        System.getProperty("user.dir")
                                                + "/src/test/resources/drive_fixture.py"),
                                "/drive_fixture.py")
                        .withCommand("python", "/drive_fixture.py")
                        .waitingFor(Wait.forHttp("/_health").forStatusCode(200));
        fixture.start();
    }

    @AfterAll
    @Override
    public void tearDown() {
        try {
            if (fixture != null) {
                fixture.stop();
            }
        } finally {
            NETWORK.close();
        }
    }

    @TestTemplate
    void readsMetadataWithoutContentRequests(TestContainer container) throws Exception {
        resetFixture();
        installMockCredentials(container);
        Container.ExecResult result = container.executeJob("/google_drive_metadata_to_assert.conf");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        String stats = fixtureRequest("GET", "/_stats");
        Assertions.assertEquals(0, stat(stats, "content"));
        Assertions.assertEquals(0, stat(stats, "download"));
        Assertions.assertEquals(0, stat(stats, "export"));
        Assertions.assertTrue(stat(stats, "list") >= 4);
    }

    @TestTemplate
    void downloadsPdfAndExportsGoogleDoc(TestContainer container) throws Exception {
        resetFixture();
        installMockCredentials(container);
        Container.ExecResult result = container.executeJob("/google_drive_content_to_assert.conf");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        String stats = fixtureRequest("GET", "/_stats");
        Assertions.assertEquals(1, stat(stats, "download"));
        Assertions.assertEquals(1, stat(stats, "export"));
        Assertions.assertEquals(2, stat(stats, "content"));
    }

    private void installMockCredentials(TestContainer container) {
        container.copyFileToContainer("/google-drive-adc.json", ADC_PATH);
    }

    private void resetFixture() throws IOException {
        fixtureRequest("POST", "/_reset");
    }

    private String fixtureRequest(String method, String path) throws IOException {
        URL url = new URL("http://" + fixture.getHost() + ":" + fixture.getMappedPort(8080) + path);
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setRequestMethod(method);
        connection.setConnectTimeout(10_000);
        connection.setReadTimeout(10_000);
        if ("POST".equals(method)) {
            connection.setDoOutput(true);
            connection.getOutputStream().close();
        }
        int status = connection.getResponseCode();
        Assertions.assertEquals(200, status, "fixture " + method + " " + path);
        try (InputStream input = connection.getInputStream()) {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            byte[] buffer = new byte[1024];
            int count;
            while ((count = input.read(buffer)) != -1) {
                output.write(buffer, 0, count);
            }
            return new String(output.toByteArray(), StandardCharsets.UTF_8);
        } finally {
            connection.disconnect();
        }
    }

    private static int stat(String json, String field) {
        java.util.regex.Matcher matcher =
                java.util.regex.Pattern.compile("\"" + field + "\"\\s*:\\s*([0-9]+)").matcher(json);
        Assertions.assertTrue(matcher.find(), "missing stat " + field + " in " + json);
        return Integer.parseInt(matcher.group(1));
    }
}
