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

package org.apache.seatunnel.connectors.seatunnel.dockerhub;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.NAMESPACE;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSourceOptions.TLS_TRUST_CERTIFICATE;

/**
 * Validates a public Docker Hub namespace and per-scan limits.
 *
 * <p>The configured namespace fixes the native path for every page of the job.
 */
final class DockerHubConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern NAMESPACE_PATTERN = Pattern.compile("[a-z0-9][a-z0-9_-]{0,127}");

    final String host = "hub.docker.com";
    final String namespace;
    final String path;
    final int pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    DockerHubConfig(ReadonlyConfig options) {
        namespace = options.get(NAMESPACE);
        if (namespace == null || !NAMESPACE_PATTERN.matcher(namespace).matches()) {
            throw invalid("namespace must be a lowercase Docker Hub user or organization name");
        }
        path = "/v2/namespaces/" + namespace + "/repositories";
        pageSize = number(options, PAGE_SIZE, 1, 100);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(DockerHubConfig::certificate)
                        .orElse(null);
        scope =
                DockerHubJson.fingerprint(
                        List.of(namespace, Integer.toString(pageSize), Integer.toString(maxPages)));
    }

    String target(int page) {
        return path + "?page=" + page + "&page_size=" + pageSize + "&ordering=name";
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Do not expose a worker filesystem path.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        Integer value = options.get(option);
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("DockerHub source: " + reason);
    }
}
