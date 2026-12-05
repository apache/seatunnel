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

package org.apache.seatunnel.engine.cluster.etcd;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.config.BackendOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Discovers and validates the experimental etcd v3 election without contacting a server. */
@Experimental
public final class EtcdBackendOptions implements BackendOptions {
    static final String IDENTIFIER = "etcd";
    private static final String ENDPOINTS = "endpoints";
    private static final String LEASE_TTL = "lease-ttl-seconds";
    private static final String AUTH_TOKEN = "auth-token-file";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.CLUSTER;
    }

    @Override
    public void validate(EngineConfig config, Role role) {
        endpoints(config.getClusterBackendOptions());
        leaseTtl(config.getClusterBackendOptions());
        tokenFile(config.getClusterBackendOptions());
    }

    static List<URI> endpoints(Map<String, String> options) {
        for (String key : options.keySet()) {
            if (!ENDPOINTS.equals(key) && !LEASE_TTL.equals(key) && !AUTH_TOKEN.equals(key)) {
                throw new IllegalArgumentException("Unsupported etcd cluster option: " + key);
            }
        }
        String configured = options.get(ENDPOINTS);
        if (configured == null || configured.isBlank()) {
            throw new IllegalArgumentException("The etcd cluster backend requires endpoints");
        }
        List<URI> endpoints = new ArrayList<>();
        for (String address : configured.split(",", -1)) {
            URI endpoint = URI.create(address.trim());
            if (!("http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme()))
                    || endpoint.getHost() == null
                    || endpoint.getRawUserInfo() != null
                    || endpoint.getRawQuery() != null
                    || endpoint.getRawFragment() != null
                    || !(endpoint.getRawPath().isEmpty() || "/".equals(endpoint.getRawPath()))
                    || endpoint.getPort() == 0
                    || endpoint.getPort() > 65535) {
                throw new IllegalArgumentException(
                        "Expected an HTTP or HTTPS etcd client endpoint");
            }
            if (options.containsKey(AUTH_TOKEN) && !"https".equals(endpoint.getScheme())) {
                throw new IllegalArgumentException("etcd auth-token-file requires HTTPS endpoints");
            }
            endpoints.add(endpoint);
        }
        return endpoints;
    }

    static Path tokenFile(Map<String, String> options) {
        String path = options.get(AUTH_TOKEN);
        if (path != null && path.isBlank()) {
            throw new IllegalArgumentException("etcd auth-token-file must be a path");
        }
        return path == null ? null : Path.of(path);
    }

    static int leaseTtl(Map<String, String> options) {
        int seconds = Integer.parseInt(options.getOrDefault(LEASE_TTL, "15"));
        if (seconds < 5) {
            throw new IllegalArgumentException("etcd lease-ttl-seconds must be at least 5");
        }
        return seconds;
    }
}
