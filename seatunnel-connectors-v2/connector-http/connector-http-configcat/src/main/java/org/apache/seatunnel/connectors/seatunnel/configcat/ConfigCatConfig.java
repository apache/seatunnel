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

package org.apache.seatunnel.connectors.seatunnel.configcat;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.MAX_COLLECTIONS;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.PASSWORD;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSourceOptions.USERNAME;

/**
 * Validates credentials, resource selection and collection bounds for the fixed ConfigCat API.
 *
 * <p>Both credentials participate in the restore scope without being stored in the split.
 */
final class ConfigCatConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    final String host = "api.configcat.com";
    final String username;
    final String password;
    final Resource resource;
    final int maxCollections;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    ConfigCatConfig(ReadonlyConfig options) {
        username = credential(options, USERNAME);
        password = credential(options, PASSWORD);
        if (username.indexOf(':') >= 0) {
            throw invalid("username may not contain a colon");
        }
        resource = Resource.of(options.get(RESOURCE));
        maxCollections = number(options, MAX_COLLECTIONS, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(ConfigCatConfig::certificate)
                        .orElse(null);
        scope =
                ConfigCatJson.fingerprint(
                        List.of(
                                host,
                                username,
                                password,
                                resource.id,
                                Integer.toString(maxCollections)));
    }

    private static String credential(ReadonlyConfig options, Option<String> key) {
        String value = options.get(key);
        if (value == null
                || value.isEmpty()
                || value.length() > 4096
                || !value.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid(key.key() + " must be a nonblank visible ASCII credential");
        }
        return value;
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Paths supplied by the job may contain private filesystem names.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("ConfigCat source: " + reason);
    }

    /**
     * Declares each resource's current list route, required identity and optional parent.
     *
     * <p>The native API returns a root array for every route.
     */
    enum Resource {
        ORGANIZATIONS("organizations", "/v1/organizations", "organizationId", Identity.UUID, null),
        ORGANIZATION_MEMBERS(
                "organization_members",
                "/v1/organizations/{parentId}/members",
                "userId",
                Identity.TEXT,
                ORGANIZATIONS),
        PRODUCTS("products", "/v1/products", "productId", Identity.UUID, null),
        TAGS("tags", "/v1/products/{parentId}/tags", "tagId", Identity.INT64, PRODUCTS),
        ENVIRONMENTS(
                "environments",
                "/v1/products/{parentId}/environments",
                "environmentId",
                Identity.UUID,
                PRODUCTS);

        final String id;
        final String field;
        final Identity identity;
        final Resource parent;
        private final String path;

        Resource(String id, String path, String field, Identity identity, Resource parent) {
            this.id = id;
            this.path = path;
            this.field = field;
            this.identity = identity;
            this.parent = parent;
        }

        String target(String parentId) {
            // Parent IDs come only from UUID-validated inventory rows.
            return parent == null ? path : path.replace("{parentId}", parentId);
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid("resource must name a supported management collection");
        }
    }

    /**
     * Describes the native representation of a resource identifier.
     *
     * <p>Tag identifiers are integers, while member identifiers remain opaque text.
     */
    enum Identity {
        UUID,
        TEXT,
        INT64
    }
}
