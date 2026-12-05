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

package org.apache.seatunnel.engine.cluster.zookeeper;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.config.BackendOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;

import org.apache.zookeeper.client.ConnectStringParser;
import org.apache.zookeeper.common.PathUtils;
import org.apache.zookeeper.data.Id;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Set;

/**
 * Experimental ZooKeeper election configuration. {@code connect-string} accepts an ensemble and
 * optional chroot. {@code root-path} defaults to {@code /seatunnel/election}. Each cluster name has
 * a separate, encoded child path. Timeout options are in milliseconds.
 *
 * <p>Creator ACLs restrict election nodes to the authenticated identity. Configure a shared
 * candidate identity through ZooKeeper SASL or {@code auth-file}, a UTF-8 file containing one
 * digest user:password. {@code read-acl} grants a separate {@code scheme:id} identity permission to
 * observe candidates. {@code acl-mode=open} explicitly enables anonymous writes.
 */
@Experimental
public final class ZooKeeperBackendOptions implements BackendOptions {
    static final String NAME = "zookeeper";
    private static final String CONNECT = "connect-string";
    private static final String ROOT = "root-path";
    private static final String SESSION = "session-timeout-ms";
    private static final String CONNECTION = "connection-timeout-ms";
    private static final String AUTH_FILE = "auth-file";
    private static final String READ_ACL = "read-acl";
    private static final String ACL = "acl-mode";
    private static final Set<String> KEYS =
            Set.of(CONNECT, ROOT, SESSION, CONNECTION, AUTH_FILE, ACL, READ_ACL);

    @Override
    public String identifier() {
        return NAME;
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.CLUSTER;
    }

    @Override
    public void validate(EngineConfig config, Role role) {
        new Settings(config.getClusterBackendOptions());
    }

    static final class Settings {
        final String connect;
        final String root;
        final int sessionMillis;
        final int connectionMillis;
        final String authFile;
        final boolean openAcl;
        final Id reader;

        Settings(Map<String, String> options) {
            for (Map.Entry<String, String> entry : options.entrySet()) {
                if (!KEYS.contains(entry.getKey())
                        || entry.getValue() == null
                        || entry.getValue().isBlank()) {
                    throw new IllegalArgumentException(
                            "Invalid ZooKeeper election option: " + entry.getKey());
                }
            }
            connect = options.get(CONNECT);
            if (connect == null) {
                throw new IllegalArgumentException("ZooKeeper election requires connect-string");
            }
            if (new ConnectStringParser(connect)
                    .getServerAddresses().stream()
                            .anyMatch(
                                    server ->
                                            server.getHostString().isBlank()
                                                    || server.getPort() <= 0)) {
                throw new IllegalArgumentException(
                        "ZooKeeper connect-string requires ensemble host and port");
            }
            root = options.getOrDefault(ROOT, "/seatunnel/election");
            PathUtils.validatePath(root);
            sessionMillis = timeout(options, SESSION, 15000);
            connectionMillis = timeout(options, CONNECTION, 5000);
            authFile = options.get(AUTH_FILE);
            String acl = options.getOrDefault(ACL, "creator");
            if (!"creator".equals(acl) && !"open".equals(acl)) {
                throw new IllegalArgumentException("ZooKeeper acl-mode must be creator or open");
            }
            openAcl = "open".equals(acl);
            String readAcl = options.get(READ_ACL);
            if (readAcl != null) {
                int split = readAcl.indexOf(':');
                if (openAcl || split <= 0 || split == readAcl.length() - 1) {
                    throw new IllegalArgumentException(
                            "ZooKeeper read-acl requires creator ACLs and a scheme:id identity");
                }
                reader = new Id(readAcl.substring(0, split), readAcl.substring(split + 1));
            } else {
                reader = null;
            }
        }

        String path(String cluster) {
            if (cluster == null || cluster.isBlank()) {
                throw new IllegalArgumentException("Missing cluster name");
            }
            String encoded =
                    Base64.getUrlEncoder()
                            .withoutPadding()
                            .encodeToString(cluster.getBytes(StandardCharsets.UTF_8));
            return ("/".equals(root) ? "" : root) + "/" + encoded;
        }

        private static int timeout(Map<String, String> options, String key, int defaultValue) {
            int value = Integer.parseInt(options.getOrDefault(key, Integer.toString(defaultValue)));
            if (value <= 0) {
                throw new IllegalArgumentException("ZooKeeper " + key + " must be positive");
            }
            return value;
        }
    }
}
