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

import java.net.JarURLConnection;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;

/** Checks the provider and SDK classpath exposed by an extracted Zeta distribution. */
public final class ZetaDistributionProbe {

    public static void main(String[] args) throws Exception {
        Path home = Paths.get(args[0]).toRealPath();
        checkSubmissionClasspath(home.resolve("starter/seatunnel-starter.jar"));
        Path lib = home.resolve("lib");
        check(lib, "org.apache.seatunnel.engine.common.config.ConfigProvider", "hazelcast-config");
        check(lib, "org.apache.seatunnel.engine.client.SeaTunnelClient", "hazelcast-client");
        check(
                lib,
                "org.apache.seatunnel.engine.hazelcast.compat.LegacyJobOperations",
                "hazelcast-compat");
        check(
                lib,
                "org.apache.seatunnel.engine.server.HazelcastMemberProvider",
                "hazelcast-server");
        check(lib, "org.apache.seatunnel.engine.server.rest.service.LogService", "hazelcast-server");
        check(
                lib,
                "org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterBackend",
                "cluster-hazelcast");
        check(
                lib,
                "org.apache.seatunnel.engine.store.rocksdb.RocksDbCheckpointOverviewStoreProvider",
                "store-rocksdb");
        check(
                lib,
                "org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore",
                "store-hazelcast");
        check(lib, "org.rocksdb.RocksDB", "rocksdbjni");
        Path vendor = check(lib, "com.hazelcast.cluster.impl.MemberImpl", "cluster-hazelcast");
        if (!vendor.getFileName().toString().endsWith("-vendor.jar")) {
            throw new AssertionError(
                    "Hazelcast classes must be loaded from the vendor jar: " + vendor);
        }

        // Upstream 5.1.7 includes this type; the minimized patched jar omits it.
        check(lib, "com.hazelcast.client.config.ClientConfigRecognizer", "cluster-hazelcast");
        Class.forName("com.hazelcast.cluster.impl.MemberImpl")
                .getMethod("updateAttribute", java.util.Map.class);
    }

    private static void checkSubmissionClasspath(Path starter) throws Exception {
        try (URLClassLoader core = new URLClassLoader(
                new URL[] {starter.toUri().toURL()}, ClassLoader.getPlatformClassLoader())) {
            if (core.getResource("com/hazelcast/core/HazelcastInstance.class") != null) {
                throw new AssertionError("Hazelcast was bundled in the core starter");
            }
            for (String name : List.of(
                    "org.apache.seatunnel.engine.store.EngineStateStores",
                    "org.apache.seatunnel.engine.store.TaskMetricsStore",
                    "org.apache.seatunnel.engine.store.ConnectorJarRefCountStore",
                    "org.apache.seatunnel.engine.protocol.ZetaJobProtocol",
                    "org.apache.seatunnel.engine.rpc.ZetaRpcClient",
                    "org.apache.seatunnel.engine.core.parse.JobDefinitionParser",
                    "org.apache.seatunnel.engine.core.job.JobDeployment",
                    "org.apache.seatunnel.engine.server.MemberJobPlanner",
                    "org.apache.seatunnel.engine.server.rest.service.MemberLogService",
                    "org.apache.seatunnel.engine.server.service.jar.JobConnectorPackages")) {
                Class<?> type = Class.forName(name, false, core);
                type.getDeclaredConstructors();
                type.getDeclaredMethods();
            }
        }
    }

    private static Path check(Path lib, String type, String artifact) throws Exception {
        String resource = type.replace('.', '/') + ".class";
        List<URL> copies =
                Collections.list(
                        ZetaDistributionProbe.class.getClassLoader().getResources(resource));
        if (copies.size() != 1) {
            throw new AssertionError(type + " must have exactly one definition: " + copies);
        }
        JarURLConnection connection = (JarURLConnection) copies.get(0).openConnection();
        Path jar = Paths.get(connection.getJarFileURL().toURI());
        if (!jar.getParent().toRealPath().equals(lib.toRealPath())
                || !jar.getFileName().toString().startsWith("seatunnel-zeta-" + artifact + "-")) {
            throw new AssertionError("Unexpected provider of " + type + ": " + jar);
        }
        return jar;
    }
}
