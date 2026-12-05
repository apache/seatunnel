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
        checkEngineClasspath(home);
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

    private static void checkEngineClasspath(Path home) throws Exception {
        Path starter = home.resolve("starter/seatunnel-starter.jar");
        java.util.List<URL> urls = new java.util.ArrayList<>();
        urls.add(starter.toUri().toURL());
        for (Path directory : List.of(home.resolve("lib"), home.resolve("starter/logging"))) {
            try (java.nio.file.DirectoryStream<Path> jars = java.nio.file.Files.newDirectoryStream(directory, "*.jar")) {
                for (Path jar : jars) {
                    if (!jar.getFileName().toString().contains("hazelcast")) {
                        urls.add(jar.toUri().toURL());
                    }
                }
            }
        }
        try (URLClassLoader core = new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader());
                java.util.jar.JarFile jar = new java.util.jar.JarFile(starter.toFile())) {
            if (core.getResource("com/hazelcast/core/HazelcastInstance.class") != null
                    || core.getResource("hazelcast-client.yaml") != null) {
                throw new AssertionError("Hazelcast was bundled in the core distribution");
            }
            int linked = 0;
            for (java.util.jar.JarEntry entry : Collections.list(jar.entries())) {
                String name = entry.getName();
                if (name.endsWith(".class") && (name.startsWith("org/apache/seatunnel/engine/") ||
                        name.startsWith("org/apache/seatunnel/core/starter/seatunnel/"))) {
                    try (java.io.InputStream input = jar.getInputStream(entry)) {
                        String bytecode = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.ISO_8859_1);
                        if (bytecode.contains("com/hazelcast/")) {
                            throw new AssertionError("Hazelcast bytecode reference in " + name);
                        }
                        Class<?> type = Class.forName(name.substring(0, name.length() - 6).replace('/', '.'), false, core);
                        type.getDeclaredConstructors();
                        type.getDeclaredMethods();
                        type.getDeclaredFields();
                        linked++;
                    } catch (LinkageError failure) {
                        throw new AssertionError("Cannot link " + name + " without Hazelcast", failure);
                    }
                }
            }
            Class.forName("org.apache.seatunnel.engine.server.WorkerTaskExecutor", false, core);
            Class.forName("org.apache.seatunnel.engine.server.JobDispatcher", false, core);
            System.out.println("Linked " + linked + " engine and launcher classes without Hazelcast");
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
