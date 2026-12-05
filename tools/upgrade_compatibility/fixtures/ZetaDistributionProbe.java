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

import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Checks the provider and SDK classpath exposed by an extracted Zeta distribution. */
public final class ZetaDistributionProbe {

    private static final Pattern CLASS_NAME =
            Pattern.compile("(?:org/apache/seatunnel|com/hazelcast)/[A-Za-z0-9_$/]+");

    public static void main(String[] args) throws Exception {
        Path home = Paths.get(args[0]).toRealPath();
        checkEngineClasspath(home);
        Path lib = home.resolve("lib");
        check(lib, "org.apache.seatunnel.engine.common.config.ConfigProvider", "hazelcast-compat");
        check(lib, "org.apache.seatunnel.engine.client.SeaTunnelClient", "hazelcast-compat");
        check(lib, "org.apache.seatunnel.engine.core.job.JobDAGInfo", "hazelcast-compat");
        check(
                lib,
                "org.apache.seatunnel.engine.server.protocol.task.LegacyClientRequests",
                "hazelcast-compat");
        check(
                lib,
                "org.apache.seatunnel.engine.server.HazelcastMemberProvider",
                "hazelcast-compat");
        check(
                lib,
                "org.apache.seatunnel.engine.server.rest.service.LogService",
                "hazelcast-compat");
        check(
                lib,
                "org.apache.seatunnel.engine.cluster.hazelcast.HazelcastClusterBackend",
                "cluster-hazelcast");
        check(
                lib,
                "org.apache.seatunnel.engine.store.rocksdb.RocksDbMemberStateStoreProvider",
                "store-rocksdb");
        check(
                lib,
                "org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore",
                "store-hazelcast");
        check(lib, "org.apache.seatunnel.engine.imap.storage.file.IMapFileStorageFactory", "store-hazelcast-imap-file");
        check(lib, "org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorageFactory", "store-checkpoint-local-file");
        check(lib, "org.apache.seatunnel.engine.checkpoint.storage.hdfs.HdfsStorageFactory", "store-checkpoint-hdfs");
        check(lib, "org.apache.seatunnel.engine.cluster.etcd.EtcdCoordinatorElection$Provider", "cluster-etcd");
        check(lib, "org.apache.seatunnel.engine.rpc.grpc.GrpcMemberRpcProvider", "rpc-grpc");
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
        Set<String> adapterClasses = new HashSet<>();
        Path kubernetes = home.resolve("resource-managers/kubernetes");
        for (Path directory : List.of(home.resolve("lib"), kubernetes)) {
            for (Path jar : jars(directory)) {
                if (adapter(jar)) {
                    try (JarFile artifact = new JarFile(jar.toFile())) {
                        artifact.stream().map(JarEntry::getName)
                                .filter(name -> name.startsWith("org/apache/seatunnel/") && name.endsWith(".class"))
                                .map(name -> name.substring(0, name.length() - ".class".length()))
                                .forEach(adapterClasses::add);
                    }
                }
            }
        }
        List<URL> urls = new ArrayList<>();
        urls.add(starter.toUri().toURL());
        for (Path directory : List.of(home.resolve("lib"), home.resolve("starter/logging"))) {
            for (Path jar : jars(directory)) {
                if (!adapter(jar)) {
                    urls.add(jar.toUri().toURL());
                }
            }
        }
        try (URLClassLoader core =
                new URLClassLoader(
                        urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader())) {
            if (core.getResource("com/hazelcast/core/HazelcastInstance.class") != null
                    || core.getResource("hazelcast-client.yaml") != null) {
                throw new AssertionError("Hazelcast was bundled in the core distribution");
            }
            int linked =
                    link(
                            starter,
                            core,
                            adapterClasses,
                            "org/apache/seatunnel/engine/",
                            "org/apache/seatunnel/core/starter/seatunnel/");
            Class.forName("org.apache.seatunnel.engine.rpc.MemberRpcTransport", true, core)
                    .getMethod("load", String.class).invoke(null, "grpc");
            Class<?> election = Class.forName("org.apache.seatunnel.engine.cluster.CoordinatorElection", true, core);
            for (String backend : List.of("etcd", "kubernetes")) {
                election.getMethod("provider", String.class).invoke(null, backend);
            }
            Class.forName("org.apache.seatunnel.engine.store.MemberStateStoreProvider", true, core)
                    .getMethod("load", String.class).invoke(null, "rocksdb");
            Class.forName("org.apache.seatunnel.engine.server.WorkerTaskExecutor", false, core);
            Class.forName("org.apache.seatunnel.engine.server.JobDispatcher", false, core);
            System.out.println(
                    "Linked " + linked + " engine and launcher classes without Hazelcast");
            checkKubernetes(kubernetes, core, adapterClasses);
        }
    }

    private static void checkKubernetes(Path directory, ClassLoader core, Set<String> adapterClasses) throws Exception {
        List<URL> platform = new ArrayList<>();
        List<URL> compatibility = new ArrayList<>();
        List<Path> nativeJars = new ArrayList<>();
        for (Path jar : jars(directory)) {
            URL url = jar.toUri().toURL();
            compatibility.add(url);
            if (!adapter(jar)) {
                platform.add(url);
                nativeJars.add(jar);
            }
        }
        String base = "org.apache.seatunnel.resource.kubernetes.";
        try (URLClassLoader nativeLoader = new URLClassLoader(platform.toArray(new URL[0]), core);
                URLClassLoader released =
                        new URLClassLoader(
                                compatibility.toArray(new URL[0]),
                                ZetaDistributionProbe.class.getClassLoader())) {
            int linked = 0;
            for (Path jar : nativeJars) {
                linked += link(jar, nativeLoader, adapterClasses, "org/apache/seatunnel/resource/kubernetes/");
            }
            Class.forName(base + "KubernetesApplicationPlatformFactory", true, nativeLoader);
            requireErrorType(nativeLoader, base + "exception.KubernetesRequestException");
            requireErrorType(released, base + "exception.KubernetesClientException");
            Class.forName(base + "KubernetesApplicationClusterDescriptorFactory", true, released)
                    .getDeclaredConstructor()
                    .newInstance();
            System.out.println(
                    "Linked " + linked + " Kubernetes application classes without Hazelcast");
        }
    }

    private static void requireErrorType(ClassLoader loader, String expected) throws Exception {
        String type =
                "org.apache.seatunnel.resource.kubernetes.exception.KubernetesRequestException";
        Throwable cause = new IllegalStateException();
        Object error =
                Class.forName(type, true, loader)
                        .getMethod("create", int.class, String.class, Throwable.class)
                        .invoke(null, 403, "forbidden", cause);
        if (!error.getClass().getName().equals(expected)
                || ((Throwable) error).getCause() != cause
                || !Integer.valueOf(403)
                        .equals(error.getClass().getMethod("getCode").invoke(error))) {
            throw new AssertionError("Unexpected Kubernetes API failure: " + error);
        }
    }

    private static List<Path> jars(Path directory) throws Exception {
        try (Stream<Path> paths = Files.list(directory)) {
            return paths.filter(p -> p.getFileName().toString().endsWith(".jar"))
                    .collect(Collectors.toList());
        }
    }

    private static boolean adapter(Path jar) {
        return jar.getFileName().toString().contains("hazelcast");
    }

    private static int link(Path artifact, ClassLoader loader, Set<String> adapterClasses, String... packages)
            throws Exception {
        int linked = 0;
        try (JarFile jar = new JarFile(artifact.toFile())) {
            for (JarEntry entry : Collections.list(jar.entries())) {
                String name = entry.getName();
                if (!name.endsWith(".class") || Stream.of(packages).noneMatch(name::startsWith)) {
                    continue;
                }
                try (InputStream input = jar.getInputStream(entry)) {
                    Matcher names = CLASS_NAME.matcher(
                            new String(input.readAllBytes(), StandardCharsets.ISO_8859_1));
                    while (names.find()) {
                        String reference = names.group();
                        if (reference.startsWith("com/hazelcast/") || adapterClasses.contains(reference)) {
                            throw new AssertionError(name + " references backend class " + reference);
                        }
                    }
                    Class<?> type =
                            Class.forName(
                                    name.substring(0, name.length() - 6).replace('/', '.'),
                                    false,
                                    loader);
                    type.getDeclaredConstructors();
                    type.getDeclaredMethods();
                    type.getDeclaredFields();
                    linked++;
                } catch (LinkageError failure) {
                    throw new AssertionError("Cannot link " + name + " without Hazelcast", failure);
                }
            }
        }
        return linked;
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
                || !jar.getFileName().toString().startsWith("seatunnel-engine-" + artifact + "-")) {
            throw new AssertionError("Unexpected provider of " + type + ": " + jar);
        }
        return jar;
    }
}
