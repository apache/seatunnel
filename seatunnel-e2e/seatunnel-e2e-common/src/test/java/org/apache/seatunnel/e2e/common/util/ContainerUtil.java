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

package org.apache.seatunnel.e2e.common.util;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigResolveOptions;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.factory.FactoryException;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.Assertions;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import groovy.lang.Tuple2;
import lombok.extern.slf4j.Slf4j;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.seatunnel.e2e.common.container.TestContainerId.FLINK_1_18;
import static org.apache.seatunnel.e2e.common.container.TestContainerId.FLINK_1_20;
import static org.apache.seatunnel.e2e.common.container.TestContainerId.SPARK_3_3;

@Slf4j
public final class ContainerUtil {

    public static final String PLUGIN_MAPPING_FILE = "plugin-mapping.properties";

    /**
     * Engines whose containers an E2E suite runs, for example {@code RUN_ENGINES=zeta} or {@code
     * RUN_ENGINES=["flink","spark"]}. CI sets it from the changed modules and developers use it to
     * verify a suite locally against a single engine. Leaving it unset, blank, or {@code all} keeps
     * every engine, while an unknown engine name fails fast with a clear error.
     */
    public static final String RUN_ENGINES = "RUN_ENGINES";

    /** An error occurs when the user is not a submodule of seatunnel-e2e. */
    public static final String PROJECT_ROOT_PATH = getProjectRootPath();

    private static String getProjectRootPath() {
        String e2eRootModuleDir = "seatunnel-e2e";
        Path path = Paths.get(System.getProperty("user.dir"));
        while (!path.endsWith(Paths.get(e2eRootModuleDir))) {
            path = path.getParent();
        }
        return path.getParent().toString();
    }

    public static void copyConnectorJarToContainer(
            GenericContainer<?> container,
            String confFile,
            String connectorsRootPath,
            String connectorPrefix,
            String connectorType,
            String seatunnelHome) {
        copyConnectorJarToContainer(
                container,
                confFile,
                connectorsRootPath,
                connectorPrefix,
                connectorType,
                seatunnelHome,
                false);
    }

    /** Copies connector JARs through a staging name and publishes each with an atomic rename. */
    public static void copyConnectorJarToContainerAtomically(
            GenericContainer<?> container,
            String confFile,
            String connectorsRootPath,
            String connectorPrefix,
            String connectorType,
            String seatunnelHome) {
        copyConnectorJarToContainer(
                container,
                confFile,
                connectorsRootPath,
                connectorPrefix,
                connectorType,
                seatunnelHome,
                true);
    }

    private static void copyConnectorJarToContainer(
            GenericContainer<?> container,
            String confFile,
            String connectorsRootPath,
            String connectorPrefix,
            String connectorType,
            String seatunnelHome,
            boolean atomically) {
        Config jobConfig = getConfig(getResourcesFile(confFile));
        Config connectorsMapping =
                getConfig(new File(PROJECT_ROOT_PATH + File.separator + PLUGIN_MAPPING_FILE));
        if (!connectorsMapping.hasPath(connectorType)
                || connectorsMapping.getConfig(connectorType).isEmpty()) {
            return;
        }
        Config connectors = connectorsMapping.getConfig(connectorType);
        Set<String> connectorNames = getConnectors(jobConfig, connectors, "source");
        connectorNames.addAll(getConnectors(jobConfig, connectors, "sink"));
        File module = new File(PROJECT_ROOT_PATH + File.separator + connectorsRootPath);

        List<File> connectorFiles = getConnectorFiles(module, connectorNames, connectorPrefix);
        connectorFiles.forEach(
                jar -> {
                    if (atomically) {
                        copyConnectorJar(container, jar, seatunnelHome);
                    } else {
                        copyConnectorJarDirectly(container, jar, seatunnelHome);
                    }
                });
    }

    static void copyConnectorJarDirectly(
            GenericContainer<?> container, File jar, String seatunnelHome) {
        String target =
                Paths.get(seatunnelHome, "connectors", jar.getName()).toString().replace('\\', '/');
        container.copyFileToContainer(MountableFile.forHostPath(jar.getAbsolutePath()), target);
    }

    /** Publish a complete JAR without exposing an incomplete archive to running classloaders. */
    static void copyConnectorJar(GenericContainer<?> container, File jar, String seatunnelHome) {
        String target =
                Paths.get(seatunnelHome, "connectors", jar.getName()).toString().replace('\\', '/');
        String staged = target + "." + UUID.randomUUID() + ".tmp";
        Throwable failure = null;
        boolean published = false;
        try {
            // The staging name is not a .jar, and rename stays on the target filesystem.
            container.copyFileToContainer(MountableFile.forHostPath(jar.getAbsolutePath()), staged);
            Container.ExecResult result = container.execInContainer("mv", "-f", staged, target);
            if (result.getExitCode() != 0) {
                throw new IllegalStateException(
                        "Could not publish connector JAR " + target + ": " + result.getStderr());
            }
            published = true;
        } catch (IOException e) {
            failure = new IllegalStateException("Could not publish connector JAR " + target, e);
            throw (IllegalStateException) failure;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure =
                    new IllegalStateException(
                            "Interrupted while publishing connector JAR " + target, e);
            throw (IllegalStateException) failure;
        } catch (RuntimeException | Error e) {
            failure = e;
            throw e;
        } finally {
            if (!published) {
                // Clear only while cleaning up; callers must still observe the interruption.
                boolean interrupted = Thread.interrupted();
                try {
                    Container.ExecResult cleanup = container.execInContainer("rm", "-f", staged);
                    if (cleanup.getExitCode() != 0) {
                        throw new IOException(
                                "Could not remove staged connector JAR "
                                        + staged
                                        + ": "
                                        + cleanup.getStderr());
                    }
                } catch (IOException | RuntimeException e) {
                    if (failure != null) {
                        failure.addSuppressed(e);
                    } else {
                        throw new IllegalStateException(
                                "Could not remove staged connector JAR " + staged, e);
                    }
                } catch (InterruptedException e) {
                    interrupted = true;
                    if (failure != null) {
                        failure.addSuppressed(e);
                    } else {
                        throw new IllegalStateException(
                                "Interrupted while cleaning staged connector JAR " + staged, e);
                    }
                } finally {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }
    }

    public static void copyAllConnectorJarToContainer(
            GenericContainer<?> container,
            String connectorsRootPath,
            String connectorPrefix,
            String connectorType,
            String seatunnelHome) {
        Config connectorsMapping =
                getConfig(new File(PROJECT_ROOT_PATH + File.separator + PLUGIN_MAPPING_FILE));
        if (!connectorsMapping.hasPath(connectorType)
                || connectorsMapping.getConfig(connectorType).isEmpty()) {
            return;
        }
        Config connectors = connectorsMapping.getConfig(connectorType);
        Set<String> connectorNames = new HashSet<>();
        Arrays.stream(PluginType.values())
                .filter(pluginType -> !pluginType.equals(PluginType.TRANSFORM))
                .forEach(
                        pluginType ->
                                connectorNames.addAll(
                                        getConnectorNames(
                                                connectors.getConfig(pluginType.getType()))));
        File module = new File(PROJECT_ROOT_PATH + File.separator + connectorsRootPath);
        List<File> connectorFiles = getConnectorFiles(module, connectorNames, connectorPrefix);
        connectorFiles.forEach(
                jar ->
                        container.copyFileToContainer(
                                MountableFile.forHostPath(jar.getAbsolutePath()),
                                Paths.get(seatunnelHome, "connectors", jar.getName()).toString()));
    }

    public static Set<String> getConnectorNames(Config config) {
        return ReadonlyConfig.fromConfig(config).toMap().values().stream()
                .collect(Collectors.toSet());
    }

    public static Set<String> getConnectorIdentifier(String connectorType, String pluginType) {
        TreeSet<String> treeSet = new TreeSet<>();
        if (StringUtils.isBlank(connectorType) || StringUtils.isBlank(pluginType)) {
            return treeSet;
        }
        Config connectorsMapping =
                getConfig(
                        new File(
                                ContainerUtil.PROJECT_ROOT_PATH
                                        + File.separator
                                        + ContainerUtil.PLUGIN_MAPPING_FILE));
        Config connectors = connectorsMapping.getConfig(connectorType);
        treeSet.addAll(
                ReadonlyConfig.fromConfig(connectors.getConfig(pluginType)).toMap().keySet());
        return treeSet;
    }

    public static String copyConfigFileToContainer(GenericContainer<?> container, String confFile) {
        final String targetConfInContainer = Paths.get("/tmp", confFile).toString();
        container.copyFileToContainer(
                MountableFile.forHostPath(getResourcesFile(confFile).getAbsolutePath()),
                targetConfInContainer);
        return targetConfInContainer;
    }

    public static void copySeaTunnelStarterLoggingToContainer(
            GenericContainer<?> container,
            String startModulePath,
            String seatunnelHomeInContainer) {
        // copy logging lib
        final String loggingLibPath =
                startModulePath
                        + File.separator
                        + "target"
                        + File.separator
                        + "logging-e2e"
                        + File.separator;
        checkPathExist(loggingLibPath);
        container.withCopyFileToContainer(
                MountableFile.forHostPath(loggingLibPath),
                Paths.get(seatunnelHomeInContainer, "starter", "logging").toString());
    }

    /** Returns the loose backend and storage JARs selected by the Zeta distribution assembly. */
    public static Path getZetaRuntimeLibDir() {
        Path lib =
                Paths.get(
                        PROJECT_ROOT_PATH,
                        "seatunnel-core",
                        "seatunnel-starter",
                        "target",
                        "zeta-runtime",
                        "lib");
        checkPathExist(lib.toString());
        return lib;
    }

    public static void copySeaTunnelStarterToContainer(
            GenericContainer<?> container,
            String startModuleName,
            String startModulePath,
            String seatunnelHomeInContainer) {
        // solve the problem of multi modules such as
        // seatunnel-flink-starter/seatunnel-flink-13-starter
        final String[] splits = StringUtils.split(startModuleName, File.separator);
        final String startJarName = splits[splits.length - 1] + ".jar";
        // copy starter
        final String startJarPath =
                startModulePath + File.separator + "target" + File.separator + startJarName;
        checkPathExist(startJarPath);
        // don't use container#withFileSystemBind, this isn't supported in Windows.
        container.withCopyFileToContainer(
                MountableFile.forHostPath(startJarPath),
                Paths.get(seatunnelHomeInContainer, "starter", startJarName).toString());

        if ("seatunnel-starter".equals(startModuleName)) {
            container.withCopyFileToContainer(
                    MountableFile.forHostPath(getZetaRuntimeLibDir()),
                    Paths.get(seatunnelHomeInContainer, "lib").toString());
        }

        // copy transform
        String transformJar = "seatunnel-transforms-v2.jar";
        Path transformJarPath =
                Paths.get(PROJECT_ROOT_PATH, "seatunnel-transforms-v2", "target", transformJar);
        if (transformJarPath.toFile().exists()) {
            container.withCopyFileToContainer(
                    MountableFile.forHostPath(transformJarPath),
                    Paths.get(seatunnelHomeInContainer, "lib", transformJar).toString());
        }

        // copy transform-udf
        String transformUdfJar = "seatunnel-transforms-v2-udf.jar";
        Path transformUdfJarPath =
                Paths.get(
                        PROJECT_ROOT_PATH,
                        "seatunnel-e2e",
                        "seatunnel-transforms-v2-e2e",
                        "seatunnel-transforms-v2-udf",
                        "target",
                        transformUdfJar);
        if (transformUdfJarPath.toFile().exists()) {
            container.withCopyFileToContainer(
                    MountableFile.forHostPath(transformUdfJarPath),
                    Paths.get(seatunnelHomeInContainer, "lib", transformUdfJar).toString());
        }

        // copy bin
        final String startBinPath = startModulePath + File.separator + "src/main/bin/";
        checkPathExist(startBinPath);
        container.withCopyFileToContainer(
                MountableFile.forHostPath(startBinPath),
                Paths.get(seatunnelHomeInContainer, "bin").toString());

        // copy plugin-mapping.properties
        container.withCopyFileToContainer(
                MountableFile.forHostPath(PROJECT_ROOT_PATH + "/plugin-mapping.properties"),
                Paths.get(seatunnelHomeInContainer, "connectors", PLUGIN_MAPPING_FILE).toString());
    }

    private static String getProjectVersion() {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            DocumentBuilder builder = factory.newDocumentBuilder();
            Document doc = builder.parse(getProjectRootPath() + "/pom.xml");
            doc.getDocumentElement().normalize();
            NodeList propertiesList = doc.getElementsByTagName("properties");
            for (int i = 0; i < propertiesList.getLength(); i++) {
                Node propertiesNode = propertiesList.item(i);
                NodeList childNodes = propertiesNode.getChildNodes();
                for (int j = 0; j < childNodes.getLength(); j++) {
                    Node node = childNodes.item(j);
                    if (node.getNodeType() == Node.ELEMENT_NODE
                            && "revision".equals(node.getNodeName())) {
                        return node.getTextContent();
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
        return "";
    }

    public static String adaptPathForWin(String path) {
        // Running IT use cases under Windows requires replacing \ with /
        return path == null ? "" : path.replaceAll("\\\\", "/");
    }

    public static List<File> getConnectorFiles(
            File currentModule, Set<String> connectorNames, String connectorPrefix) {
        List<File> connectorFiles = new ArrayList<>();
        File[] moduleFiles = currentModule.listFiles();
        if (moduleFiles == null) {
            throw new IllegalStateException(
                    "Connector root path is not a directory or is not readable: "
                            + currentModule.getAbsolutePath()
                            + ". This usually means the project root was resolved incorrectly (user.dir="
                            + System.getProperty("user.dir")
                            + ") or the repository checkout is incomplete.");
        }
        for (File file : moduleFiles) {
            getConnectorFiles(file, connectorNames, connectorPrefix, connectorFiles);
        }
        if (connectorNames.stream().anyMatch(connectorName -> connectorName.contains("cdc"))) {
            // copy connector-cdc-base
            String cdcBaseJar =
                    String.format("%s-%s.jar", "connector-cdc-base", getProjectVersion());
            Path cdcBaseJarPath =
                    Paths.get(
                            PROJECT_ROOT_PATH,
                            "seatunnel-connectors-v2",
                            "connector-cdc",
                            "connector-cdc-base",
                            "target",
                            cdcBaseJar);
            connectorFiles.add(new File(cdcBaseJarPath.toFile().getAbsolutePath()));
        }
        return connectorFiles;
    }

    private static void getConnectorFiles(
            File currentModule,
            Set<String> connectorNames,
            String connectorPrefix,
            List<File> connectors) {
        if (currentModule.isFile() || connectorNames.size() == connectors.size()) {
            return;
        }
        if (connectorNames.contains(currentModule.getName())) {
            File targetPath = new File(currentModule.getAbsolutePath() + File.separator + "target");
            File[] targetFiles = targetPath.listFiles();
            if (targetFiles == null) {
                throw new IllegalStateException(
                        "Connector module '"
                                + currentModule.getName()
                                + "' is required by the job config, but its build output directory does not exist: "
                                + targetPath.getAbsolutePath()
                                + ". Please build it before running e2e tests (e.g. ./mvnw -pl :"
                                + currentModule.getName()
                                + " -am package), or include it in the CI '-pl' module list.");
            }
            for (File file : targetFiles) {
                if (file.getName().startsWith(currentModule.getName())
                        && !file.getName().endsWith("javadoc.jar")
                        && !file.getName().endsWith("tests.jar")) {
                    connectors.add(file);
                    return;
                }
            }
        }

        if (currentModule.getName().startsWith(connectorPrefix)) {
            File[] moduleFiles = currentModule.listFiles();
            if (moduleFiles == null) {
                return;
            }
            for (File file : moduleFiles) {
                getConnectorFiles(file, connectorNames, connectorPrefix, connectors);
            }
        }
    }

    private static Set<String> getConnectors(
            Config jobConfig, Config connectorsMap, String pluginType) {
        List<? extends Config> connectorConfigList = jobConfig.getConfigList(pluginType);
        Map<String, String> connectors = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        ReadonlyConfig.fromConfig(connectorsMap.getConfig(pluginType)).toMap(connectors);
        return connectorConfigList.stream()
                .map(config -> config.getString("plugin_name"))
                .filter(connectors::containsKey)
                .map(connectors::get)
                .collect(Collectors.toSet());
    }

    public static Path getCurrentModulePath() {
        return Paths.get(System.getProperty("user.dir"));
    }

    public static File getResourcesFile(String confFile) {
        File file = new File(getCurrentModulePath() + "/src/test/resources" + confFile);
        if (file.exists()) {
            return file;
        }
        throw new IllegalArgumentException(confFile + " doesn't exist");
    }

    private static Config getConfig(File file) {
        return ConfigBuilder.of(file.toPath())
                .resolve(ConfigResolveOptions.defaults().setAllowUnresolved(true))
                .resolveWith(
                        ConfigFactory.systemProperties(),
                        ConfigResolveOptions.defaults().setAllowUnresolved(true));
    }

    public static void checkPathExist(String path) {
        Assertions.assertTrue(new File(path).exists(), path + " must exist");
    }

    public static List<TestContainer> discoverTestContainers() {
        try {
            final List<TestContainer> result = new LinkedList<>();
            ServiceLoader.load(TestContainer.class, Thread.currentThread().getContextClassLoader())
                    .iterator()
                    .forEachRemaining(result::add);
            boolean isTestInPR =
                    Boolean.parseBoolean(System.getenv().getOrDefault("TEST_IN_PR", "true"));
            boolean testAllContainer =
                    Boolean.parseBoolean(System.getenv().getOrDefault("RUN_ALL_CONTAINER", "true"));
            boolean testZetaContainer =
                    Boolean.parseBoolean(
                            System.getenv().getOrDefault("RUN_ZETA_CONTAINER", "true"));
            log.info(
                    "Test in PR: {}, Run all container: {}, Run zeta container: {}",
                    isTestInPR,
                    testAllContainer,
                    testZetaContainer);
            if (isTestInPR) {
                return filterByRunEngines(
                        result.stream()
                                .filter(container -> container.identifier().isTestInPR())
                                .filter(
                                        container -> {
                                            if (testAllContainer
                                                    || container.identifier().equals(FLINK_1_18)
                                                    || container.identifier().equals(FLINK_1_20)
                                                    || container.identifier().equals(SPARK_3_3)) {
                                                return true;
                                            }
                                            if (testZetaContainer) {
                                                return container
                                                        .identifier()
                                                        .getEngineType()
                                                        .equals(EngineType.SEATUNNEL);
                                            }
                                            return true;
                                        })
                                .collect(Collectors.toList()));
            } else {
                return filterByRunEngines(result);
            }
        } catch (ServiceConfigurationError e) {
            log.error("Could not load service provider for containers.", e);
            throw new FactoryException("Could not load service provider for containers.", e);
        }
    }

    /**
     * Keeps the containers of the engines listed in {@code RUN_ENGINES}.
     *
     * <p>When the variable is unset, blank, {@code all}, or matches none of the discovered
     * containers, every discovered container is kept, so an engine cannot silently disappear from a
     * suite. An engine name that cannot be parsed fails fast instead of being ignored.
     */
    private static List<TestContainer> filterByRunEngines(List<TestContainer> containers) {
        return filterByRunEngines(containers, System.getenv(RUN_ENGINES));
    }

    static List<TestContainer> filterByRunEngines(
            List<TestContainer> containers, String rawRunEngines) {
        if (StringUtils.isBlank(rawRunEngines)) {
            return containers;
        }
        Set<EngineType> engines = parseRunEngines(rawRunEngines);
        if (engines.isEmpty()) {
            return containers;
        }
        List<TestContainer> selected =
                containers.stream()
                        .filter(
                                container ->
                                        engines.contains(container.identifier().getEngineType()))
                        .collect(Collectors.toList());
        if (selected.isEmpty()) {
            log.warn(
                    "RUN_ENGINES[{}] matches none of the discovered containers, run them all",
                    rawRunEngines);
            return containers;
        }
        log.info("Run the containers of the engines: {}", rawRunEngines);
        return selected;
    }

    /** Parses {@code RUN_ENGINES}: engine names in any case, separated by commas. */
    private static Set<EngineType> parseRunEngines(String rawRunEngines) {
        Set<EngineType> engines = new HashSet<>();
        for (String engine : rawRunEngines.replace("[", "").replace("]", "").split(",")) {
            String name = engine.replace("\"", "").replace("'", "").trim();
            if (name.isEmpty() || "all".equalsIgnoreCase(name)) {
                continue;
            }
            if ("zeta".equalsIgnoreCase(name) || "seatunnel".equalsIgnoreCase(name)) {
                engines.add(EngineType.SEATUNNEL);
                continue;
            }
            try {
                engines.add(EngineType.valueOf(name.toUpperCase(Locale.ROOT)));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "Unsupported engine '"
                                + name
                                + "' in RUN_ENGINES, expected flink, spark, zeta or all",
                        e);
            }
        }
        return engines;
    }

    public static void copyFileIntoContainers(
            String fileName, String targetPath, GenericContainer<?> container) {
        Path path = getResourcesFile(fileName).toPath();
        copyFileIntoContainers(path, targetPath, container);
    }

    public static void copyFileIntoContainers(
            Path path, String targetPath, GenericContainer<?> container) {
        container.copyFileToContainer(MountableFile.forHostPath(path), targetPath);
    }

    public static List<String> getJVMThreadNames(GenericContainer<?> container)
            throws IOException, InterruptedException {
        return getJVMThreads(container).stream().map(Tuple2::getV1).collect(Collectors.toList());
    }

    public static Map<String, Integer> getJVMLiveObject(GenericContainer<?> container)
            throws IOException, InterruptedException {
        Container.ExecResult liveObjects =
                container.execInContainer("jmap", "-histo:live", getJVMProcessId(container));
        Assertions.assertEquals(0, liveObjects.getExitCode());
        String value = liveObjects.getStdout().trim();
        return Arrays.stream(value.split("\n"))
                .skip(2)
                .map(
                        str ->
                                Arrays.stream(str.split(" "))
                                        .filter(StringUtils::isNotEmpty)
                                        .collect(Collectors.toList()))
                .filter(list -> list.size() == 4)
                .collect(
                        Collectors.toMap(
                                list -> list.get(3),
                                list -> Integer.valueOf(list.get(1)),
                                (a, b) -> a));
    }

    public static List<Tuple2<String, String>> getJVMThreads(GenericContainer<?> container)
            throws IOException, InterruptedException {
        Container.ExecResult threads =
                container.execInContainer("jstack", getJVMProcessId(container));
        Assertions.assertEquals(0, threads.getExitCode());
        // Thread name line example
        // "hz.main.MetricsRegistry.thread-2" #232 prio=5 os_prio=0 tid=0x0000ffff3c003000 nid=0x5e
        // waiting on condition [0x0000ffff6cf3a000]
        return Arrays.stream(threads.getStdout().trim().split("\n\n"))
                .filter(s -> s.startsWith("\""))
                .map(
                        threadStr ->
                                new Tuple2<>(
                                        Arrays.stream(threadStr.split("\n"))
                                                .filter(s -> s.startsWith("\""))
                                                .map(s -> s.substring(1, s.lastIndexOf("\"")))
                                                .findFirst()
                                                .get(),
                                        threadStr))
                .collect(Collectors.toList());
    }

    private static String getJVMProcessId(GenericContainer<?> container)
            throws IOException, InterruptedException {
        Container.ExecResult processes = container.execInContainer("jps");
        Assertions.assertEquals(0, processes.getExitCode());
        Optional<String> server =
                Arrays.stream(processes.getStdout().trim().split("\n"))
                        .filter(s -> s.contains("SeaTunnelServer"))
                        .findFirst();
        Assertions.assertTrue(server.isPresent());
        return server.get().trim().split(" ")[0];
    }
}
