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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;

import com.hazelcast.internal.yaml.YamlException;
import com.hazelcast.internal.yaml.YamlLoader;
import com.hazelcast.internal.yaml.YamlMapping;
import com.hazelcast.internal.yaml.YamlNode;
import com.hazelcast.internal.yaml.YamlScalar;
import com.hazelcast.internal.yaml.YamlSequence;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Refuses to start the default quorum control plane over a legacy Hazelcast member configuration.
 *
 * <p>5.0.0 changes the default control plane from Hazelcast to the embedded quorum. An existing
 * installation that upgrades without touching {@code seatunnel.yaml} would silently start one
 * single-node quorum per host, and those nodes would never see each other, while the old {@code
 * hazelcast*.yaml} files still describe the former cluster. To prevent that, startup inspects the
 * configuration directory only when {@code seatunnel.yaml} does not select a backend: a Hazelcast
 * member file with a non-default join configuration (tcp-ip members, multicast, Kubernetes or other
 * discovery) fails startup and names both ways out — keep the Hazelcast plane with {@code
 * cluster.backend: hazelcast}, or convert the member list with {@code seatunnel-config-convert.sh}.
 *
 * <p>The join configurations shipped with the distribution (tcp-ip on {@code localhost} for {@code
 * hazelcast.yaml}, {@code localhost:5801}/{@code localhost:5802} for the master and worker files)
 * are treated as defaults and do not block startup.
 */
final class ClusterUpgradeGuard {

    private static final String SEATUNNEL_ROOT = "seatunnel";
    private static final String HAZELCAST_ROOT = "hazelcast";
    private static final String CLIENT_PREFIX = "hazelcast-client";

    /** Join member lists shipped with the distribution, by member file name. */
    private static final Map<String, List<String>> DEFAULT_TCP_IP_MEMBERS;

    static {
        List<String> masterAndWorker = Arrays.asList("localhost:5801", "localhost:5802");
        Map<String, List<String>> defaults = new HashMap<>();
        defaults.put("hazelcast.yaml", Arrays.asList("localhost"));
        defaults.put("hazelcast.yml", Arrays.asList("localhost"));
        defaults.put("hazelcast-master.yaml", masterAndWorker);
        defaults.put("hazelcast-master.yml", masterAndWorker);
        defaults.put("hazelcast-worker.yaml", masterAndWorker);
        defaults.put("hazelcast-worker.yml", masterAndWorker);
        DEFAULT_TCP_IP_MEMBERS = defaults;
    }

    private ClusterUpgradeGuard() {}

    /**
     * Rejects a legacy Hazelcast join configuration that would not be reachable from the default
     * quorum control plane.
     *
     * <p>Called after {@code seatunnel.yaml} is parsed. Local mode and an explicit backend are not
     * affected; the scan also stops once {@code seatunnel.yaml} declares {@code cluster.backend}.
     *
     * @param seaTunnelConfigFile the file {@code seatunnel.yaml} was loaded from, or {@code null}
     *     when it came from the classpath
     * @param engineConfig parsed engine configuration
     * @throws IllegalStateException when a legacy member file still configures a cluster and {@code
     *     seatunnel.yaml} does not select a backend
     */
    static void rejectLegacyHazelcastJoin(Path seaTunnelConfigFile, EngineConfig engineConfig) {
        if (seaTunnelConfigFile == null
                || engineConfig.getMode() == ExecutionMode.LOCAL
                || engineConfig.getClusterConfig().getBackend() != ClusterBackend.RAFT) {
            return;
        }
        Path configDir = seaTunnelConfigFile.toAbsolutePath().getParent();
        if (configDir == null || declaresBackend(seaTunnelConfigFile)) {
            return;
        }
        try (Stream<Path> files = Files.list(configDir)) {
            for (Path memberConfig :
                    files.filter(ClusterUpgradeGuard::isHazelcastMemberConfig)
                            .sorted()
                            .collect(Collectors.toList())) {
                String join = nonDefaultJoin(memberConfig);
                if (join != null) {
                    throw new IllegalStateException(
                            seaTunnelConfigFile.getFileName()
                                    + " does not select a control plane, and "
                                    + memberConfig.getFileName()
                                    + " still configures "
                                    + join
                                    + ". The 5.0.0 default is the quorum control plane, so this"
                                    + " would split the Hazelcast cluster into unrelated"
                                    + " single-node quorums. Either add"
                                    + " seatunnel.engine.cluster.backend: hazelcast to "
                                    + seaTunnelConfigFile.getFileName()
                                    + " to keep the Hazelcast control plane, or run"
                                    + " seatunnel-config-convert.sh --input "
                                    + memberConfig.getFileName()
                                    + " --metadata-dir <dir> to move the member list to the"
                                    + " quorum control plane.");
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Failed to inspect the Hazelcast configuration next to " + seaTunnelConfigFile,
                    e);
        }
    }

    private static boolean isHazelcastMemberConfig(Path file) {
        String name = file.getFileName().toString();
        return name.startsWith("hazelcast")
                && (name.endsWith(".yaml") || name.endsWith(".yml"))
                && !name.startsWith(CLIENT_PREFIX);
    }

    private static boolean declaresBackend(Path seaTunnelConfigFile) {
        YamlMapping root = load(seaTunnelConfigFile);
        if (root == null) {
            return false;
        }
        YamlMapping seatunnelRoot = root.childAsMapping(SEATUNNEL_ROOT);
        if (seatunnelRoot == null) {
            seatunnelRoot = root;
        }
        YamlMapping engine = seatunnelRoot.childAsMapping("engine");
        if (engine == null) {
            return false;
        }
        YamlMapping cluster = engine.childAsMapping("cluster");
        return cluster != null && cluster.child("backend") != null;
    }

    /**
     * Describes the non-default join configuration of a member file.
     *
     * @param memberConfig a {@code hazelcast*.yaml} file
     * @return a short description of the join configuration, or {@code null} when it matches the
     *     packaged defaults or does not configure joining at all
     */
    private static String nonDefaultJoin(Path memberConfig) {
        YamlMapping root = load(memberConfig);
        if (root == null) {
            return null;
        }
        YamlMapping hazelcast = root.childAsMapping(HAZELCAST_ROOT);
        if (hazelcast == null) {
            return null;
        }
        YamlMapping network = hazelcast.childAsMapping("network");
        YamlMapping join = network == null ? null : network.childAsMapping("join");
        if (join == null) {
            return null;
        }

        YamlMapping multicast = join.childAsMapping("multicast");
        if (multicast != null && isEnabled(multicast)) {
            return "multicast discovery";
        }
        for (String kind :
                new String[] {"kubernetes", "aws", "gcp", "azure", "discovery-strategies"}) {
            YamlNode node = join.child(kind);
            if (node instanceof YamlMapping && isEnabled((YamlMapping) node)) {
                return kind + " discovery";
            }
            if (node instanceof YamlSequence && ((YamlSequence) node).childCount() > 0) {
                return kind + " discovery";
            }
        }

        YamlMapping tcpIp = join.childAsMapping("tcp-ip");
        if (tcpIp == null || !isEnabled(tcpIp)) {
            return null;
        }
        List<String> members = tcpIpMembers(tcpIp);
        List<String> defaults = DEFAULT_TCP_IP_MEMBERS.get(memberConfig.getFileName().toString());
        if (defaults != null && defaults.equals(members)) {
            return null;
        }
        return members.isEmpty() ? "tcp-ip joining" : "tcp-ip members " + members;
    }

    private static List<String> tcpIpMembers(YamlMapping tcpIp) {
        YamlSequence members = tcpIp.childAsSequence("member-list");
        if (members == null) {
            members = tcpIp.childAsSequence("members");
        }
        List<String> values = new ArrayList<>();
        if (members == null) {
            return values;
        }
        for (YamlNode member : members.children()) {
            if (member instanceof YamlScalar) {
                Object value = ((YamlScalar) member).nodeValue();
                values.add(String.valueOf(value).trim());
            }
        }
        return values;
    }

    private static boolean isEnabled(YamlMapping mapping) {
        Boolean enabled = mapping.childAsScalarValue("enabled", Boolean.class);
        return enabled == null || enabled;
    }

    private static YamlMapping load(Path file) {
        try (InputStream in = Files.newInputStream(file)) {
            YamlNode root = YamlLoader.load(in);
            return root instanceof YamlMapping ? (YamlMapping) root : null;
        } catch (IOException | YamlException e) {
            // A file this guard cannot parse is not evidence of a legacy cluster; the Hazelcast
            // start path reports its own parse error if the file is the selected one.
            return null;
        }
    }
}
