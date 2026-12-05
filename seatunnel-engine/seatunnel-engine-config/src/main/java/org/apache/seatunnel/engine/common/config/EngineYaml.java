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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import org.apache.seatunnel.shade.org.apache.commons.lang3.text.StrSubstitutor;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;

/** Locates the deployment YAML before opening provider-specific configuration or services. */
public final class EngineYaml {
    private static final YAMLMapper YAML = new YAMLMapper();

    private EngineYaml() {}

    public static MemberConfiguration load(EngineConfig.ClusterRole role) {
        try (InputStream input = locate()) {
            byte[] yaml = input.readAllBytes();
            ClusterConfigurationProvider options = provider(yaml);
            MemberConfiguration configuration = options.loadMemberConfiguration(yaml, role);
            configuration.getEngineConfig().validateBackends();
            return configuration;
        } catch (IOException failure) {
            throw new IllegalArgumentException(
                    "Could not read the SeaTunnel engine configuration", failure);
        }
    }

    /**
     * Returns the configured cluster provider without loading member files or starting a member.
     */
    public static String clusterBackend() {
        try (InputStream input = locate()) {
            return selected(input.readAllBytes()).identifier();
        } catch (IOException failure) {
            throw new IllegalArgumentException(
                    "Could not read the SeaTunnel engine configuration", failure);
        }
    }

    public static ClusterConfigurationProvider clusterProvider() {
        try (InputStream input = locate()) {
            return provider(input.readAllBytes());
        } catch (IOException failure) {
            throw new IllegalArgumentException(
                    "Could not read the SeaTunnel engine configuration", failure);
        }
    }

    private static ClusterConfigurationProvider provider(byte[] yaml) throws IOException {
        BackendOptions selected = selected(yaml);
        BackendOptions options =
                selected.memberTransport().equals(selected.identifier())
                        ? selected
                        : BackendOptions.resolve(
                                BackendOptions.Role.CLUSTER, selected.memberTransport());
        if (!(options instanceof ClusterConfigurationProvider)) {
            throw new IllegalArgumentException(
                    "No member configuration provider installed for " + options.identifier());
        }
        return (ClusterConfigurationProvider) options;
    }

    private static BackendOptions selected(byte[] yaml) throws IOException {
        String name = engine(yaml).path("cluster").path("backend").asText(null);
        return BackendOptions.resolve(
                BackendOptions.Role.CLUSTER, name == null ? null : resolve(name).trim());
    }

    static EngineConfig read(byte[] yaml) {
        try {
            EngineConfig settings = new EngineConfig();
            EngineConfigReader.read(engine(yaml), settings, EngineYaml::resolve);
            return settings;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid SeaTunnel engine YAML", failure);
        }
    }

    private static JsonNode engine(byte[] yaml) throws IOException {
        JsonNode root = YAML.readTree(yaml);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("Expected a mapping in the SeaTunnel engine YAML");
        }
        return (root.has("seatunnel") ? root.get("seatunnel") : root).path("engine");
    }

    private static String resolve(String value) {
        return StrSubstitutor.replaceSystemProperties(value);
    }

    private static InputStream locate() throws IOException {
        ClassLoader loader = EngineYaml.class.getClassLoader();
        String configured = System.getProperty("seatunnel.config");
        if (configured != null) {
            if (!configured.startsWith("classpath:")) {
                return Files.newInputStream(Path.of(configured));
            }
            String resource = configured.substring("classpath:".length());
            URL url =
                    loader.getResource(resource.startsWith("/") ? resource.substring(1) : resource);
            if (url == null) {
                throw new IOException("Missing SeaTunnel configuration " + configured);
            }
            return url.openStream();
        }
        String[] names = {"seatunnel.yaml", "seatunnel.yml"};
        for (String name : names) {
            if (Files.isRegularFile(Path.of(name))) {
                return Files.newInputStream(Path.of(name));
            }
        }
        for (String name : names) {
            URL url = loader.getResource(name);
            if (url != null) {
                return url.openStream();
            }
        }
        throw new IOException("Could not locate seatunnel.yaml or seatunnel.yml");
    }
}
