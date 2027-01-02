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

package org.apache.seatunnel.core.starter.utils;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.google.common.base.Preconditions;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigRenderOptions;

import org.apache.seatunnel.api.configuration.ConfigShade;
import org.apache.seatunnel.api.configuration.util.ConfigMapPathUtils;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.config.TypesafeConfigUtils;
import org.apache.seatunnel.common.utils.JsonUtils;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.function.BiFunction;

/** Config shade utilities */
@Slf4j
public final class ConfigShadeUtils {

    private static final String SHADE_IDENTIFIER_OPTION = "shade.identifier";
    private static final String SHADE_PROPS_OPTION = "shade.properties";
    private static final String SHADE_OPTIONS_OPTION = "shade.options";

    public static final String[] DEFAULT_SENSITIVE_KEYWORDS =
            new String[] {"password", "username", "auth", "token", "access_key", "secret_key"};

    private static final String[] DEFAULT_LOG_MASK_ONLY_KEYWORDS =
            new String[] {
                "sasl.jaas.config",
                "community",
                "client_secret",
                "security_token",
                "connection_string",
                "dlf.access-key-id",
                "dlf.access-key-secret",
                "consumer_key",
                "consumer_secret",
                // the FieldEncrypt transform's encryption key; "key" under source/sink is data
                "transform.key"
            };

    private static final Map<String, ConfigShade> CONFIG_SHADES = new HashMap<>();

    private static final ConfigShade DEFAULT_SHADE = new DefaultConfigShade();

    static {
        ServiceLoader<ConfigShade> serviceLoader = ServiceLoader.load(ConfigShade.class);
        Iterator<ConfigShade> it = serviceLoader.iterator();
        it.forEachRemaining(
                configShade -> {
                    CONFIG_SHADES.put(configShade.getIdentifier(), configShade);
                });
        log.info("Load config shade spi: {}", CONFIG_SHADES.keySet());
    }

    private static class DefaultConfigShade implements ConfigShade {
        private static final String IDENTIFIER = "default";

        @Override
        public String getIdentifier() {
            return IDENTIFIER;
        }

        @Override
        public String encrypt(String content) {
            return content;
        }

        @Override
        public String decrypt(String content) {
            return content;
        }
    }

    public static String encryptOption(String identifier, String content) {
        ConfigShade configShade = CONFIG_SHADES.getOrDefault(identifier, DEFAULT_SHADE);
        return configShade.encrypt(content);
    }

    public static String decryptOption(String identifier, String content) {
        ConfigShade configShade = CONFIG_SHADES.getOrDefault(identifier, DEFAULT_SHADE);
        return configShade.decrypt(content);
    }

    public static Config decryptConfig(Config config) {
        String identifier =
                TypesafeConfigUtils.getConfig(
                        config.hasPath(Constants.ENV)
                                ? config.getConfig(Constants.ENV)
                                : ConfigFactory.empty(),
                        SHADE_IDENTIFIER_OPTION,
                        DEFAULT_SHADE.getIdentifier());
        Map<String, Object> props =
                TypesafeConfigUtils.getConfig(
                        config.hasPath(Constants.ENV)
                                ? config.getConfig(Constants.ENV)
                                : ConfigFactory.empty(),
                        SHADE_PROPS_OPTION,
                        new HashMap<>());
        return decryptConfig(identifier, config, props);
    }

    public static Config encryptConfig(Config config) {
        String identifier =
                TypesafeConfigUtils.getConfig(
                        config.hasPath(Constants.ENV)
                                ? config.getConfig(Constants.ENV)
                                : ConfigFactory.empty(),
                        SHADE_IDENTIFIER_OPTION,
                        DEFAULT_SHADE.getIdentifier());
        Map<String, Object> props =
                TypesafeConfigUtils.getConfig(
                        config.hasPath(Constants.ENV)
                                ? config.getConfig(Constants.ENV)
                                : ConfigFactory.empty(),
                        SHADE_PROPS_OPTION,
                        new HashMap<>());
        return encryptConfig(identifier, config, props);
    }

    private static Config decryptConfig(
            String identifier, Config config, Map<String, Object> props) {
        return processConfig(identifier, config, true, props);
    }

    private static Config encryptConfig(
            String identifier, Config config, Map<String, Object> props) {
        return processConfig(identifier, config, false, props);
    }

    @SuppressWarnings("unchecked")
    private static Config processConfig(
            String identifier, Config config, boolean isDecrypted, Map<String, Object> props) {
        String jsonString = config.root().render(ConfigRenderOptions.concise());
        ObjectNode jsonNodes = JsonUtils.parseObject(jsonString);
        Map<String, Object> configMap = JsonUtils.toMap(jsonNodes);

        List<Map<String, Object>> sources =
                (List<Map<String, Object>>) configMap.get(Constants.SOURCE);
        List<Map<String, Object>> sinks = (List<Map<String, Object>>) configMap.get(Constants.SINK);
        List<Map<String, Object>> transforms =
                (List<Map<String, Object>>)
                        configMap.getOrDefault(Constants.TRANSFORM, new ArrayList<>());

        Preconditions.checkArgument(
                sources != null && !sources.isEmpty(),
                "Miss <Source> config! Please check the config file.");
        Preconditions.checkArgument(
                sinks != null && !sinks.isEmpty(),
                "Miss <Sink> config! Please check the config file.");
        try {
            ConfigShade configShade = CONFIG_SHADES.getOrDefault(identifier, DEFAULT_SHADE);
            if (Base64ConfigShade.IDENTIFIER.equals(identifier)) {
                log.warn(
                        "Config shade '{}' encodes sensitive options, it does not encrypt them:"
                                + " anyone who reads the config can decode the values.",
                        Base64ConfigShade.IDENTIFIER);
            }
            // call open method before the encrypt/decrypt
            configShade.open(props);

            Set<String> sensitiveOptions = new HashSet<>(getSensitiveOptions(config));
            sensitiveOptions.addAll(Arrays.asList(configShade.sensitiveOptions()));
            BiFunction<String, Object, Object> processFunction =
                    (key, value) -> {
                        if (value instanceof List) {
                            List<String> list = (List<String>) value;
                            List<String> processedList = new ArrayList<>();
                            for (String element : list) {
                                processedList.add(
                                        isDecrypted
                                                ? configShade.decrypt(element)
                                                : configShade.encrypt(element));
                            }
                            return processedList;
                        } else {
                            return isDecrypted
                                    ? configShade.decrypt((String) value)
                                    : configShade.encrypt((String) value);
                        }
                    };

            sources.forEach(
                    source -> {
                        for (String sensitiveOption : sensitiveOptions) {
                            source.computeIfPresent(sensitiveOption, processFunction);
                        }
                    });
            sinks.forEach(
                    sink -> {
                        for (String sensitiveOption : sensitiveOptions) {
                            sink.computeIfPresent(sensitiveOption, processFunction);
                        }
                    });
            transforms.forEach(
                    transform -> {
                        for (String sensitiveOption : sensitiveOptions) {
                            transform.computeIfPresent(sensitiveOption, processFunction);
                        }
                    });
            configMap.put(Constants.SOURCE, sources);
            configMap.put(Constants.SINK, sinks);
            configMap.put(Constants.TRANSFORM, transforms);
            return ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(configMap));
        } catch (Exception e) {
            // Log desensitized error information
            log.error(
                    "Failed to {} config with identifier: {}",
                    isDecrypted ? "decrypt" : "encrypt",
                    identifier,
                    e);
            // Rethrow exception without sensitive information
            throw new IllegalArgumentException(
                    String.format(
                            "Failed to %s config. Please check your configuration.",
                            isDecrypted ? "decrypt" : "encrypt"),
                    e);
        }
    }

    public static Set<String> getSensitiveOptions(Config config) {
        Set<String> sensitiveOptions =
                new HashSet<>(
                        TypesafeConfigUtils.getConfig(
                                config != null && config.hasPath(Constants.ENV)
                                        ? config.getConfig(Constants.ENV)
                                        : ConfigFactory.empty(),
                                SHADE_OPTIONS_OPTION,
                                new ArrayList<>()));
        sensitiveOptions.addAll(Arrays.asList(DEFAULT_SENSITIVE_KEYWORDS));
        return sensitiveOptions;
    }

    /**
     * Returns option names used only for parsed-config log masking.
     *
     * <p>This method extends the encryption/decryption option list with log-only option names.
     * Adding entries here changes only the rendered log output and does not change how existing
     * configs are encrypted or decrypted.
     */
    public static Set<String> getLogDesensitizationOptions(Config config) {
        Set<String> sensitiveOptions = getSensitiveOptions(config);
        sensitiveOptions.addAll(Arrays.asList(DEFAULT_LOG_MASK_ONLY_KEYWORDS));
        return sensitiveOptions;
    }

    public static class Base64ConfigShade implements ConfigShade {

        private static final Base64.Encoder ENCODER = Base64.getEncoder();

        private static final Base64.Decoder DECODER = Base64.getDecoder();

        private static final String IDENTIFIER = "base64";

        @Override
        public String getIdentifier() {
            return IDENTIFIER;
        }

        @Override
        public String encrypt(String content) {
            return ENCODER.encodeToString(content.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public String decrypt(String content) {
            return new String(DECODER.decode(content));
        }
    }
}
