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

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigParseOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigRenderOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigResolveOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigSyntax;
import org.apache.seatunnel.shade.com.typesafe.config.impl.Parseable;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ConfigAdapter;
import org.apache.seatunnel.api.configuration.util.ConfigMapPathUtils;
import org.apache.seatunnel.api.sink.TablePlaceholder;
import org.apache.seatunnel.common.utils.ConfigValueUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.common.utils.ParserException;
import org.apache.seatunnel.common.utils.PlaceholderUtils;
import org.apache.seatunnel.core.starter.exception.ConfigCheckException;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.seatunnel.common.utils.ConfigValueUtils.isStructured;
import static org.apache.seatunnel.common.utils.ConfigValueUtils.parseStructuredValueForKey;
import static org.apache.seatunnel.common.utils.ConfigValueUtils.parseValue;
import static org.apache.seatunnel.common.utils.PlaceholderUtils.isPlaceholder;

/** Used to build the {@link Config} from config file. */
@Slf4j
public class ConfigBuilder {

    public static final ConfigRenderOptions CONFIG_RENDER_OPTIONS =
            ConfigRenderOptions.concise().setFormatted(true);

    private static final String MASKED_VALUE = "******";
    private static final String CONFIG_PATH_SEPARATOR = ".";
    // Treat common option separators as equivalent when matching config paths in logs.
    private static final Pattern CONFIG_OPTION_SEPARATOR_PATTERN = Pattern.compile("[._-]+");

    private static final String PLACEHOLDER_REGEX = "\\$\\{([^:{}]+)(?::[^}]*)?\\}";

    private ConfigBuilder() {
        // utility class and cannot be instantiated
    }

    private static Config ofInner(@NonNull Path filePath, List<String> variables) {
        Config config =
                ConfigFactory.parseFile(filePath.toFile())
                        .resolve(ConfigResolveOptions.defaults().setAllowUnresolved(true));
        return ConfigShadeUtils.decryptConfig(backfillUserVariables(config, variables));
    }

    public static Config of(@NonNull String filePath) {
        Path path = Paths.get(filePath);
        return of(path);
    }

    public static Config of(@NonNull String filePath, List<String> variables) {
        Path path = Paths.get(filePath);
        return of(path, variables);
    }

    public static Config of(@NonNull Path filePath) {
        return of(filePath, null);
    }

    public static Config of(@NonNull Path filePath, List<String> variables) {
        log.info("Loading config file from path: {}", filePath);
        Optional<ConfigAdapter> adapterSupplier = ConfigAdapterUtils.selectAdapter(filePath);
        Config config =
                adapterSupplier
                        .map(adapter -> of(adapter, filePath, variables))
                        .orElseGet(() -> ofInner(filePath, variables));
        log.info(
                "Parsed config file: \n{}",
                mapToString(
                        configDesensitization(
                                config.root().unwrapped(),
                                ConfigShadeUtils.getLogDesensitizationOptions(config))));
        return config;
    }

    public static Config of(@NonNull Map<String, Object> objectMap) {
        log.info("Loading config file from objectMap");
        Config config =
                ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(objectMap))
                        .resolve(ConfigResolveOptions.defaults().setAllowUnresolved(true))
                        .resolveWith(
                                ConfigFactory.systemProperties(),
                                ConfigResolveOptions.defaults().setAllowUnresolved(true));
        log.info(
                "Parsed config file: \n{}",
                mapToString(
                        configDesensitization(
                                config.root().unwrapped(),
                                ConfigShadeUtils.getLogDesensitizationOptions(config))));
        return config;
    }

    public static Map<String, Object> configDesensitization(
            Map<String, Object> configMap, Set<String> sensitiveKeywords) {
        Set<String> normalizedSensitiveKeywords =
                sensitiveKeywords.stream()
                        .map(ConfigBuilder::normalizeConfigOption)
                        .collect(Collectors.toSet());
        return configDesensitization(configMap, normalizedSensitiveKeywords, null);
    }

    /**
     * Recursively builds a masked copy of the config map.
     *
     * <p>The accumulated {@code parentPath} preserves dotted option context after HOCON has
     * expanded paths into nested maps.
     */
    private static Map<String, Object> configDesensitization(
            Map<String, Object> configMap,
            Set<String> normalizedSensitiveKeywords,
            String parentPath) {
        return configMap.entrySet().stream()
                .collect(
                        LinkedHashMap::new,
                        (m, p) -> {
                            String key = p.getKey();
                            Object value = p.getValue();
                            String configPath =
                                    parentPath == null
                                            ? key
                                            : parentPath + CONFIG_PATH_SEPARATOR + key;
                            if (isSensitiveOption(key, configPath, normalizedSensitiveKeywords)) {
                                if (value instanceof List<?>) {
                                    List<Object> maskedList =
                                            ((List<?>) value)
                                                    .stream()
                                                            .map(v -> MASKED_VALUE)
                                                            .collect(Collectors.toList());
                                    m.put(key, maskedList);
                                } else {
                                    m.put(key, MASKED_VALUE);
                                }
                            } else if (value instanceof String
                                    && ((String) value)
                                            .regionMatches(true, 0, "jdbc:", 0, "jdbc:".length())) {
                                m.put(key, MASKED_VALUE);
                            } else {
                                if (value instanceof Map<?, ?>) {
                                    m.put(
                                            key,
                                            configDesensitization(
                                                    (Map<String, Object>) value,
                                                    normalizedSensitiveKeywords,
                                                    configPath));
                                } else if (value instanceof List<?>) {
                                    List<?> listValue = (List<?>) value;
                                    List<Object> newList =
                                            listValue.stream()
                                                    .map(
                                                            v -> {
                                                                if (v instanceof Map<?, ?>) {
                                                                    return configDesensitization(
                                                                            (Map<String, Object>) v,
                                                                            normalizedSensitiveKeywords,
                                                                            configPath);
                                                                } else {
                                                                    return v;
                                                                }
                                                            })
                                                    .collect(Collectors.toList());
                                    m.put(key, newList);
                                } else {
                                    m.put(key, value);
                                }
                            }
                        },
                        LinkedHashMap::putAll);
    }

    /**
     * Checks whether the current option should be masked in the parsed-config log.
     *
     * <p>The matcher compares both the leaf key and the accumulated config path. Option separators
     * '.', '_' and '-' are treated as equivalent, so paths like {@code
     * kafka.config.sasl.jaas.config} can match {@code sasl.jaas.config}. Suffix matching is applied
     * only to multi-segment sensitive options such as {@code access_key}; single-word options such
     * as {@code token} still require an exact leaf-key or full-path match.
     */
    private static boolean isSensitiveOption(
            String key, String configPath, Set<String> normalizedSensitiveKeywords) {
        String normalizedKey = normalizeConfigOption(key);
        String normalizedConfigPath = normalizeConfigOption(configPath);
        if (normalizedSensitiveKeywords.contains(normalizedKey)
                || normalizedSensitiveKeywords.contains(normalizedConfigPath)) {
            return true;
        }
        return normalizedSensitiveKeywords.stream()
                .filter(ConfigBuilder::isMultiSegmentOption)
                .anyMatch(
                        sensitiveKeyword -> normalizedConfigPath.endsWith("_" + sensitiveKeyword));
    }

    /**
     * Normalizes common option separator styles so equivalent config names can share one matching
     * rule.
     */
    private static String normalizeConfigOption(String option) {
        return CONFIG_OPTION_SEPARATOR_PATTERN.matcher(option.toLowerCase()).replaceAll("_");
    }

    private static boolean isMultiSegmentOption(String option) {
        return option.contains("_");
    }

    public static Config of(
            @NonNull ConfigAdapter configAdapter, @NonNull Path filePath, List<String> variables) {
        log.info("With config adapter spi {}", configAdapter.getClass().getName());
        try {
            Map<String, Object> flattenedMap = configAdapter.loadConfig(filePath);
            Config config =
                    ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(flattenedMap));
            return ConfigShadeUtils.decryptConfig(backfillUserVariables(config, variables));
        } catch (ParserException | IllegalArgumentException | ConfigCheckException e) {
            throw e;
        } catch (Exception warn) {
            log.warn(
                    "Loading config failed with spi {}, fallback to HOCON loader.",
                    configAdapter.getClass().getName());
            return ofInner(filePath, variables);
        }
    }

    private static Config backfillUserVariables(Config config, List<String> variables) {
        Map<String, String> userConfigMap = extractUserVariables(variables);
        Config resolvedConfig = substituteUserConfig(config, userConfigMap);

        Map<String, Object> resolvedConfigMap = resolvedConfig.root().unwrapped();

        Map<String, String> defaultConfigMap = new HashMap<>();
        processVariablesMap(resolvedConfigMap, userConfigMap, defaultConfigMap);

        // unwrapped() drops the quoting of literal keys, so re-quote before parsing the map.
        return ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(resolvedConfigMap));
    }

    private static String buildParseErrorMessage(Map<String, String> parseErrors) {
        String details =
                parseErrors.entrySet().stream()
                        .map(e -> "  - " + e.getKey() + ": " + e.getValue())
                        .collect(Collectors.joining("\n"));
        return "Failed to parse "
                + parseErrors.size()
                + " -i variable(s):\n"
                + details
                + "\nPlease fix the listed keys and re-run.";
    }

    public static Config substituteUserConfig(
            Config originalConfig, Map<String, String> userConfigMap) {
        Map<String, Object> parsedUserValues = new LinkedHashMap<>();
        Map<String, String> parseErrors = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : userConfigMap.entrySet()) {
            try {
                parsedUserValues.put(entry.getKey(), parseValue(entry.getValue()).unwrapped());
            } catch (ConfigValueUtils.StructuredValueParseException e) {
                parseErrors.put(entry.getKey(), e.getMessage());
            }
        }
        if (!parseErrors.isEmpty()) {
            throw new ConfigCheckException(buildParseErrorMessage(parseErrors));
        }

        Config userConfig =
                ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(parsedUserValues));

        Config systemConfig =
                Parseable.newProperties(
                                System.getProperties(),
                                ConfigParseOptions.defaults()
                                        .setOriginDescription("system properties"))
                        .parse()
                        .toConfig();

        // Priority: userConfig > systemProperties
        Map<String, Object> mergedMap = new LinkedHashMap<>(systemConfig.root().unwrapped());
        mergedMap.putAll(userConfig.root().unwrapped());
        Config sourceConfig =
                ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(mergedMap));

        return originalConfig.resolveWith(
                sourceConfig, ConfigResolveOptions.defaults().setAllowUnresolved(true));
    }

    /**
     * Extracts user variables into a map by splitting each entry on '='.
     *
     * <p>Inputs like {@code -i 'k1= , k2=v2'} or {@code -i ' =v1,k2=v2'} have ambiguous semantics,
     * so both key and value are trimmed.
     *
     * <p>Empty values are allowed, but empty keys, duplicate keys, system placeholder keys are
     * rejected.
     *
     * <p>Entries without '=' are silently skipped.
     *
     * @param variables the {@code -i} variables from CLI
     * @return map stores trimmed key and value
     */
    public static Map<String, String> extractUserVariables(List<String> variables) {
        Map<String, String> userConfigMap = new LinkedHashMap<>();

        if (variables == null || variables.isEmpty()) {
            return userConfigMap;
        }

        for (String variable : variables) {
            if (variable == null) {
                continue;
            }

            String[] pair = variable.split("=", 2);

            if (pair.length != 2) {
                continue;
            }

            String userValueString = pair[1].trim();

            String userKey = getUserKey(pair, userConfigMap);

            userConfigMap.put(userKey, userValueString);
        }

        return userConfigMap;
    }

    private static String getUserKey(String[] pair, Map<String, String> userConfigMap) {
        String userKey = pair[0].trim();

        if (userKey.isEmpty()) {
            throw new ConfigCheckException("Invalid -i variable: empty key: '" + pair[0] + "'");
        }

        if (TablePlaceholder.isSystemPlaceholder(userKey)) {
            throw new ConfigCheckException(
                    "System placeholders cannot be used. Incorrect config parameter: " + userKey);
        }

        if (userConfigMap.containsKey(userKey)) {
            throw new ConfigCheckException(
                    "Duplicate -i variable key detected: '"
                            + userKey
                            + "'. Please remove duplicate keys.");
        }
        return userKey;
    }

    private static void processVariablesMap(
            Map<String, Object> mapValue,
            Map<String, String> userConfigMap,
            Map<String, String> defaultConfigMap) {
        mapValue.forEach(
                (innerKey, innerValue) -> {
                    if (innerValue instanceof Map) {
                        processVariablesMap(
                                (Map<String, Object>) innerValue, userConfigMap, defaultConfigMap);
                    } else if (innerValue instanceof List) {
                        mapValue.put(
                                innerKey,
                                processVariablesList(
                                        innerKey,
                                        (List<?>) innerValue,
                                        userConfigMap,
                                        defaultConfigMap));
                    } else {
                        processVariable(
                                innerKey, innerValue, mapValue, userConfigMap, defaultConfigMap);
                    }
                });
    }

    private static List<?> processVariablesList(
            String key,
            List<?> list,
            Map<String, String> userConfigMap,
            Map<String, String> defaultConfigMap) {
        return list.stream()
                .map(
                        variable -> {
                            if (variable instanceof String) {
                                String variableString = (String) variable;

                                String replacedValue =
                                        PlaceholderUtils.processPlaceholders(
                                                variableString,
                                                TablePlaceholder::isSystemPlaceholder,
                                                userConfigMap,
                                                defaultConfigMap);
                                if (!replacedValue.equals(variableString)) {
                                    if (isPlaceholder(variableString)) {
                                        String rawUserValue =
                                                PlaceholderUtils
                                                        .getRawUserValueForSinglePlaceholder(
                                                                variableString, userConfigMap);
                                        if (rawUserValue != null) {
                                            return parseValue(rawUserValue);
                                        } else if (isStructured(replacedValue)) {
                                            return parseStructuredValueForKey(key, replacedValue);
                                        } else {
                                            return StringUtils.unwrap(replacedValue, "\"");
                                        }
                                    }
                                    // Mixed text: keep the assembled value as-is. Boundary quotes
                                    // here are intentional content (e.g. SQL/filter literals), not
                                    // standalone type syntax.
                                    return replacedValue;
                                }

                            } else if (variable instanceof Map) {
                                processVariablesMap(
                                        (Map<String, Object>) variable,
                                        userConfigMap,
                                        defaultConfigMap);
                                return variable;
                            } else if (variable instanceof List) {
                                return processVariablesList(
                                        key, (List<?>) variable, userConfigMap, defaultConfigMap);
                            }
                            return variable;
                        })
                .collect(Collectors.toList());
    }

    private static void processVariable(
            String variableKey,
            Object variableValue,
            Map<String, Object> parentMap,
            Map<String, String> userConfigMap,
            Map<String, String> defaultConfigMap) {
        if (Objects.isNull(variableValue)) {
            return;
        }
        String variableString = variableValue.toString();
        String replacedValue =
                PlaceholderUtils.processPlaceholders(
                        variableString,
                        TablePlaceholder::isSystemPlaceholder,
                        userConfigMap,
                        defaultConfigMap);

        if (!replacedValue.equals(variableString)) {
            if (isPlaceholder(variableString)) {
                String rawUserValue =
                        PlaceholderUtils.getRawUserValueForSinglePlaceholder(
                                variableString, userConfigMap);
                if (rawUserValue != null) {
                    variableValue = parseValue(rawUserValue);
                } else if (isStructured(replacedValue)) {
                    variableValue = parseStructuredValueForKey(variableKey, replacedValue);
                } else {
                    variableValue = StringUtils.unwrap(replacedValue, "\"");
                }
            } else {
                // Mixed text: keep the assembled value as-is. Boundary quotes here are
                // intentional content (e.g. SQL/filter literals), not standalone type syntax.
                variableValue = replacedValue;
            }
            parentMap.put(variableKey, variableValue);
        }
    }

    @Deprecated
    public static List<String> extractPlaceholder(String input) {
        Pattern pattern = Pattern.compile(PLACEHOLDER_REGEX);
        Matcher matcher = pattern.matcher(input);
        List<String> placeholders = new ArrayList<>();

        while (matcher.find()) {
            placeholders.add(matcher.group(1));
        }

        return placeholders;
    }

    public static String mapToString(Map<String, Object> configMap) {
        ConfigParseOptions configParseOptions =
                ConfigParseOptions.defaults().setSyntax(ConfigSyntax.JSON);
        Config config =
                ConfigFactory.parseString(JsonUtils.toJsonString(configMap), configParseOptions)
                        .resolve(ConfigResolveOptions.defaults().setAllowUnresolved(true))
                        .resolveWith(
                                ConfigFactory.systemProperties(),
                                ConfigResolveOptions.defaults().setAllowUnresolved(true));
        return config.root().render(CONFIG_RENDER_OPTIONS);
    }
}
