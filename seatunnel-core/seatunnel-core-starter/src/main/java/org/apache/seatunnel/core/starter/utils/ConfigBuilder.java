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
import org.apache.seatunnel.shade.com.typesafe.config.ConfigException;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigIncludeContext;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigIncluder;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigIncluderClasspath;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigIncluderFile;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigIncluderURL;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigObject;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigParseOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigRenderOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigResolveOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigResolver;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigSyntax;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigUtil;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValue;
import org.apache.seatunnel.shade.com.typesafe.config.impl.Parseable;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ConfigAdapter;
import org.apache.seatunnel.api.configuration.util.ConfigMapPathUtils;
import org.apache.seatunnel.api.sink.TablePlaceholder;
import org.apache.seatunnel.common.utils.ConfigValueUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.common.utils.ParserException;
import org.apache.seatunnel.core.starter.exception.ConfigCheckException;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.seatunnel.common.utils.PlaceholderUtils.replacePlaceholders;

/** Used to build the {@link Config} from config file. */
@Slf4j
public class ConfigBuilder {

    public static final ConfigRenderOptions CONFIG_RENDER_OPTIONS =
            ConfigRenderOptions.concise().setFormatted(true);

    private static final String PLACEHOLDER_REGEX = "\\$\\{([^:{}]+)(?::[^}]*)?\\}";
    private static final Pattern SUBMITTED_PLACEHOLDER =
            Pattern.compile("\\$\\{([^:{}]+)(?::([^}]*))?\\}");
    private static final String MASKED_VALUE = "******";
    private static final String CONFIG_PATH_SEPARATOR = ".";
    // Treat common option separators as equivalent when matching config paths in logs.
    private static final Pattern CONFIG_OPTION_SEPARATOR_PATTERN = Pattern.compile("[._-]+");

    // The query variable parser rejects includes. Config substitution resolves without reading
    // engine environment variables or system properties.
    private static final ConfigParseOptions SUBMITTED_VALUE_PARSE_OPTIONS =
            ConfigParseOptions.defaults().setIncluder(new RejectingIncluder());
    private static final ConfigResolveOptions SUBMITTED_CONFIG_RESOLVE_OPTIONS =
            ConfigResolveOptions.noSystem().setAllowUnresolved(true);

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
        } catch (ParserException | IllegalArgumentException e) {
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

        processVariablesMap(
                resolvedConfigMap,
                placeholder -> true,
                placeholder ->
                        userConfigMap.containsKey(placeholder)
                                ? userConfigMap.get(placeholder)
                                : System.getProperty(placeholder));

        // unwrapped() drops the quoting of literal keys, so re-quote before parsing the map.
        return ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(resolvedConfigMap));
    }

    /**
     * Applies variables to a job config that was submitted to a running engine, for example through
     * the REST API, with the same rules as {@code -i} on the command line.
     *
     * <p>Two things differ from the command line, because this process belongs to the engine rather
     * than to the submitter: placeholders are never resolved from the system properties or the
     * environment variables of this process, and a structured value cannot {@code include} a file
     * or URL. Placeholders without a variable are left as they are, as on the command line, and
     * sink table placeholders such as {@code ${table_name}} are always left for the sink.
     *
     * @param config the parsed job config
     * @param variables variable names and raw values, with names already checked by the caller
     * @return the config with the variables applied
     * @throws IllegalArgumentException if a value cannot be parsed or a placeholder cannot be
     *     resolved; the message never contains a value
     */
    public static Config substituteVariables(
            @NonNull Config config, @NonNull Map<String, String> variables) {
        return substituteVariables(config, variables, Collections.emptyMap());
    }

    /**
     * Applies query variables using CLI value syntax and JSON body variables using their original
     * JSON types. The caller rejects duplicate paths across the two inputs.
     */
    public static Config substituteVariables(
            @NonNull Config config,
            @NonNull Map<String, String> queryVariables,
            @NonNull Map<String, Object> bodyVariables) {
        Map<String, Object> userValues = new LinkedHashMap<>();
        queryVariables.forEach(
                (key, value) -> userValues.put(key, parseSubmittedValue(key, value)));
        userValues.putAll(bodyVariables);
        // HOCON may concatenate native references with literal template text. Hide request
        // strings containing dollar signs until the quoted-template interpolation is finished.
        SubmittedStrings submittedStrings = new SubmittedStrings();
        userValues.replaceAll((key, value) -> mapStrings(value, submittedStrings::protect));
        Map<String, Object> resolvedConfigMap;
        try {
            Config variableConfig =
                    ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(userValues));
            // The resolver supplies missing references before optional references disappear, while
            // preserving internal references without merging request keys into the job config.
            Config resolvedConfig =
                    config.resolve(
                            SUBMITTED_CONFIG_RESOLVE_OPTIONS.appendResolver(
                                    new SubmittedVariableResolver(variableConfig.root(), null)));
            if (!resolvedConfig.isResolved()) {
                // Included configs may prefix references; retain resolveWith's root lookup for
                // required references that the resolver could not find.
                resolvedConfig =
                        resolvedConfig.resolveWith(
                                variableConfig, SUBMITTED_CONFIG_RESOLVE_OPTIONS);
            }
            resolvedConfigMap = resolvedConfig.root().unwrapped();
        } catch (ConfigException e) {
            // Typesafe messages render the partly substituted value, so only the line is kept
            int line = e.origin() == null ? -1 : e.origin().lineNumber();
            throw new IllegalArgumentException(
                    "Cannot apply variables to the job config"
                            + (line > 0 ? " at line " + line : "")
                            + ": a placeholder has no variable, or a variable does not fit where"
                            + " it is used");
        }

        resolvedConfigMap.replaceAll(
                (key, value) ->
                        mapStrings(
                                value,
                                text ->
                                        substituteSubmittedValue(
                                                text,
                                                queryVariables,
                                                bodyVariables,
                                                submittedStrings)));
        return ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(resolvedConfigMap));
    }

    private static Object mapStrings(Object value, Function<String, Object> replace) {
        if (value instanceof Map) {
            Map<String, Object> result = new LinkedHashMap<>();
            ((Map<String, Object>) value)
                    .forEach((key, nested) -> result.put(key, mapStrings(nested, replace)));
            return result;
        }
        if (value instanceof List) {
            return ((List<?>) value)
                    .stream()
                            .map(nested -> mapStrings(nested, replace))
                            .collect(Collectors.toList());
        }
        return value instanceof String ? replace.apply((String) value) : value;
    }

    /** A whole placeholder can yield a typed JSON value. Embedded placeholders yield text. */
    private static Object substituteSubmittedValue(
            String stringValue,
            Map<String, String> queryVariables,
            Map<String, Object> bodyVariables,
            SubmittedStrings submittedStrings) {
        Matcher matcher = SUBMITTED_PLACEHOLDER.matcher(stringValue);
        if (matcher.matches()
                && !TablePlaceholder.isSystemPlaceholder(matcher.group(1))
                && bodyVariables.containsKey(matcher.group(1))) {
            return bodyVariables.get(matcher.group(1));
        }
        matcher.reset();
        StringBuffer result = new StringBuffer();
        while (matcher.find()) {
            String name = matcher.group(1);
            if (TablePlaceholder.isSystemPlaceholder(name)) {
                continue;
            }
            String replacement;
            if (bodyVariables.containsKey(name)) {
                Object bodyValue = bodyVariables.get(name);
                replacement =
                        bodyValue instanceof String
                                ? (String) bodyValue
                                : JsonUtils.toJsonString(bodyValue);
            } else if (queryVariables.containsKey(name)) {
                replacement = StringUtils.unwrap(queryVariables.get(name), "\"");
            } else if (matcher.group(2) != null) {
                replacement = matcher.group(2).trim();
            } else {
                continue;
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        return submittedStrings.restore(result.toString());
    }

    private static Object parseSubmittedValue(String key, String value) {
        try {
            return ConfigValueUtils.parseValue(value, SUBMITTED_VALUE_PARSE_OPTIONS).unwrapped();
        } catch (RuntimeException e) {
            // the value may be a secret, so neither the message nor a cause may carry it
            throw new IllegalArgumentException("Invalid value for variable '" + key + "'");
        }
    }

    public static Config substituteUserConfig(
            Config originalConfig, Map<String, String> userConfigMap) {
        Map<String, Object> userVariableMap =
                userConfigMap.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        entry ->
                                                ConfigValueUtils.parseValue(entry.getValue())
                                                        .unwrapped()));
        Config userConfig =
                ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(userVariableMap));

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
            Predicate<String> substitutable,
            Function<String, String> placeholderValue) {
        mapValue.forEach(
                (innerKey, innerValue) -> {
                    if (innerValue instanceof Map) {
                        processVariablesMap(
                                (Map<String, Object>) innerValue, substitutable, placeholderValue);
                    } else if (innerValue instanceof List) {
                        mapValue.put(
                                innerKey,
                                processVariablesList(
                                        (List<?>) innerValue, substitutable, placeholderValue));
                    } else {
                        processVariable(
                                innerKey, innerValue, mapValue, substitutable, placeholderValue);
                    }
                });
    }

    private static List<?> processVariablesList(
            List<?> list,
            Predicate<String> substitutable,
            Function<String, String> placeholderValue) {
        return list.stream()
                .map(
                        variable -> {
                            if (variable instanceof String) {
                                String variableString = (String) variable;
                                return extractPlaceholder(variableString).stream()
                                        .filter(substitutable)
                                        .reduce(
                                                variableString,
                                                (result, placeholder) ->
                                                        replacePlaceholders(
                                                                result,
                                                                placeholder,
                                                                placeholderValue.apply(placeholder),
                                                                null));
                            } else if (variable instanceof Map) {
                                processVariablesMap(
                                        (Map<String, Object>) variable,
                                        substitutable,
                                        placeholderValue);
                                return variable;
                            } else if (variable instanceof List) {
                                return processVariablesList(
                                        (List<?>) variable, substitutable, placeholderValue);
                            }
                            return variable;
                        })
                .collect(Collectors.toList());
    }

    private static void processVariable(
            String variableKey,
            Object variableValue,
            Map<String, Object> parentMap,
            Predicate<String> substitutable,
            Function<String, String> placeholderValue) {
        if (Objects.isNull(variableValue)) {
            return;
        }
        String variableString = variableValue.toString();
        List<String> placeholders =
                extractPlaceholder(variableString).stream()
                        .filter(substitutable)
                        .collect(Collectors.toList());

        for (String placeholder : placeholders) {
            variableString =
                    replacePlaceholders(
                            variableString, placeholder, placeholderValue.apply(placeholder), null);
        }

        if (!placeholders.isEmpty()) {
            parentMap.put(variableKey, variableString);
        }
    }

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

    private static final class SubmittedStrings {
        private final String prefix = UUID.randomUUID().toString();
        private final Pattern reference = Pattern.compile(prefix + "([0-9]+)!");
        private final List<String> values = new ArrayList<>();

        private String protect(String text) {
            if (text.indexOf('$') < 0) {
                return text;
            }
            String token = prefix + values.size() + "!";
            values.add(text);
            return token;
        }

        private String restore(String text) {
            Matcher matcher = reference.matcher(text);
            if (!matcher.find()) {
                return text;
            }
            StringBuffer result = new StringBuffer();
            do {
                String value = values.get(Integer.parseInt(matcher.group(1)));
                matcher.appendReplacement(result, Matcher.quoteReplacement(value));
            } while (matcher.find());
            matcher.appendTail(result);
            return result.toString();
        }
    }

    /** Supplies request variables only after the submitted config cannot resolve a reference. */
    private static final class SubmittedVariableResolver implements ConfigResolver {
        private final ConfigObject variables;
        private final ConfigResolver fallback;

        private SubmittedVariableResolver(ConfigObject variables, ConfigResolver fallback) {
            this.variables = variables;
            this.fallback = fallback;
        }

        @Override
        public ConfigValue lookup(String path) {
            ConfigValue value = variables;
            for (String key : ConfigUtil.splitPath(path)) {
                value = value instanceof ConfigObject ? ((ConfigObject) value).get(key) : null;
            }
            return value != null ? value : fallback == null ? null : fallback.lookup(path);
        }

        @Override
        public ConfigResolver withFallback(ConfigResolver resolver) {
            if (resolver == this || resolver == fallback) {
                return this;
            }
            ConfigResolver nextFallback =
                    fallback == null ? resolver : fallback.withFallback(resolver);
            return nextFallback == fallback
                    ? this
                    : new SubmittedVariableResolver(variables, nextFallback);
        }
    }

    /** Refuses every kind of {@code include}. */
    private static class RejectingIncluder
            implements ConfigIncluder,
                    ConfigIncluderFile,
                    ConfigIncluderURL,
                    ConfigIncluderClasspath {

        @Override
        public ConfigIncluder withFallback(ConfigIncluder fallback) {
            return this;
        }

        @Override
        public ConfigObject include(ConfigIncludeContext context, String what) {
            throw rejected();
        }

        @Override
        public ConfigObject includeFile(ConfigIncludeContext context, File what) {
            throw rejected();
        }

        @Override
        public ConfigObject includeURL(ConfigIncludeContext context, URL what) {
            throw rejected();
        }

        @Override
        public ConfigObject includeResources(ConfigIncludeContext context, String what) {
            throw rejected();
        }

        private static ConfigException rejected() {
            return new ConfigException.Generic("include is not allowed here");
        }
    }
}
