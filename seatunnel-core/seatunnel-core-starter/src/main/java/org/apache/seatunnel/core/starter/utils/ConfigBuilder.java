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

import org.apache.seatunnel.api.configuration.ConfigAdapter;
import org.apache.seatunnel.api.configuration.util.ConfigMapPathUtils;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.options.table.CatalogOptions;
import org.apache.seatunnel.api.options.table.FieldOptions;
import org.apache.seatunnel.api.options.table.TableSchemaOptions;
import org.apache.seatunnel.api.sink.TablePlaceholder;
import org.apache.seatunnel.api.table.catalog.SeaTunnelDataTypeConvertorUtil;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.utils.ConfigValueUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.common.utils.ParserException;
import org.apache.seatunnel.core.starter.exception.ConfigCheckException;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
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
    private static final String MASKED_VALUE = "******";
    private static final String CONFIG_PATH_SEPARATOR = ".";
    private static final String LIST_PATH_SUFFIX = "[]";
    private static final String TABLE_TRANSFORM_KEY = "table_transform";
    private static final Set<String> TOP_LEVEL_PLUGIN_SECTIONS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(Constants.SOURCE, Constants.TRANSFORM, Constants.SINK)));
    // Exact structural paths (with [] denoting list elements) that own SeaTunnel schema.fields
    // maps.
    private static final Set<String> SCHEMA_FIELDS_PATHS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    Constants.SOURCE
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + FieldOptions.FIELDS.key(),
                                    Constants.SOURCE
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + TableSchemaOptions.TABLE_CONFIGS.key()
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + FieldOptions.FIELDS.key(),
                                    Constants.SOURCE
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + CatalogOptions.TABLE_LIST.key()
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + FieldOptions.FIELDS.key(),
                                    Constants.SINK
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + FieldOptions.FIELDS.key(),
                                    Constants.SINK
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + TableSchemaOptions.TABLE_CONFIGS.key()
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + FieldOptions.FIELDS.key(),
                                    Constants.SINK
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + CatalogOptions.TABLE_LIST.key()
                                            + LIST_PATH_SUFFIX
                                            + CONFIG_PATH_SEPARATOR
                                            + FieldOptions.FIELDS.key())));
    // Exact transform structural paths mapped to their owning plugin_name (lowercased).
    private static final Map<String, String> COLUMN_MAPPING_PATH_OWNERS;
    private static final Map<String, String> VECTORIZATION_FIELDS_PATH_OWNERS;

    static {
        Map<String, String> columnMappingOwners = new LinkedHashMap<>();
        columnMappingOwners.put(
                Constants.TRANSFORM + LIST_PATH_SUFFIX + CONFIG_PATH_SEPARATOR + "fields", "copy");
        columnMappingOwners.put(
                Constants.TRANSFORM
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + TABLE_TRANSFORM_KEY
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + "fields",
                "copy");
        columnMappingOwners.put(
                Constants.TRANSFORM + LIST_PATH_SUFFIX + CONFIG_PATH_SEPARATOR + "field_mapper",
                "fieldmapper");
        columnMappingOwners.put(
                Constants.TRANSFORM
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + TABLE_TRANSFORM_KEY
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + "field_mapper",
                "fieldmapper");
        columnMappingOwners.put(
                Constants.TRANSFORM + LIST_PATH_SUFFIX + CONFIG_PATH_SEPARATOR + "metadata_fields",
                "metadata");
        columnMappingOwners.put(
                Constants.TRANSFORM
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + TABLE_TRANSFORM_KEY
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + "metadata_fields",
                "metadata");
        COLUMN_MAPPING_PATH_OWNERS = Collections.unmodifiableMap(columnMappingOwners);

        Map<String, String> vectorizationOwners = new LinkedHashMap<>();
        vectorizationOwners.put(
                Constants.TRANSFORM
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + "vectorization_fields",
                "embedding");
        vectorizationOwners.put(
                Constants.TRANSFORM
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + TABLE_TRANSFORM_KEY
                        + LIST_PATH_SUFFIX
                        + CONFIG_PATH_SEPARATOR
                        + "vectorization_fields",
                "embedding");
        VECTORIZATION_FIELDS_PATH_OWNERS = Collections.unmodifiableMap(vectorizationOwners);
    }

    private static final Set<String> VECTORIZATION_SPEC_KEYS =
            Collections.unmodifiableSet(
                    new HashSet<>(Arrays.asList("field", "modality", "format")));
    private static final Pattern DECIMAL_TYPE_PATTERN =
            Pattern.compile("(?i)^decimal\\s*\\(\\s*\\d+\\s*,\\s*\\d+\\s*\\)$");
    private static final Pattern ARRAY_TYPE_PATTERN = Pattern.compile("(?i)^array\\s*<.+>$");
    private static final Pattern MAP_TYPE_PATTERN = Pattern.compile("(?i)^map\\s*<.+,.+>$");
    // Treat common option separators as equivalent when matching config paths in logs.
    private static final Pattern CONFIG_OPTION_SEPARATOR_PATTERN = Pattern.compile("[._-]+");
    private static final Set<String> DEFAULT_LOG_SENSITIVE_KEYWORDS =
            Collections.unmodifiableSet(
                    ConfigShadeUtils.getLogDesensitizationOptions(null).stream()
                            .map(ConfigBuilder::normalizeConfigOption)
                            .collect(Collectors.toSet()));

    private enum ColumnMapContext {
        NONE,
        SCHEMA_FIELDS,
        COLUMN_MAPPING,
        VECTORIZATION_FIELDS
    }

    private enum SensitivityMatch {
        NONE,
        DEFAULT_KEY,
        EXPLICIT
    }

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
        return configDesensitization(
                configMap, normalizedSensitiveKeywords, null, null, null, ColumnMapContext.NONE);
    }

    /**
     * Recursively builds a masked copy of the config map.
     *
     * <p>The accumulated {@code parentPath} preserves dotted option context after HOCON has
     * expanded paths into nested maps, while {@code parentStructuralPath} and {@code pluginName}
     * anchor metadata exemptions to their owning section, container type, and plugin.
     */
    private static Map<String, Object> configDesensitization(
            Map<String, Object> configMap,
            Set<String> normalizedSensitiveKeywords,
            String parentPath,
            String parentStructuralPath,
            String pluginName,
            ColumnMapContext columnMapContext) {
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
                            String structuralPath =
                                    parentStructuralPath == null
                                            ? key
                                            : parentStructuralPath + CONFIG_PATH_SEPARATOR + key;
                            SensitivityMatch sensitivityMatch =
                                    matchSensitivity(key, configPath, normalizedSensitiveKeywords);
                            boolean shouldMask =
                                    sensitivityMatch == SensitivityMatch.EXPLICIT
                                            || (sensitivityMatch == SensitivityMatch.DEFAULT_KEY
                                                    && !isExemptMetadataEntry(
                                                            columnMapContext, key, value));
                            if (shouldMask) {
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
                            } else if (value instanceof String && isJdbcUrl((String) value)) {
                                m.put(key, MASKED_VALUE);
                            } else {
                                if (value instanceof Map<?, ?>) {
                                    ColumnMapContext childContext =
                                            resolveChildColumnMapContext(
                                                    structuralPath, pluginName, columnMapContext);
                                    m.put(
                                            key,
                                            configDesensitization(
                                                    (Map<String, Object>) value,
                                                    normalizedSensitiveKeywords,
                                                    configPath,
                                                    structuralPath,
                                                    pluginName,
                                                    childContext));
                                } else if (value instanceof List<?>) {
                                    List<?> listValue = (List<?>) value;
                                    String listStructuralPath = structuralPath + LIST_PATH_SUFFIX;
                                    boolean isTopLevelPluginList =
                                            parentPath == null
                                                    && TOP_LEVEL_PLUGIN_SECTIONS.contains(
                                                            key.toLowerCase(Locale.ROOT));
                                    List<Object> newList =
                                            listValue.stream()
                                                    .map(
                                                            v -> {
                                                                if (v instanceof Map<?, ?>) {
                                                                    String childPluginName =
                                                                            isTopLevelPluginList
                                                                                    ? extractPluginName(
                                                                                            (Map<
                                                                                                            ?,
                                                                                                            ?>)
                                                                                                    v)
                                                                                    : pluginName;
                                                                    return configDesensitization(
                                                                            (Map<String, Object>) v,
                                                                            normalizedSensitiveKeywords,
                                                                            configPath,
                                                                            listStructuralPath,
                                                                            childPluginName,
                                                                            ColumnMapContext.NONE);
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

    private static String extractPluginName(Map<?, ?> pluginMap) {
        Object value = pluginMap.get(ConnectorCommonOptions.PLUGIN_NAME.key());
        if (value instanceof String) {
            String trimmed = ((String) value).trim();
            if (!trimmed.isEmpty()) {
                return trimmed.toLowerCase(Locale.ROOT);
            }
        }
        return null;
    }

    private static ColumnMapContext resolveChildColumnMapContext(
            String structuralPath, String pluginName, ColumnMapContext currentContext) {
        if (currentContext == ColumnMapContext.SCHEMA_FIELDS) {
            return ColumnMapContext.SCHEMA_FIELDS;
        }
        if (currentContext != ColumnMapContext.NONE) {
            return ColumnMapContext.NONE;
        }
        String lowerPath = structuralPath.toLowerCase(Locale.ROOT);
        if (SCHEMA_FIELDS_PATHS.contains(lowerPath)) {
            return ColumnMapContext.SCHEMA_FIELDS;
        }
        if (pluginName != null) {
            if (pluginName.equals(COLUMN_MAPPING_PATH_OWNERS.get(lowerPath))) {
                return ColumnMapContext.COLUMN_MAPPING;
            }
            if (pluginName.equals(VECTORIZATION_FIELDS_PATH_OWNERS.get(lowerPath))) {
                return ColumnMapContext.VECTORIZATION_FIELDS;
            }
        }
        return ColumnMapContext.NONE;
    }

    private static boolean isExemptMetadataEntry(
            ColumnMapContext context, String key, Object value) {
        switch (context) {
            case SCHEMA_FIELDS:
                if (value instanceof String) {
                    return isRecognizedSchemaDataType(key, (String) value);
                }
                if (value instanceof Map<?, ?>) {
                    return isRecognizedSchemaFieldsMap((Map<?, ?>) value);
                }
                return false;
            case COLUMN_MAPPING:
                return value instanceof String && isRecognizedColumnName((String) value);
            case VECTORIZATION_FIELDS:
                if (value instanceof String) {
                    return isRecognizedColumnName((String) value);
                }
                if (value instanceof Map<?, ?>) {
                    return isRecognizedVectorFieldSpecMap((Map<?, ?>) value);
                }
                if (value instanceof List<?>) {
                    return isRecognizedVectorFieldSpecList((List<?>) value);
                }
                return false;
            case NONE:
            default:
                return false;
        }
    }

    private static boolean isRecognizedSchemaDataType(String field, String value) {
        if (value == null) {
            return false;
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty() || isJdbcUrl(trimmed)) {
            return false;
        }
        String upperNoSpace = trimmed.toUpperCase(Locale.ROOT).replace(" ", "");
        if ((upperNoSpace.startsWith("DECIMAL") && !DECIMAL_TYPE_PATTERN.matcher(trimmed).matches())
                || (upperNoSpace.startsWith("ARRAY")
                        && !ARRAY_TYPE_PATTERN.matcher(trimmed).matches())
                || (upperNoSpace.startsWith("MAP") && !MAP_TYPE_PATTERN.matcher(trimmed).matches())
                || (trimmed.startsWith("{") && !trimmed.endsWith("}"))) {
            return false;
        }
        try {
            SeaTunnelDataTypeConvertorUtil.deserializeSeaTunnelDataType(field, trimmed);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean isRecognizedSchemaFieldsMap(Map<?, ?> map) {
        if (map.isEmpty()) {
            return false;
        }
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String)) {
                return false;
            }
            String fieldName = (String) entry.getKey();
            Object fieldValue = entry.getValue();
            if (fieldValue instanceof String) {
                if (!isRecognizedSchemaDataType(fieldName, (String) fieldValue)) {
                    return false;
                }
            } else if (fieldValue instanceof Map<?, ?>) {
                if (!isRecognizedSchemaFieldsMap((Map<?, ?>) fieldValue)) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }

    private static boolean isRecognizedColumnName(String value) {
        if (value == null) {
            return false;
        }
        String trimmed = value.trim();
        return !trimmed.isEmpty()
                && !isJdbcUrl(trimmed)
                && !trimmed.contains("://")
                && trimmed.indexOf('=') < 0
                && trimmed.indexOf(';') < 0
                && trimmed.indexOf('\n') < 0
                && trimmed.indexOf('\r') < 0;
    }

    private static boolean isRecognizedVectorFieldSpecMap(Map<?, ?> map) {
        if (map.isEmpty() || !(map.get("field") instanceof String)) {
            return false;
        }
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String)
                    || !VECTORIZATION_SPEC_KEYS.contains(entry.getKey())) {
                return false;
            }
            if (!(entry.getValue() instanceof String)
                    || !isRecognizedColumnName((String) entry.getValue())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isRecognizedVectorFieldSpecList(List<?> list) {
        if (list.isEmpty()) {
            return false;
        }
        for (Object element : list) {
            if (element instanceof String) {
                if (!isRecognizedColumnName((String) element)) {
                    return false;
                }
            } else if (element instanceof Map<?, ?>) {
                if (!isRecognizedVectorFieldSpecMap((Map<?, ?>) element)) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }

    private static boolean isJdbcUrl(String value) {
        return value.regionMatches(true, 0, "jdbc:", 0, "jdbc:".length());
    }

    /**
     * Checks whether the current option should be masked in the parsed-config log.
     *
     * <p>The matcher compares both the leaf key and the accumulated config path. Option separators
     * '.', '_' and '-' are treated as equivalent, so paths like {@code
     * kafka.config.sasl.jaas.config} can match {@code sasl.jaas.config}. Suffix matching is applied
     * only to multi-segment sensitive options such as {@code access_key}; single-word options such
     * as {@code token} still require an exact leaf-key or full-path match.
     *
     * <p>Returns {@link SensitivityMatch#EXPLICIT} when matched by a path-qualified rule or a
     * non-default sensitive keyword so explicitly selected masks always retain precedence inside
     * recognized column maps.
     */
    private static SensitivityMatch matchSensitivity(
            String key, String configPath, Set<String> normalizedSensitiveKeywords) {
        String normalizedKey = normalizeConfigOption(key);
        String normalizedConfigPath = normalizeConfigOption(configPath);
        boolean matchedDefaultKey = false;
        for (String sensitiveKeyword : normalizedSensitiveKeywords) {
            boolean matchesKey =
                    normalizedKey.equals(sensitiveKeyword)
                            || (isMultiSegmentOption(sensitiveKeyword)
                                    && normalizedKey.endsWith("_" + sensitiveKeyword));
            boolean matchesPathOnly =
                    !matchesKey
                            && (normalizedConfigPath.equals(sensitiveKeyword)
                                    || (isMultiSegmentOption(sensitiveKeyword)
                                            && normalizedConfigPath.endsWith(
                                                    "_" + sensitiveKeyword)));
            if (matchesPathOnly) {
                return SensitivityMatch.EXPLICIT;
            }
            if (matchesKey) {
                if (!DEFAULT_LOG_SENSITIVE_KEYWORDS.contains(sensitiveKeyword)) {
                    return SensitivityMatch.EXPLICIT;
                }
                matchedDefaultKey = true;
            }
        }
        return matchedDefaultKey ? SensitivityMatch.DEFAULT_KEY : SensitivityMatch.NONE;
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

        processVariablesMap(resolvedConfigMap, userConfigMap);

        // unwrapped() drops the quoting of literal keys, so re-quote before parsing the map.
        return ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(resolvedConfigMap));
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
            Map<String, Object> mapValue, Map<String, String> userConfigMap) {
        mapValue.forEach(
                (innerKey, innerValue) -> {
                    if (innerValue instanceof Map) {
                        processVariablesMap((Map<String, Object>) innerValue, userConfigMap);
                    } else if (innerValue instanceof List) {
                        mapValue.put(
                                innerKey,
                                processVariablesList((List<?>) innerValue, userConfigMap));
                    } else {
                        processVariable(innerKey, innerValue, mapValue, userConfigMap);
                    }
                });
    }

    private static List<?> processVariablesList(List<?> list, Map<String, String> userConfigMap) {
        return list.stream()
                .map(
                        variable -> {
                            if (variable instanceof String) {
                                String variableString = (String) variable;
                                return extractPlaceholder(variableString).stream()
                                        .reduce(
                                                variableString,
                                                (result, placeholder) -> {
                                                    String value =
                                                            userConfigMap.containsKey(placeholder)
                                                                    ? userConfigMap.get(placeholder)
                                                                    : System.getProperty(
                                                                            placeholder);
                                                    return replacePlaceholders(
                                                            result, placeholder, value, null);
                                                });
                            } else if (variable instanceof Map) {
                                processVariablesMap((Map<String, Object>) variable, userConfigMap);
                                return variable;
                            } else if (variable instanceof List) {
                                return processVariablesList((List<?>) variable, userConfigMap);
                            }
                            return variable;
                        })
                .collect(Collectors.toList());
    }

    private static void processVariable(
            String variableKey,
            Object variableValue,
            Map<String, Object> parentMap,
            Map<String, String> userConfigMap) {
        if (Objects.isNull(variableValue)) {
            return;
        }
        String variableString = variableValue.toString();
        List<String> placeholders = extractPlaceholder(variableString);

        for (String placeholder : placeholders) {
            String value =
                    userConfigMap.containsKey(placeholder)
                            ? userConfigMap.get(placeholder)
                            : System.getProperty(placeholder);

            variableString = replacePlaceholders(variableString, placeholder, value, null);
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
}
