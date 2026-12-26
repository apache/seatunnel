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

package org.apache.seatunnel.common.utils;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigException;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigOriginFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValue;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.apache.seatunnel.common.utils.ConfigValueUtils.isEscapedQuote;
import static org.apache.seatunnel.common.utils.ConfigValueUtils.parseStructuredValueForKey;

public class PlaceholderUtils {

    public static final String PLACEHOLDER_STARTER = "${";

    public static String replacePlaceholders(String input, String placeholderName, String value) {
        return replacePlaceholders(input, placeholderName, value, null);
    }

    public static String replacePlaceholders(
            String input, String placeholderName, String value, String defaultValue) {
        String placeholderRegex = "\\$\\{" + Pattern.quote(placeholderName) + "(:[^}]*)?\\}";
        Pattern pattern = Pattern.compile(placeholderRegex);
        Matcher matcher = pattern.matcher(input);

        StringBuffer result = new StringBuffer();
        while (matcher.find()) {
            String replacement =
                    value != null && !value.isEmpty()
                            ? StringUtils.unwrap(value, "\"")
                            : (matcher.group(1) != null
                                    ? matcher.group(1).substring(1).trim()
                                    : defaultValue);
            if (replacement == null) {
                continue;
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    public static String replacePlaceholders(String input, JsonNode supportedValues) {
        Pattern pattern = Pattern.compile("\\$\\{([^}]*)\\}");
        Matcher matcher = pattern.matcher(input);
        if (matcher.find()) {
            String placeholder = matcher.group(1);

            if (supportedValues.has(placeholder)) {
                String replaced = supportedValues.get(placeholder).asText();
                return replacePlaceholders(input, placeholder, replaced);
            }
        }
        return input;
    }

    /**
     * Processes placeholders in the given input string and replaces them with resolved values.
     *
     * <p>A placeholder is defined as {@code ${key}} or {@code ${key:default}}. The resolution
     * priority is: user-provided value > system property > default value > original placeholder.
     *
     * <p>This method also collects placeholder default values into {@code defaultConfigMap} for
     * consistency validation:
     *
     * <ul>
     *   <li>The same placeholder key must not have conflicting default values across the
     *       configuration.
     *   <li>The same placeholder key must not be used with a default value in one place and without
     *       a default value in another.
     * </ul>
     *
     * <p>If the input does not contain any placeholder or no replacement is performed, the original
     * string is returned as-is.
     *
     * @param input the input string potentially containing placeholders, may be null
     * @param isSystemPlaceholder a predicate to determine whether a placeholder key is a system
     *     placeholder (e.g., {@code TablePlaceholder::isSystemPlaceholder}), must not be null
     * @param userConfigMap the user-provided configuration map (typically from {@code -i}
     *     command-line arguments), must not be null
     * @param defaultConfigMap a mutable map to collect and validate placeholder default values
     *     across the entire configuration, must not be null
     * @return the string with placeholders resolved, or the original string if no replacement
     *     occurred
     * @throws ConfigException.BadValue if the same placeholder key has conflicting default values,
     *     or if the same key is used inconsistently (with and without default value)
     */
    public static String processPlaceholders(
            String input,
            Predicate<String> isSystemPlaceholder,
            Map<String, String> userConfigMap,
            Map<String, String> defaultConfigMap) {

        Objects.requireNonNull(isSystemPlaceholder, "isSystemPlaceholder predicate cannot be null");
        Objects.requireNonNull(userConfigMap, "userConfigMap cannot be null");
        Objects.requireNonNull(defaultConfigMap, "defaultConfigMap cannot be null");

        if (StringUtils.isBlank(input) || !input.contains(PLACEHOLDER_STARTER)) {
            return input;
        }

        StringBuilder result = new StringBuilder();
        int cursor = 0;

        while (cursor < input.length()) {
            int start = input.indexOf(PLACEHOLDER_STARTER, cursor);
            if (start == -1) {
                result.append(input.substring(cursor));
                break;
            }

            result.append(input, cursor, start);

            int keyStart = start + 2;

            int closePos = findPlaceholderClosePos(input, keyStart);
            if (closePos == -1) {
                throw new ConfigException.BadValue(
                        ConfigOriginFactory.newSimple(),
                        "",
                        String.format(
                                "Unterminated placeholder starting at index %d. "
                                        + "Please check for unbalanced quotes or missing closing brace.",
                                start),
                        null);
            }

            int colonPos = input.indexOf(':', keyStart);
            if (colonPos == -1 || colonPos > closePos) {
                colonPos = -1;
            }

            String key;
            String defaultValue;
            if (colonPos > 0) {
                key = input.substring(keyStart, colonPos).trim();
                defaultValue = input.substring(colonPos + 1, closePos).trim();
                // check if defaultValue is static literal
                checkNotResolvedDefaultValue(key, defaultValue);
            } else {
                defaultValue = null;
                key = input.substring(keyStart, closePos).trim();
            }

            if (isSystemPlaceholder.test(key)) {
                result.append(input, start, closePos + 1);
                cursor = closePos + 1;
                continue;
            }

            boolean hasDefault = (defaultValue != null);

            if (defaultConfigMap.containsKey(key)) {
                String existingDefault = defaultConfigMap.get(key);
                boolean prevHasDefault = (existingDefault != null);

                if (prevHasDefault != hasDefault) {
                    throw new ConfigException.BadValue(
                            ConfigOriginFactory.newSimple(),
                            key,
                            String.format(
                                    "Inconsistent placeholder usage for key '%s'. "
                                            + "It is used with a default value in one place and without a default value in another. "
                                            + "Please ensure consistent usage across the configuration."
                                            + "This check runs even when -i provides a value, because the configuration "
                                            + "itself is inconsistent.",
                                    key),
                            null);
                }

                if (hasDefault) {
                    if (!existingDefault.equals(defaultValue)) {
                        Object existingObj = ConfigValueUtils.parseValue(existingDefault);
                        Object currObj = ConfigValueUtils.parseValue(defaultValue);

                        if (!existingObj.equals(currObj)) {
                            throw new ConfigException.BadValue(
                                    ConfigOriginFactory.newSimple(),
                                    key,
                                    String.format(
                                            "Duplicate placeholder key '%s' with conflicting default values. "
                                                    + "The values differ after parsing; "
                                                    + "please ensure the exact same default value is used.",
                                            key),
                                    null);
                        }
                    }
                }
            } else {
                defaultConfigMap.put(key, defaultValue);
            }

            String resolvedValue = null;
            // Priority: input > system > default
            if (!isSystemPlaceholder.test(key)) {
                resolvedValue = StringUtils.unwrap(userConfigMap.get(key), "\"");
            }

            String replacement =
                    Stream.of(resolvedValue, System.getProperty(key))
                            .filter(v -> v != null && !v.isEmpty())
                            .findFirst()
                            .orElseGet(
                                    () ->
                                            defaultValue != null
                                                    ? defaultValue
                                                    : input.substring(start, closePos + 1));

            result.append(replacement);
            cursor = closePos + 1;
        }

        return result.toString();
    }

    /**
     * Finds the index of the '}' that closes the placeholder whose opening "${" precedes {@code
     * start}.
     *
     * <p>Brace depth starts at 1 to account for the placeholder's opening '{'. The scan ignores '}'
     * inside quotes and counts nested '{' / '}'. Square brackets are not tracked: a placeholder is
     * always closed by '}'.
     *
     * @param input the input string to scan
     * @param start the index of the first character after "${"
     * @return the index of the closing '}', or {@code -1} if not found
     */
    private static int findPlaceholderClosePos(String input, int start) {
        int braceDepth = 1;
        boolean insideQuotes = false;

        for (int i = start; i < input.length(); i++) {
            char c = input.charAt(i);

            if (c == '"') {
                if (isEscapedQuote(input, i)) {
                    continue;
                }
                insideQuotes = !insideQuotes;
                continue;
            }

            if (!insideQuotes) {
                if (c == '{') {
                    braceDepth++;
                } else if (c == '}') {
                    braceDepth--;
                    if (braceDepth == 0) {
                        return i;
                    }
                }
            }
        }
        return -1;
    }

    /**
     * check user input value of config option is a placeholder without any extra concatenation
     *
     * @param input user input value of config option
     * @return true if user input value is a placeholder without any extra concatenation
     */
    public static boolean isPlaceholder(String input) {
        String trimmedInput = input.trim();
        if (!trimmedInput.startsWith(PLACEHOLDER_STARTER)) {
            return false;
        }
        int closePos = findPlaceholderClosePos(trimmedInput, 2);
        return closePos == trimmedInput.length() - 1;
    }

    /**
     * Locates every {@code ${...}} placeholder in the given input string.
     *
     * <p>The scan honors JSON string quoting: a {@code ${...}} sequence that appears inside a
     * double-quoted string is treated as literal text, not as a placeholder. Within a placeholder,
     * nested braces and quotes are tracked so that the correct closing brace is matched even when
     * the placeholder body itself contains them (e.g. {@code ${fn(a, "}")}}).
     *
     * <p>Each entry in the returned list is an {@code int[]{start, end}} pair, where {@code start}
     * points at the {@code $} character and {@code end} points at the matching closing {@code }}.
     *
     * @param input the raw string to scan; may be {@code null}, in which case an empty list is
     *     returned
     * @return the placeholder index pairs, in left-to-right order
     * @throws PlaceholderSyntaxException if a placeholder is unclosed, contains unbalanced quotes,
     *     or is empty (i.e. {@code ${}})
     */
    public static List<int[]> findPlaceholders(String input) {
        List<int[]> result = new ArrayList<>();
        if (input == null) return result;
        int quotes = 0;

        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (c == '"' && !isEscaped(input, i)) {
                quotes++;
            } else if (c == '$'
                    && i + 1 < input.length()
                    && input.charAt(i + 1) == '{'
                    && quotes % 2 == 0) {
                int start = i, depth = 1, j = i + 2;
                while (j < input.length() && depth > 0) {
                    char ch = input.charAt(j);
                    if (ch == '"' && !isEscaped(input, j)) {
                        quotes++;
                    } else if (quotes % 2 == 0) {
                        if (ch == '{') depth++;
                        else if (ch == '}') depth--;
                    }
                    if (depth == 0) break;
                    j++;
                }
                if (depth > 0) {
                    throw new PlaceholderSyntaxException(
                            "Unclosed placeholder starting at index: " + start);
                }
                if (quotes % 2 != 0) {
                    throw new PlaceholderSyntaxException(
                            "Unbalanced quotes inside placeholder at index: " + start);
                }
                String inner = input.substring(start + 2, j);
                if (inner.trim().isEmpty()) {
                    throw new PlaceholderSyntaxException(
                            "Empty placeholder '${}' is not allowed. Use '${name}' or '${name:}' instead.");
                }
                result.add(new int[] {start, j});
                i = j;
            }
        }
        return result;
    }

    private static boolean isEscaped(String s, int index) {
        int count = 0;
        for (int i = index - 1; i >= 0 && s.charAt(i) == '\\'; i--) count++;
        return (count & 1) == 1;
    }

    /**
     * Returns the raw, verbatim user-provided value ({@code -i}) that resolves the single
     * placeholder in {@code input}, or {@code null} when the placeholder does not resolve from the
     * user config map.
     *
     * <p>Unlike the substituted text produced by {@link #processPlaceholders(String, Predicate,
     * Map, Map)}, this preserves the surrounding double quotes when the user quoted the value, e.g.
     * {@code -i option="[a-z]"}. Callers use this to honor the explicit string type hint and avoid
     * re-parsing an already-unwrapped replacement as a structured (Map/List) value.
     *
     * @param input the original config value, expected to contain exactly one placeholder
     * @param userConfigMap the raw {@code -i} values (keys trimmed, values kept verbatim)
     * @return the raw user-provided value if the placeholder resolves from it, otherwise {@code
     *     null}
     */
    public static String getRawUserValueForSinglePlaceholder(
            String input, Map<String, String> userConfigMap) {
        if (input == null || !isPlaceholder(input)) {
            return null;
        }
        String trimmedInput = input.trim();
        int closePos = findPlaceholderClosePos(trimmedInput, 2);
        if (closePos == -1) {
            return null;
        }
        int colonPos = trimmedInput.indexOf(':', 2);
        if (colonPos == -1 || colonPos > closePos) {
            colonPos = -1;
        }
        String key =
                colonPos > 0
                        ? trimmedInput.substring(2, colonPos).trim()
                        : trimmedInput.substring(2, closePos).trim();
        String rawValue = userConfigMap.get(key);
        // An empty -i value is treated as absent by processPlaceholders, so it must not be used
        // here either.
        String unwrapped = StringUtils.unwrap(rawValue, "\"");
        if (unwrapped == null || unwrapped.isEmpty()) {
            return null;
        }
        return rawValue;
    }

    /**
     * check placeholder with default value contains placeholder, throws ConfigException.BadValue
     * Exception if it contains placeholder without quotes wrapped.
     *
     * @param key the key part of placeholder: {@code ${key:defaultValue}}
     * @param defaultValue the default value part inside placeholder
     */
    public static void checkNotResolvedDefaultValue(String key, String defaultValue) {
        if (defaultValue != null) {

            if (ConfigValueUtils.isStructured(defaultValue)) {
                try {
                    ConfigValue parsedDefaultConfigValue =
                            parseStructuredValueForKey(key, defaultValue);
                    parsedDefaultConfigValue.unwrapped();
                } catch (ConfigException.NotResolved e) {
                    throwBadDefaultValueException(key);
                }
            } else if (!(defaultValue.startsWith("\"") && defaultValue.endsWith("\""))
                    && defaultValue.contains(PLACEHOLDER_STARTER)) {
                throwBadDefaultValueException(key);
            }
        }
    }

    public static class PlaceholderSyntaxException extends RuntimeException {
        public PlaceholderSyntaxException(String message) {
            super(message);
        }
    }

    private static void throwBadDefaultValueException(String key) {
        throw new ConfigException.BadValue(
                ConfigOriginFactory.newSimple(),
                key,
                String.format(
                        "Default value for '%s' contains a placeholder. "
                                + "Default values must be static literals; pass the whole value via -i.",
                        key),
                null);
    }
}
