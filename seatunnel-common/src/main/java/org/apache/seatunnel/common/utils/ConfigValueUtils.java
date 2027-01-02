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

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigException;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigOriginFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValue;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValueFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.common.utils.PlaceholderUtils.findPlaceholders;

public class ConfigValueUtils {

    // Characters that may appear right before a start quote.
    private static final Set<Character> START_DELIMITERS =
            new HashSet<>(Arrays.asList(':', '{', '[', ',', '\0'));

    // Characters that may appear right after an end quote.
    private static final Set<Character> END_DELIMITERS =
            new HashSet<>(Arrays.asList(',', '}', ']', ':', '\0'));

    private ConfigValueUtils() {}

    private static final ObjectMapper STRICT_MAPPER = new ObjectMapper();

    static {
        STRICT_MAPPER.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        STRICT_MAPPER.configure(JsonParser.Feature.STRICT_DUPLICATE_DETECTION, true);
        //        STRICT_MAPPER.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    }

    private static boolean isStrictJson(String text) {
        try {
            STRICT_MAPPER.readValue(text, Object.class);
            return true;
        } catch (JsonProcessingException e) {
            return false;
        }
    }

    /**
     * Parses a raw string value into a {@link ConfigValue}.
     *
     * <p>The parsing rules are:
     *
     * <ul>
     *   <li>{@code null} is converted to a {@code ConfigValue} holding {@code null}.
     *   <li>A value wrapped in double quotes is unwrapped and treated as a plain string, e.g.
     *       {@code "123"} becomes the string {@code 123} rather than a number.
     *   <li>A value that is a valid JSON object or array (optionally containing placeholders) is
     *       parsed as a structured {@code ConfigValue}.
     *   <li>A value that starts with {@code "{"} or {@code "["} but is not a valid JSON object or
     *       array is rejected.
     *   <li>Any other value is treated as a plain string.
     * </ul>
     *
     * @param value the raw string value to parse
     * @return the parsed {@link ConfigValue}
     * @throws StructuredValueParseException if the value looks like a JSON object or array but
     *     fails to parse
     */
    public static ConfigValue parseValue(String value) {
        if (value == null) {
            return ConfigValueFactory.fromAnyRef(null);
        }

        if (value.isEmpty()) {
            return ConfigValueFactory.fromAnyRef("");
        }

        if (value.startsWith("\"") && value.endsWith("\"") && value.length() > 1) {
            value = StringUtils.unwrap(value, "\"");
            return ConfigValueFactory.fromAnyRef(value);
        }

        if (isStructured(value)) {
            return parseStructured(value);
        }

        if (value.charAt(0) == '{' || value.charAt(0) == '[') {
            throw new StructuredValueParseException(
                    "Structured Value", "Not a standard json, please check your format!", null);
        }

        return ConfigValueFactory.fromAnyRef(value);
    }

    /**
     * Parses a string value into a structured ConfigValue (e.g., JSON object or Array).
     *
     * <p><b>Parsing Semantics:</b> Attempts to interpret the input as strict JSON (placeholders are
     * allowed). Plain strings with commas must be wrapped in double quotes.
     *
     * <p><b>Error Semantics:</b> Throws {@link StructuredValueParseException} on failure. The
     * exception contains <b>no raw value content</b> and does not preserve the original exception
     * as a cause, to avoid leaking the raw value through the cause chain. Callers must catch this
     * exception and append the configuration key/location context.
     *
     * @param value The raw string value to parse.
     * @return The parsed ConfigValue.
     * @throws StructuredValueParseException if the value is malformed.
     */
    private static ConfigValue parseStructured(String value) {
        if (isStrictJson(value)) {
            return buildConfigValue(value);
        }

        List<int[]> placeholdersPos = findPlaceholders(value);
        if (placeholdersPos.isEmpty()) {
            throw new StructuredValueParseException(
                    "Structured Value", "Not a standard json, please check your format!", null);
        }
        if (!isStrictJson(probeJson(value, placeholdersPos))) {
            throw new StructuredValueParseException(
                    "Structured Value",
                    "Not a standard json with placeholders, please check your format!",
                    null);
        }

        try {
            return buildConfigValue(value);
        } catch (ConfigException e) {
            throw new StructuredValueParseException(
                    "Structured Value", sanitizeExceptionDetail(e), null);
        }
    }

    private static ConfigValue buildConfigValue(String value) {
        return ConfigFactory.parseString("v = " + value).root().get("v");
    }

    private static String escapeJsonString(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' || c == '"') sb.append('\\');
            sb.append(c);
        }
        return sb.toString();
    }

    /**
     * Replaces {@code ${...}} placeholders in a JSON-like string with JSON-compatible tokens so
     * that the result can be validated as strict JSON.
     *
     * <p>Each entry in {@code placeholders} is an {@code int[]{start, end}} pair produced by {@link
     * PlaceholderUtils#findPlaceholders(String)}, where {@code start} points at {@code $} and
     * {@code end} points at the closing {@code }}. For every placeholder, the suffix following the
     * closing brace is also captured (up to a JSON structural delimiter, whitespace, or the next
     * placeholder) so that values such as {@code ${value}_suffix} are handled correctly. The inner
     * content and suffix are then combined and replaced by:
     *
     * <ul>
     *   <li>the raw content when it is a JSON literal ({@code true}, {@code false}, {@code null},
     *       or a number);
     *   <li>otherwise, a double-quoted JSON string with the content escaped.
     * </ul>
     *
     * <p>Placeholders are processed in reverse order so that earlier replacement indices remain
     * valid.
     *
     * @param input the raw string containing placeholders
     * @param placeholders the placeholder index pairs, as returned by {@link
     *     PlaceholderUtils#findPlaceholders(String)}
     * @return the string with placeholders substituted by JSON-compatible tokens
     */
    public static String probeJson(String input, List<int[]> placeholders) {
        StringBuilder sb = new StringBuilder(input);
        for (int k = placeholders.size() - 1; k >= 0; k--) {
            int start = placeholders.get(k)[0];
            int end = placeholders.get(k)[1];

            int extEnd = end;
            int j = end + 1;
            while (j < input.length()) {
                char c = input.charAt(j);
                if (c == ','
                        || c == '}'
                        || c == ']'
                        || c == ':'
                        || c == '{'
                        || c == '['
                        || Character.isWhitespace(c)) {
                    break;
                }
                if (c == '$' && j + 1 < input.length() && input.charAt(j + 1) == '{') {
                    break;
                }
                extEnd = j;
                j++;
            }

            String inner = input.substring(start + 2, end);
            String suffix = input.substring(end + 1, extEnd + 1);
            String content = inner + suffix;

            String replacement =
                    isJsonLiteral(content) ? content : "\"" + escapeJsonString(content) + "\"";
            sb.replace(start, extEnd + 1, replacement);
        }
        return sb.toString();
    }

    private static boolean isJsonLiteral(String s) {
        if ("true".equals(s) || "false".equals(s) || "null".equals(s)) return true;
        return s.matches("-?(0|[1-9]\\d*)(\\.\\d+)?([eE][+-]?\\d+)?");
    }

    /**
     * Parses a string value with configuration key context for better error reporting.
     *
     * <p>This method wraps {@link #parseStructured(String)} and converts parsing failures into a
     * {@link StructuredValueParseException} that includes the key/location, while strictly
     * excluding the raw value content to prevent sensitive data leakage.
     *
     * @param key The configuration key (used for error reporting).
     * @param value The raw string value to parse.
     * @return The parsed ConfigValue.
     * @throws StructuredValueParseException if the value is malformed.
     */
    public static ConfigValue parseStructuredValueForKey(String key, String value) {
        try {
            return parseStructured(value);
        } catch (StructuredValueParseException e) {
            String errorMessage =
                    String.format(
                            "Failed to parse value for key: '%s'. "
                                    + "Expected a standard JSON object/array. "
                                    + "HOCON syntax is not supported: use double-quoted keys and ':' separators.",
                            key);
            throw new ConfigException.BadValue(ConfigOriginFactory.newSimple(), key, errorMessage);
        }
    }

    private static String sanitizeExceptionDetail(Exception e) {
        // The exception message may contain the raw input value (potentially sensitive),
        // so only the exception type is safe to expose.
        return e.getClass().getSimpleName();
    }

    /**
     * Exception thrown when a raw string value fails to parse as a structured format.
     *
     * <p><b>Error Semantics:</b> This exception intentionally excludes the raw input value to
     * prevent sensitive data leakage. It only reports the expected syntax category and a sanitized
     * parsing detail. The caller is responsible for providing the configuration key/location
     * context.
     */
    public static class StructuredValueParseException extends RuntimeException {

        private final String syntaxCategory;

        public StructuredValueParseException(
                String syntaxCategory, String sanitizedDetail, Throwable cause) {
            super(
                    String.format(
                            "Expected syntax category: [%s]. Parsing detail: %s",
                            syntaxCategory, sanitizedDetail),
                    cause);
            this.syntaxCategory = syntaxCategory;
        }

        public String getSyntaxCategory() {
            return syntaxCategory;
        }
    }

    /**
     * Returns {@code true} if the quote character at {@code quoteIndex} is escaped by a preceding
     * backslash.
     *
     * <p>A quote is treated as escaped when it is preceded by an odd number of consecutive
     * backslashes, e.g. {@code \"} is escaped, {@code \\"} is not.
     *
     * @param value the user input string via {@code -i}
     * @param quoteIndex index of the current quote character in {@code value}
     * @return {@code true} if the quote at {@code quoteIndex} is escaped
     */
    public static boolean isEscapedQuote(String value, int quoteIndex) {
        int backslashCount = 0;
        int i = quoteIndex - 1;
        while (i >= 0 && value.charAt(i) == '\\') {
            backslashCount++;
            i--;
        }
        return backslashCount % 2 == 1;
    }

    /**
     * Returns the updated "inside quotes" state after scanning the character at {@code quoteIndex}
     * in {@code value}.
     *
     * @param value the user input string being scanned
     * @param quoteIndex index of the current character in {@code value}
     * @param insideQuotes the quote state before processing this character
     * @return the quote state after processing this character
     */
    public static boolean updateQuoteState(String value, int quoteIndex, boolean insideQuotes) {
        if (isStartWrapper(insideQuotes, value, quoteIndex)) {
            return true;
        } else if (isEndWrapper(insideQuotes, value, quoteIndex)) {
            return false;
        } else {
            return !insideQuotes;
        }
    }

    /**
     * Checks if the quote at {@code quoteIndex} is a start wrapper: not inside quotes, and preceded
     * by a {@link #START_DELIMITERS} or the start of string.
     *
     * @param insideQuotes whether the caller is currently inside quotes
     * @param value the string being scanned
     * @param quoteIndex index of the quote character to check
     * @return {@code true} if the quote starts a quoted region
     */
    private static boolean isStartWrapper(boolean insideQuotes, String value, int quoteIndex) {
        char prev = (quoteIndex > 0) ? value.charAt(quoteIndex - 1) : 0;
        char beforePrev = (quoteIndex > 1) ? value.charAt(quoteIndex - 2) : 0;

        return !insideQuotes
                && (quoteIndex == 0
                        || START_DELIMITERS.contains(prev)
                        || (prev == ' ' && START_DELIMITERS.contains(beforePrev)));
    }

    /**
     * Checks if the quote at {@code quoteIndex} is an end wrapper: inside quotes, and followed by
     * an {@link #END_DELIMITERS} or the end of string.
     *
     * <p>Checks are ordered: an already-closed quote state short-circuits first, then the
     * end-of-string case, then the immediate next character, then the "space + end delimiter" form.
     * A sentinel {@code 0} is used for missing following characters at the string boundary, so they
     * never match a delimiter.
     *
     * @param insideQuotes whether the caller is currently inside quotes
     * @param value the string being scanned
     * @param quoteIndex index of the quote character to check
     * @return {@code true} if the quote ends a quoted region
     */
    private static boolean isEndWrapper(boolean insideQuotes, String value, int quoteIndex) {
        char next = (quoteIndex + 1 < value.length()) ? value.charAt(quoteIndex + 1) : 0;
        char afterNext = (quoteIndex + 2 < value.length()) ? value.charAt(quoteIndex + 2) : 0;

        return insideQuotes
                && (quoteIndex == value.length() - 1
                        || END_DELIMITERS.contains(next)
                        || (next == ' ' && END_DELIMITERS.contains(afterNext)));
    }

    /**
     * Checks whether the value should be parsed as a structured value (Map or List).
     *
     * <p>Returns {@code true} only if the value is wrapped in matching {@code {...}} or {@code
     * [...]}, all brackets are balanced (ignoring quotes), and—for objects—at least one top-level
     * {@code ':'} is present. Arrays are not element-validated; {@code [1]}, {@code [0-9]}, and
     * {@code []} are structured. Empty objects/arrays are structured.
     *
     * <p>{@code {"a":1}} and {@code [1,2]} return {@code true}; {@code {x}}, {@code {{x}}}, and
     * {@code {"a"}} return {@code false}.
     *
     * @param value user input string value
     * @return {@code true} if the value should be parsed as a structured value
     */
    public static boolean isStructured(String value) {
        if (value.length() < 2) return false;

        char first = value.charAt(0);
        char last = value.charAt(value.length() - 1);
        boolean isObject = first == '{' && last == '}';
        boolean isArray = first == '[' && last == ']';
        if (!isObject && !isArray) return false;

        Deque<Character> stack = new ArrayDeque<>();
        boolean insideQuotes = false;
        boolean hasKeyValue = false;

        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);

            if (c == '"' && !isEscapedQuote(value, i)) {
                insideQuotes = !insideQuotes;
                continue;
            }
            if (insideQuotes) continue;

            if (c == '{' || c == '[') {
                stack.push(c);
            } else if (c == '}' || c == ']') {
                if (stack.isEmpty()) return false;
                char open = stack.pop();
                if ((c == '}' && open != '{') || (c == ']' && open != '[')) {
                    return false;
                }
            } else if ((c == ':') && stack.size() == 1) {
                hasKeyValue = true;
            }
        }

        if (insideQuotes || !stack.isEmpty()) return false;

        String inner = value.substring(1, value.length() - 1).trim();
        if (inner.isEmpty()) return true;

        return !isObject || hasKeyValue;
    }
}
