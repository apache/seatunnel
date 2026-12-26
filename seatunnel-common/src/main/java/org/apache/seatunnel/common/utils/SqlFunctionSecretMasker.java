/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Masks the secret string literal arguments of configured SQL function calls before the text
 * reaches logs or exception messages.
 *
 * <p>Each registry entry maps a function name to the zero-based argument positions that carry
 * secrets. The default policy registers {@code SM4_ENCRYPT} and {@code SM4_DECRYPT}, whose key and
 * IV arguments must not travel with a SQL statement or expression that is logged - for example the
 * parsed job configuration - or wrapped into an error message - for example a transform expression
 * error. The scanner itself is function agnostic: registering another function extends the masking
 * without further changes.
 *
 * <p>Every string literal in a secret argument position is replaced with {@code '******'}, while
 * the rest of the text - including non-secret arguments and nested calls - is kept intact so the
 * failure context stays useful. Text without a registered call is returned unchanged.
 */
public final class SqlFunctionSecretMasker {

    private static final String MASK = "******";
    private static final char QUOTE = '\'';
    /**
     * The functions masked by {@link #mask(String)}, mapped to the zero-based argument positions
     * that carry secrets. SM4_ENCRYPT/SM4_DECRYPT take the secret key and IV at positions 1 and 2.
     */
    private static final Map<String, int[]> SECRET_FUNCTIONS =
            Map.of("SM4_ENCRYPT", new int[] {1, 2}, "SM4_DECRYPT", new int[] {1, 2});

    private SqlFunctionSecretMasker() {}

    /**
     * Masks the secret string literals of the default registered functions.
     *
     * @param text SQL statement, expression or other free text; may be null
     * @return the masked text; the input itself when it is null, empty or contains no registered
     *     call
     */
    public static String mask(String text) {
        return mask(text, SECRET_FUNCTIONS);
    }

    /**
     * Masks the secret string literals of the given functions. Package-private so tests can
     * register custom functions; production code uses {@link #mask(String)}.
     *
     * @param secretFunctions function name (matched case-insensitively) to zero-based secret
     *     argument positions
     */
    static String mask(String text, Map<String, int[]> secretFunctions) {
        if (text == null
                || text.isEmpty()
                || findCall(text, 0, text.length(), secretFunctions) < 0) {
            return text;
        }
        StringBuilder out = new StringBuilder(text.length() + MASK.length());
        maskRange(text, 0, text.length(), out, secretFunctions);
        return out.toString();
    }

    /**
     * Masks the [from, to) range of text into out, preserving every character that is not a secret
     * literal. Recurses into non-secret arguments, so nested calls are masked as well.
     */
    private static void maskRange(
            String text, int from, int to, StringBuilder out, Map<String, int[]> secretFunctions) {
        int callStart = findCall(text, from, to, secretFunctions);
        if (callStart < 0) {
            out.append(text, from, to);
            return;
        }
        out.append(text, from, callStart);
        String name = matchFunctionName(text, callStart, to, secretFunctions);
        int nameEnd = callStart + name.length();
        int openParen = skipWhitespace(text, nameEnd, to);
        int closeParen = findMatchingParen(text, openParen, to);
        if (closeParen < 0) {
            // Unbalanced call: the remainder cannot be parsed reliably, so mask every literal
            // after the function name instead of emitting it unmasked.
            out.append(text, callStart, nameEnd);
            maskLiterals(text, nameEnd, to, out);
            return;
        }
        out.append(text, callStart, openParen + 1);
        int[] secretArguments = secretFunctions.get(name);
        List<int[]> arguments = splitArguments(text, openParen + 1, closeParen);
        int separatorStart = openParen + 1;
        for (int i = 0; i < arguments.size(); i++) {
            int[] argument = arguments.get(i);
            out.append(text, separatorStart, argument[0]);
            if (isSecretArgument(secretArguments, i)) {
                maskLiterals(text, argument[0], argument[1], out);
            } else {
                maskRange(text, argument[0], argument[1], out, secretFunctions);
            }
            separatorStart = argument[1];
        }
        out.append(text, separatorStart, closeParen);
        out.append(text, closeParen, closeParen + 1);
        maskRange(text, closeParen + 1, to, out, secretFunctions);
    }

    /** Returns the start index of the next registered call in [from, to), or -1 when none. */
    private static int findCall(String text, int from, int to, Map<String, int[]> secretFunctions) {
        for (int i = from; i < to; i++) {
            if (matchFunctionName(text, i, to, secretFunctions) != null) {
                return i;
            }
        }
        return -1;
    }

    /** Returns the registered function name starting at i, or null when no call starts there. */
    private static String matchFunctionName(
            String text, int i, int to, Map<String, int[]> secretFunctions) {
        for (String name : secretFunctions.keySet()) {
            if (i + name.length() > to || !text.regionMatches(true, i, name, 0, name.length())) {
                continue;
            }
            // Reject identifiers that merely contain the name, e.g. XSM4_ENCRYPT / SM4_ENCRYPTX.
            if (i > 0 && isIdentifierPart(text.charAt(i - 1))) {
                continue;
            }
            int openParen = skipWhitespace(text, i + name.length(), to);
            if (openParen < to && text.charAt(openParen) == '(') {
                return name;
            }
        }
        return null;
    }

    private static int skipWhitespace(String text, int from, int to) {
        int i = from;
        while (i < to && Character.isWhitespace(text.charAt(i))) {
            i++;
        }
        return i;
    }

    /** Returns the index of the ')' matching the '(' at openParen, or -1 when unbalanced. */
    private static int findMatchingParen(String text, int openParen, int to) {
        int depth = 0;
        int i = openParen;
        while (i < to) {
            char c = text.charAt(i);
            if (c == QUOTE) {
                i = skipLiteral(text, i, to);
                if (i < 0) {
                    return -1;
                }
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
            i++;
        }
        return -1;
    }

    /**
     * Returns the index just past the single-quoted literal starting at the quote at start, or -1
     * when the literal is unterminated. Handles the doubled-quote ('') escape.
     */
    private static int skipLiteral(String text, int start, int to) {
        int i = start + 1;
        while (i < to) {
            if (text.charAt(i) == QUOTE) {
                if (i + 1 < to && text.charAt(i + 1) == QUOTE) {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return -1;
    }

    /**
     * Splits the argument span [from, to) of a balanced call on top-level commas. Each element is
     * the [start, end) span of one argument, including its surrounding whitespace.
     */
    private static List<int[]> splitArguments(String text, int from, int to) {
        List<int[]> arguments = new ArrayList<>();
        int argumentStart = from;
        int depth = 0;
        int i = from;
        while (i < to) {
            char c = text.charAt(i);
            if (c == QUOTE) {
                i = skipLiteral(text, i, to);
                // An unterminated literal cannot be split safely; treat the rest as one span.
                if (i < 0) {
                    i = to;
                }
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                arguments.add(new int[] {argumentStart, i});
                argumentStart = i + 1;
            }
            i++;
        }
        arguments.add(new int[] {argumentStart, to});
        return arguments;
    }

    /** Appends the [from, to) range with every single-quoted literal replaced by '******'. */
    private static void maskLiterals(String text, int from, int to, StringBuilder out) {
        int i = from;
        while (i < to) {
            char c = text.charAt(i);
            if (c != QUOTE) {
                out.append(c);
                i++;
                continue;
            }
            int literalEnd = skipLiteral(text, i, to);
            out.append(QUOTE).append(MASK);
            if (literalEnd < 0) {
                // Unterminated literal: everything to the end is treated as part of the secret.
                return;
            }
            out.append(QUOTE);
            i = literalEnd;
        }
    }

    /** Returns whether the zero-based argument position carries a secret of the function. */
    private static boolean isSecretArgument(int[] secretArguments, int position) {
        for (int secretArgument : secretArguments) {
            if (secretArgument == position) {
                return true;
            }
        }
        return false;
    }

    private static boolean isIdentifierPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }
}
