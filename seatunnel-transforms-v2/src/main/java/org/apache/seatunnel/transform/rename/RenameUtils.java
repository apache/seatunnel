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

package org.apache.seatunnel.transform.rename;

import java.util.Locale;
import java.util.Map;

final class RenameUtils {
    private RenameUtils() {}

    /**
     * FieldRename and TableRename use {@link Locale#ROOT} for case conversion, including database
     * and schema names. A {@code null} conversion mode returns the original name.
     */
    static String convertCase(String name, ConvertCase convertCase) {
        if (convertCase == null) {
            return name;
        }
        switch (convertCase) {
            case UPPER:
                return name.toUpperCase(Locale.ROOT);
            case LOWER:
                return name.toLowerCase(Locale.ROOT);
            default:
                throw new UnsupportedOperationException("Unsupported convert case: " + convertCase);
        }
    }

    /** Apply matches from the original name while preserving context-sensitive case conversion. */
    static String applyReplacements(
            String name, ConvertCase convertCase, Map<Integer, Integer> matches, String replaceTo) {
        String converted = convertCase(name, convertCase);
        if (matches.isEmpty()) {
            return converted;
        }

        String replacement = replaceTo.trim();
        StringBuilder result = new StringBuilder(converted.length());
        int originalEnd = 0;
        int cursor = 0;
        for (Map.Entry<Integer, Integer> match : matches.entrySet()) {
            int start = match.getKey();
            int end = match.getValue();
            if (converted.length() != name.length()) {
                // Measure each span once. Use the full converted name for the text so that
                // contextual mappings such as Greek final sigma see the surrounding letters.
                int gapLength =
                        convertCase(name.substring(originalEnd, start), convertCase).length();
                int matchLength = convertCase(name.substring(start, end), convertCase).length();
                originalEnd = end;
                start = cursor + gapLength;
                end = start + matchLength;
            }
            result.append(converted, cursor, start).append(replacement);
            cursor = end;
        }
        return result.append(converted, cursor, converted.length()).toString();
    }
}
