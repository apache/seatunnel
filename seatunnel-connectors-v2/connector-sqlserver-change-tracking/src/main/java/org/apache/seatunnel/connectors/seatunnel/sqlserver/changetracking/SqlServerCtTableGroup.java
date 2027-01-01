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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Selects one group of tracked tables in a single schema.
 *
 * <p>Candidate tables are found using a bound SQL LIKE parameter. Exclusions are evaluated on the
 * matching table names.
 */
public final class SqlServerCtTableGroup implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("schema")
    String schema = "dbo";

    @JsonProperty("table_pattern")
    String tablePattern = "%";

    @JsonProperty("exclude_pattern")
    String excludePattern;

    @JsonProperty("initial_version")
    Long initialVersion = -1L;

    private Pattern exclusion;

    public SqlServerCtTableGroup() {}

    void validate() {
        SqlServerCtConfig.checkText(schema, "table group schema", 128, false);
        SqlServerCtConfig.checkText(tablePattern, "table_pattern", 256, false);
        if (initialVersion == null || initialVersion < -1) {
            throw SqlServerCtConfig.invalid("initial_version must be -1 or a nonnegative bigint");
        }
        if (excludePattern != null && !excludePattern.isEmpty()) {
            SqlServerCtConfig.checkText(excludePattern, "exclude_pattern", 256, false);
            try {
                exclusion = Pattern.compile(excludePattern);
            } catch (PatternSyntaxException ignored) {
                throw SqlServerCtConfig.invalid(
                        "exclude_pattern is not a valid regular expression");
            }
        }
    }

    /**
     * Limits matcher work for each bounded catalog identifier.
     *
     * <p>The character-access counter interrupts pathological backtracking inside Java's regex
     * engine, including when thread interruption alone would not stop matching.
     */
    boolean excludes(String table) throws SqlServerCtDatabase.Failure {
        if (exclusion == null) {
            return false;
        }
        try {
            return exclusion.matcher(new NameReadLimit(table)).matches();
        } catch (RegexLimit | StackOverflowError ignored) {
            throw SqlServerCtDatabase.failure(
                    "exclude_pattern exceeds the table-name matching budget");
        }
    }

    /**
     * Makes every regex character access spend part of a fixed per-table budget.
     *
     * <p>Subsequences share the same counter so they cannot reset the limit.
     */
    private static final class NameReadLimit implements CharSequence {
        private final String text;
        private final int[] remaining;

        NameReadLimit(String text) {
            this(text, new int[] {10000});
        }

        NameReadLimit(String text, int[] remaining) {
            this.text = text;
            this.remaining = remaining;
        }

        @Override
        public int length() {
            return text.length();
        }

        @Override
        public char charAt(int index) {
            if (--remaining[0] < 0) {
                throw new RegexLimit();
            }
            return text.charAt(index);
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return new NameReadLimit(text.substring(start, end), remaining);
        }
    }

    /**
     * Signals that a catalog exclusion spent its full matching budget.
     *
     * <p>The regex itself and the queried table name are kept out of the failure message.
     */
    private static final class RegexLimit extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
