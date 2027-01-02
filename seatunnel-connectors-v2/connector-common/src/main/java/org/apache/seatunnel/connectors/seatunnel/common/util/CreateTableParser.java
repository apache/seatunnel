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

package org.apache.seatunnel.connectors.seatunnel.common.util;

import lombok.Getter;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CreateTableParser {

    private static final Pattern COLUMN_PATTERN =
            Pattern.compile("(?:`((?:[^`]|``)+)`|(\\w+))\\s*([\\w|\\W]*)");

    /**
     * Parses the column definitions between the first {@code (} of a create table template and the
     * {@code )} that closes it. Parentheses inside a column definition are tracked one level deep,
     * as in {@code VARCHAR(10)} or {@code DECIMAL(15, 2)}; nested ones, such as {@code DEFAULT
     * (abs(1))}, end the column list early.
     *
     * <p>Text inside {@code '...'}, {@code "..."} or {@code `...`} is kept as is, so commas and
     * parentheses in it do not end a column definition. Inside {@code '...'} and {@code "..."} a
     * backslash escapes the next character. A doubled quote, such as {@code ''} or {@code ``},
     * closes the quoted text and opens it again, so it needs no special handling.
     *
     * <p>SQL comments, {@code -- ...} up to the end of the line and {@code /* ... *}{@code /}, are
     * kept as is too, and quotes, commas and parentheses in them are ignored.
     *
     * <p>A column name in backticks is read whole, so {@code `p,q`} gives the name {@code p,q}, and
     * a doubled backtick in it stands for one, so {@code `a``b`} gives the name {@code a`b}. The
     * start and end index of each {@link ColumnInfo} are offsets of the column name as written in
     * the original template, so for {@code `a``b`} they span {@code a``b}.
     *
     * @throws IllegalArgumentException if a quote or a {@code /*} comment is not closed before the
     *     end of the template
     */
    public static Map<String, ColumnInfo> getColumnList(String createTableSql) {
        Map<String, ColumnInfo> columns = new HashMap<>();
        StringBuilder columnBuilder = new StringBuilder();
        int startIndex = createTableSql.indexOf("(");
        createTableSql = createTableSql.substring(startIndex + 1);

        boolean insideParentheses = false;
        char quote = 0;
        for (int i = 0; i < createTableSql.length(); i++) {
            char c = createTableSql.charAt(i);
            if (quote != 0) {
                // Commas and parentheses inside quoted text, such as COMMENT 'low,medium,high',
                // are part of the column definition and must not end it.
                columnBuilder.append(c);
                if (c == '\\' && quote != '`' && i + 1 < createTableSql.length()) {
                    columnBuilder.append(createTableSql.charAt(++i));
                } else if (c == quote) {
                    quote = 0;
                }
            } else if (c == '-' && createTableSql.startsWith("-", i + 1)) {
                // A line comment, such as -- don't change this type, ends at the end of the line.
                int end = createTableSql.indexOf('\n', i);
                end = end < 0 ? createTableSql.length() : end;
                columnBuilder.append(createTableSql, i, end);
                i = end - 1;
            } else if (c == '/' && createTableSql.startsWith("*", i + 1)) {
                int end = createTableSql.indexOf("*/", i + 2);
                if (end < 0) {
                    throw new IllegalArgumentException(
                            "Unterminated /* comment in save_mode_create_template");
                }
                columnBuilder.append(createTableSql, i, end + 2);
                i = end + 1;
            } else if (c == '\'' || c == '"' || c == '`') {
                quote = c;
                columnBuilder.append(c);
            } else if (c == '(') {
                insideParentheses = true;
                columnBuilder.append(c);
            } else if ((c == ',' || c == ')') && !insideParentheses) {
                parseColumn(columnBuilder.toString(), columns, startIndex + i + 1);
                columnBuilder.setLength(0);
                if (c == ')') {
                    break;
                }
            } else if (c == ')') {
                insideParentheses = false;
                columnBuilder.append(c);
            } else {
                columnBuilder.append(c);
            }
        }
        if (quote != 0) {
            throw new IllegalArgumentException(
                    "Unterminated " + quote + " quote in save_mode_create_template");
        }
        return columns;
    }

    private static void parseColumn(
            String columnString, Map<String, ColumnInfo> columnList, int suffixIndex) {
        Matcher matcher = COLUMN_PATTERN.matcher(columnString.trim());
        if (matcher.matches()) {
            String writtenName = matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
            String columnName = writtenName.replace("``", "`");
            String otherInfo = matcher.group(3).trim();
            StringBuilder columnBuilder =
                    new StringBuilder(columnName).append(" ").append(otherInfo);
            if (columnBuilder.toString().toUpperCase(Locale.ROOT).contains("PRIMARY KEY")
                    || columnBuilder.toString().toUpperCase(Locale.ROOT).contains("CREATE TABLE")) {
                return;
            }
            int endIndex =
                    suffixIndex
                            - columnString
                                    .substring(
                                            columnString.indexOf(writtenName)
                                                    + writtenName.length())
                                    .length();
            int startIndex =
                    suffixIndex
                            - columnString.substring(columnString.indexOf(writtenName)).length();
            columnList.put(columnName, new ColumnInfo(columnName, otherInfo, startIndex, endIndex));
        }
    }

    @Getter
    public static final class ColumnInfo {

        public ColumnInfo(String name, String info, int startIndex, int endIndex) {
            this.name = name;
            this.info = info;
            this.startIndex = startIndex;
            this.endIndex = endIndex;
        }

        String name;
        String info;
        int startIndex;
        int endIndex;
    }
}
