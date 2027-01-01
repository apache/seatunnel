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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

class CreateTableParserLocaleTest {

    @Test
    @ResourceLock("java.util.Locale")
    void testLowercasePrimaryKeyWithTurkishLocale() {
        Locale original = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            String sql =
                    "create table t (ItemId bigint, price decimal(12,2), primary key (ItemId))";
            Map<String, CreateTableParser.ColumnInfo> columns =
                    CreateTableParser.getColumnList(sql);

            Assertions.assertEquals(Set.of("ItemId", "price"), columns.keySet());
            for (CreateTableParser.ColumnInfo column : columns.values()) {
                Assertions.assertEquals(
                        column.getName(),
                        sql.substring(column.getStartIndex(), column.getEndIndex()));
            }
        } finally {
            Locale.setDefault(original);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
