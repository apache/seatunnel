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

package org.apache.seatunnel.connectors.cdc.base.schema;

import org.apache.seatunnel.api.event.EventType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.Locale;

/**
 * Verifies that the canonical schema change event names are resolved independently of the JVM
 * default locale.
 *
 * <p>The canonical names are matched case-insensitively, so a job that configures them in upper
 * case must resolve to the same event type on every worker.
 */
@ResourceLock("java.util.Locale")
public class SchemaChangeEventTypeTest {

    @Test
    public void testFromCanonicalNameIsIndependentOfDefaultLocale() {
        Locale defaultLocale = Locale.getDefault();
        Locale displayLocale = Locale.getDefault(Locale.Category.DISPLAY);
        Locale formatLocale = Locale.getDefault(Locale.Category.FORMAT);
        try {
            // In a Turkish or Azerbaijani locale an upper-case "I" lower-cases to a dotless "i",
            // so a locale dependent conversion would not find the "modify.column" entry.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            Assertions.assertEquals(
                    EventType.SCHEMA_CHANGE_MODIFY_COLUMN,
                    SchemaChangeEventType.fromCanonicalName("MODIFY.COLUMN"));
            Assertions.assertEquals(
                    EventType.SCHEMA_CHANGE_ADD_COLUMN,
                    SchemaChangeEventType.fromCanonicalName("ADD.COLUMN"));
            Assertions.assertEquals(
                    EventType.SCHEMA_CHANGE_MODIFY_COLUMN,
                    SchemaChangeEventType.fromCanonicalName("modify.column"));
        } finally {
            Locale.setDefault(defaultLocale);
            Locale.setDefault(Locale.Category.DISPLAY, displayLocale);
            Locale.setDefault(Locale.Category.FORMAT, formatLocale);
        }
    }
}
