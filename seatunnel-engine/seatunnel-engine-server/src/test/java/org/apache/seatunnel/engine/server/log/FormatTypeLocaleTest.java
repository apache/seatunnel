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

package org.apache.seatunnel.engine.server.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests that the log response format is parsed independently of the default locale.
 *
 * <p>The requested format is upper-cased before it is matched against the enum constants. A locale
 * dependent conversion maps "i" to a dotted capital "I" in a Turkish or Azerbaijani locale, so the
 * converted value no longer matches the enum constant.
 */
@ResourceLock("java.util.Locale")
public class FormatTypeLocaleTest {

    @Test
    public void testFromStringIsIndependentOfDefaultLocale() {
        Locale base = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertEquals(FormatType.JSON, FormatType.fromString("json"));
            assertEquals(FormatType.HTML, FormatType.fromString("html"));
            // An unsupported format still falls back to the default one.
            assertEquals(FormatType.HTML, FormatType.fromString("unknown"));
        } finally {
            Locale.setDefault(base);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
