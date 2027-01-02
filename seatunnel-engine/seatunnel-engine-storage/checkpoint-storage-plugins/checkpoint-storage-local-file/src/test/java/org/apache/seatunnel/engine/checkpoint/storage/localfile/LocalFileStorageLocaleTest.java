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

package org.apache.seatunnel.engine.checkpoint.storage.localfile;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that the default checkpoint directory is selected independently of the default locale.
 *
 * <p>The operating system name is lower-cased before it is checked for "windows". A locale
 * dependent conversion maps an upper-case "I" to a dotless small "ı" in a Turkish or Azerbaijani
 * locale, so the converted name would no longer contain "windows".
 */
@ResourceLock("java.util.Locale")
@ResourceLock(Resources.SYSTEM_PROPERTIES)
public class LocalFileStorageLocaleTest {

    @Test
    public void testDefaultStorageNamespaceIsIndependentOfDefaultLocale() {
        Locale base = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        String osName = System.getProperty("os.name");
        try {
            // A Turkish locale must not change the way the operating system name is
            // matched, otherwise the Windows directory would not be selected.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            System.setProperty("os.name", "Windows 10");
            LocalFileStorage storage = new LocalFileStorage(null);
            assertTrue(
                    storage.getStorageParentDirectory().startsWith("C:\\ProgramData\\seatunnel"),
                    "unexpected storage namespace: " + storage.getStorageParentDirectory());
        } finally {
            if (osName == null) {
                System.clearProperty("os.name");
            } else {
                System.setProperty("os.name", osName);
            }
            Locale.setDefault(base);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
