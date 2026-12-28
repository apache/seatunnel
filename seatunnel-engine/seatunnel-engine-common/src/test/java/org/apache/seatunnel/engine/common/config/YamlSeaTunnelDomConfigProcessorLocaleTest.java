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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.FileInputStream;
import java.nio.file.Paths;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests that the engine configuration options are parsed independently of the default locale.
 *
 * <p>The option values of {@code seatunnel.yaml} are upper-cased before they are matched against
 * the enum constants. A locale dependent conversion maps "i" to a dotted capital "I" in a Turkish
 * or Azerbaijani locale, so the converted value no longer matches the enum constant.
 */
@ResourceLock("java.util.Locale")
public class YamlSeaTunnelDomConfigProcessorLocaleTest {

    @Test
    public void testConnectorJarStorageModeIsIndependentOfDefaultLocale() throws Exception {
        Locale base = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            // "isolated" upper-cases to "İSOLATED" in a Turkish locale, which is
            // not a ConnectorJarStorageMode constant.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            SeaTunnelConfig config = buildConfig();
            assertEquals(
                    ConnectorJarStorageMode.ISOLATED,
                    config.getEngineConfig().getConnectorJarStorageConfig().getStorageMode());
        } finally {
            Locale.setDefault(base);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }

    @Test
    public void testSlotAllocateStrategyIsIndependentOfDefaultLocale() throws Exception {
        Locale base = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            // "slot_ratio" upper-cases to "SLOT_RATİO" in a Turkish locale, which is
            // not an AllocateStrategy constant.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            SeaTunnelConfig config = buildConfig();
            assertEquals(
                    AllocateStrategy.SLOT_RATIO,
                    config.getEngineConfig().getSlotServiceConfig().getAllocateStrategy());
        } finally {
            Locale.setDefault(base);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }

    private SeaTunnelConfig buildConfig() throws Exception {
        String configPath =
                Paths.get(
                                YamlSeaTunnelDomConfigProcessorLocaleTest.class
                                        .getResource("/seatunnel-locale.yaml")
                                        .toURI())
                        .toString();
        return new YamlSeaTunnelConfigBuilder(new FileInputStream(configPath)).build();
    }
}
