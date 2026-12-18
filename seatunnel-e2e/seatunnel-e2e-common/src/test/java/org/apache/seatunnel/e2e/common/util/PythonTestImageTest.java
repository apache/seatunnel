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

package org.apache.seatunnel.e2e.common.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PythonTestImageTest {
    @ParameterizedTest
    @CsvSource({"x86_64,amd64", "aarch64,arm64", "armv7l,arm/v7", "ppc64le,ppc64le"})
    void buildsForTheRunnableImageWhenIndexMetadataIsMissing(String machine, String arch) {
        String dockerfile =
                PythonTestImage.dockerfile("engine:11", PythonTestImage.linuxPlatform(machine), "");
        assertTrue(dockerfile.startsWith("FROM --platform=linux/" + arch + " engine:11\n"));
        assertFalse(dockerfile.contains("USER "));
    }

    @Test
    void retainsTheInspectedPlatformAndRestoresTheEngineUser() {
        String dockerfile = PythonTestImage.dockerfile("engine:17", "linux/amd64", "spark");
        assertTrue(dockerfile.startsWith("FROM --platform=linux/amd64 engine:17\nUSER root\n"));
        assertTrue(dockerfile.endsWith("USER spark\n"));
    }
}
