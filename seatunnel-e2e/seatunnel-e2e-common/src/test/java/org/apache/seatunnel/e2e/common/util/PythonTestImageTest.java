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
import org.testcontainers.containers.GenericContainer;

import com.github.dockerjava.api.command.InspectImageResponse;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PythonTestImageTest {
    @ParameterizedTest
    @CsvSource({"x86_64,amd64", "aarch64,arm64", "armv7l,arm/v7", "ppc64le,ppc64le"})
    void buildsForTheRunnableImageWhenIndexMetadataIsMissing(String machine, String arch) {
        String dockerfile =
                PythonTestImage.dockerfile("engine:11", PythonTestImage.linuxPlatform(machine), "");
        assertTrue(dockerfile.startsWith("FROM --platform=linux/" + arch + " engine:11\n"));
        assertFalse(dockerfile.contains("USER "));
    }

    @ParameterizedTest
    @CsvSource({"linux,", ",amd64", "'',amd64", "linux,''"})
    void probesIncompleteMetadataOfflineAndRestoresTheRunnableUser(String os, String arch) {
        InspectImageResponse image = mock(InspectImageResponse.class);
        when(image.getOs()).thenReturn(os);
        when(image.getArch()).thenReturn(arch);
        GenericContainer<?> probe = mock(GenericContainer.class, RETURNS_DEEP_STUBS);
        when(probe.getLogs()).thenReturn("aarch64\n");
        when(probe.getContainerInfo().getConfig().getUser()).thenReturn("185");

        String dockerfile = PythonTestImage.recipe("engine:17", image, () -> probe);

        verify(probe).withNetworkMode("none");
        verify(probe).start();
        verify(probe).close();
        assertTrue(dockerfile.startsWith("FROM --platform=linux/arm64 engine:17\nUSER root\n"));
        assertTrue(dockerfile.endsWith("USER 185\n"));
    }

    @Test
    void closesFailedProbeAndPropagatesStartupFailure() {
        GenericContainer<?> probe = mock(GenericContainer.class);
        IllegalStateException failure = new IllegalStateException("start failed");
        doThrow(failure).when(probe).start();

        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                PythonTestImage.recipe(
                                        "engine:17",
                                        mock(InspectImageResponse.class),
                                        () -> probe)));
        verify(probe).close();
    }

    @Test
    void retainsTheInspectedPlatformAndRestoresTheEngineUser() {
        InspectImageResponse image = mock(InspectImageResponse.class, RETURNS_DEEP_STUBS);
        when(image.getOs()).thenReturn("linux");
        when(image.getArch()).thenReturn("amd64");
        when(image.getConfig().getUser()).thenReturn("spark");
        String dockerfile =
                PythonTestImage.recipe(
                        "engine:17",
                        image,
                        () -> {
                            throw new AssertionError("unexpected probe");
                        });
        assertTrue(dockerfile.startsWith("FROM --platform=linux/amd64 engine:17\nUSER root\n"));
        assertTrue(dockerfile.endsWith("USER spark\n"));
    }
}
