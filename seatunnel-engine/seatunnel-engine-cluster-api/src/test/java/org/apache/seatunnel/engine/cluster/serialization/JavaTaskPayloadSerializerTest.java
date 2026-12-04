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

package org.apache.seatunnel.engine.cluster.serialization;

import org.apache.seatunnel.engine.cluster.exception.ClusterException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import java.io.Serializable;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

class JavaTaskPayloadSerializerTest {

    private final JavaTaskPayloadSerializer serializer = new JavaTaskPayloadSerializer();

    @Test
    void roundTripReconstructsThePayload() {
        TaskPayload payload = new TaskPayload(7L, Arrays.asList("a", "b"));

        byte[] bytes = serializer.serialize(payload);

        TaskPayload decoded = (TaskPayload) serializer.deserialize(bytes);
        Assertions.assertEquals(7L, decoded.id);
        Assertions.assertEquals(Arrays.asList("a", "b"), decoded.values);
    }

    @Test
    void deserializationResolvesClassesOnlyTheJobClassLoaderKnows(@TempDir Path directory)
            throws Exception {
        // Compile a payload class outside the test classpath and load it from a parentless
        // loader: decoding can only succeed if the codec asks the thread context class loader.
        Path source = directory.resolve("ClusterOnlyPayload.java");
        Files.write(
                source,
                ("public class ClusterOnlyPayload implements java.io.Serializable {"
                                + " private static final long serialVersionUID = 1L;"
                                + " public String value = \"payload\"; }")
                        .getBytes(StandardCharsets.UTF_8));
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        Assertions.assertNotNull(compiler, "the test JVM must run on a JDK");
        Assertions.assertEquals(0, compiler.run(null, null, null, source.toString()));

        try (URLClassLoader loader =
                new URLClassLoader(new URL[] {directory.toUri().toURL()}, null)) {
            Class<?> payloadClass = Class.forName("ClusterOnlyPayload", true, loader);
            Object payload = payloadClass.getDeclaredConstructor().newInstance();
            byte[] bytes = serializer.serialize(payload);

            Thread current = Thread.currentThread();
            ClassLoader previous = current.getContextClassLoader();
            current.setContextClassLoader(loader);
            try {
                Object decoded = serializer.deserialize(bytes);
                Assertions.assertEquals("ClusterOnlyPayload", decoded.getClass().getName());
                Assertions.assertEquals("payload", payloadClass.getField("value").get(decoded));
            } finally {
                current.setContextClassLoader(previous);
            }
        }
    }

    @Test
    void unserializablePayloadFailsWithContext() {
        ClusterException failure =
                Assertions.assertThrows(
                        ClusterException.class, () -> serializer.serialize(new Object()));
        Assertions.assertTrue(failure.getMessage().contains(Object.class.getName()));
    }

    private static final class TaskPayload implements Serializable {

        private static final long serialVersionUID = 1L;

        private final long id;
        private final java.util.List<String> values;

        private TaskPayload(long id, java.util.List<String> values) {
            this.id = id;
            this.values = values;
        }
    }
}
