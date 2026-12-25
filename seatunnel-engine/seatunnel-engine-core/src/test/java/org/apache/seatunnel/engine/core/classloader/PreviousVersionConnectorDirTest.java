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

package org.apache.seatunnel.engine.core.classloader;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

/** A job keeps loading from the jars it was submitted with after the node was upgraded. */
class PreviousVersionConnectorDirTest {

    private static final String RESOURCE = "connector-version.txt";

    @TempDir Path connectorDir;

    @TempDir Path previousDir;

    @Test
    void testSameNameDependencyDoesNotLoadAnotherJobsConnector() throws IOException {
        String name = "connector-fake-3.1.0.jar";
        jar(previousDir.resolve(name), "connector");
        Path dependency = Files.createDirectories(connectorDir.resolve("lib")).resolve(name);
        jar(dependency, "dependency");
        List<URL> other = Collections.singletonList(dependency.toUri().toURL());
        List<URL> connector = Collections.singletonList(connectorDir.resolve(name).toUri().toURL());
        DefaultClassLoaderService service =
                new DefaultClassLoaderService(
                        true, null, new ConnectorJarLocator(connectorDir, previousDir.toString()));
        try (URLClassLoader connectorLoader = openLoader(service, 1L, connector)) {
            Assertions.assertEquals("connector", read(connectorLoader));
            Files.delete(dependency);
            // With no node, missing jars are left on the classpath instead of failing deployment.
            try (URLClassLoader dependencyLoader = openLoader(service, 2L, other)) {
                Assertions.assertNull(dependencyLoader.getResource(RESOURCE));
            }
        } finally {
            service.close();
        }
    }

    @Test
    void testJobLoadsItsJarFromThePreviousVersionDir() throws IOException {
        // the upgrade replaced connector-fake-3.1.0.jar by connector-fake-3.2.0.jar
        List<URL> recorded =
                Collections.singletonList(
                        connectorDir.resolve("connector-fake-3.1.0.jar").toUri().toURL());
        jar(connectorDir.resolve("connector-fake-3.2.0.jar"), "3.2.0");
        jar(previousDir.resolve("connector-fake-3.1.0.jar"), "3.1.0");

        DefaultClassLoaderService service =
                new DefaultClassLoaderService(
                        false, null, new ConnectorJarLocator(connectorDir, previousDir.toString()));
        try (URLClassLoader classLoader = openLoader(service, 1L, recorded)) {
            Assertions.assertEquals("3.1.0", read(classLoader));
            // the loader is still found and released by the jars the job recorded
            Assertions.assertSame(classLoader, service.getClassLoader(1L, recorded));
            Assertions.assertEquals(2, service.queryClassLoaderReferenceCount(1L, recorded));
            service.releaseClassLoader(1L, recorded);
            service.releaseClassLoader(1L, recorded);
            Assertions.assertEquals(0, service.queryClassLoaderCount());
        } finally {
            service.close();
        }
    }

    @Test
    void testCacheModeKeepsOldAndNewJobsOnTheirOwnJars() throws IOException {
        List<URL> oldJob =
                Collections.singletonList(
                        connectorDir.resolve("connector-fake-3.1.0.jar").toUri().toURL());
        Path newJar = connectorDir.resolve("connector-fake-3.2.0.jar");
        jar(newJar, "3.2.0");
        jar(previousDir.resolve("connector-fake-3.1.0.jar"), "3.1.0");

        DefaultClassLoaderService service =
                new DefaultClassLoaderService(
                        true, null, new ConnectorJarLocator(connectorDir, previousDir.toString()));
        try (URLClassLoader oldLoader = openLoader(service, 1L, oldJob);
                URLClassLoader newLoader =
                        openLoader(
                                service, 2L, Collections.singletonList(newJar.toUri().toURL()))) {
            Assertions.assertEquals("3.1.0", read(oldLoader));
            Assertions.assertEquals("3.2.0", read(newLoader));
            Assertions.assertSame(oldLoader, service.getClassLoader(3L, oldJob));
        } finally {
            service.close();
        }
    }

    @Test
    void testJarAtItsRecordedPathWinsOverThePreviousVersionDir() throws IOException {
        Path recordedJar = connectorDir.resolve("connector-fake-3.1.0.jar");
        jar(recordedJar, "recorded");
        jar(previousDir.resolve("connector-fake-3.1.0.jar"), "previous");

        DefaultClassLoaderService service =
                new DefaultClassLoaderService(
                        false, null, new ConnectorJarLocator(connectorDir, previousDir.toString()));
        try (URLClassLoader classLoader =
                openLoader(service, 1L, Collections.singletonList(recordedJar.toUri().toURL()))) {
            Assertions.assertEquals("recorded", read(classLoader));
        } finally {
            service.close();
        }
    }

    // The service clears its cache without closing the loaders. Close them before JUnit deletes
    // the temporary jars on Windows.
    private static URLClassLoader openLoader(
            DefaultClassLoaderService service, long jobId, List<URL> jars) {
        return (URLClassLoader) service.getClassLoader(jobId, jars);
    }

    private static void jar(Path path, String version) throws IOException {
        try (OutputStream out = Files.newOutputStream(path);
                JarOutputStream jar = new JarOutputStream(out)) {
            jar.putNextEntry(new JarEntry(RESOURCE));
            jar.write(version.getBytes(StandardCharsets.UTF_8));
            jar.closeEntry();
        }
    }

    private static String read(ClassLoader classLoader) throws IOException {
        URL resource = classLoader.getResource(RESOURCE);
        Assertions.assertNotNull(resource);
        // no URL cache, so the temporary jar is not kept open
        java.net.URLConnection connection = resource.openConnection();
        connection.setUseCaches(false);
        try (java.io.InputStream in = connection.getInputStream()) {
            java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
            int b;
            while ((b = in.read()) >= 0) {
                bytes.write(b);
            }
            return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
        }
    }
}
