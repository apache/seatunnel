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

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.engine.common.loader.SeaTunnelChildFirstClassLoader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.MalformedURLException;
import java.net.URL;
import java.util.Collections;
import java.util.List;

public abstract class AbstractClassLoaderServiceTest {

    protected static DefaultClassLoaderService classLoaderService;

    abstract boolean cacheMode();

    @BeforeEach
    void setUp() {
        classLoaderService = new DefaultClassLoaderService(cacheMode(), null);
    }

    @Test
    void testBasicFunction() {
        SeaTunnelChildFirstClassLoader classLoader =
                (SeaTunnelChildFirstClassLoader)
                        classLoaderService.getClassLoader(2L, Collections.emptyList());
        Assertions.assertEquals(0, classLoader.getURLs().length);
        ClassLoader classLoader2 =
                classLoaderService.queryClassLoaderById(2L, Collections.emptyList()).get();
        Assertions.assertSame(classLoader, classLoader2);
        Assertions.assertEquals(
                1, classLoaderService.queryClassLoaderReferenceCount(2L, Collections.emptyList()));
        classLoaderService.releaseClassLoader(2L, Collections.emptyList());
        Assertions.assertEquals(
                0, classLoaderService.queryClassLoaderReferenceCount(2L, Collections.emptyList()));
        if (cacheMode()) {
            Assertions.assertTrue(
                    classLoaderService
                            .queryClassLoaderById(2L, Collections.emptyList())
                            .isPresent());
        } else {
            Assertions.assertFalse(
                    classLoaderService
                            .queryClassLoaderById(2L, Collections.emptyList())
                            .isPresent());
        }
    }

    @Test
    void testJarOrderMismatch() throws MalformedURLException {
        ClassLoader classLoader1 =
                classLoaderService.getClassLoader(
                        3L,
                        Lists.newArrayList(
                                new URL("file:///fake.jar"), new URL("file:///console.jar")));
        ClassLoader classLoader2 =
                classLoaderService.getClassLoader(
                        3L,
                        Lists.newArrayList(
                                new URL("file:///console.jar"), new URL("file:///fake.jar")));
        Assertions.assertSame(classLoader1, classLoader2);
        Assertions.assertEquals(
                2,
                classLoaderService.queryClassLoaderReferenceCount(
                        3L,
                        Lists.newArrayList(
                                new URL("file:///console.jar"), new URL("file:///fake.jar"))));
        classLoaderService.releaseClassLoader(
                3L,
                Lists.newArrayList(new URL("file:///fake.jar"), new URL("file:///console.jar")));
        Assertions.assertEquals(
                1,
                classLoaderService.queryClassLoaderReferenceCount(
                        3L,
                        Lists.newArrayList(
                                new URL("file:///console.jar"), new URL("file:///fake.jar"))));
    }

    @Test
    void testErrorInvoke() throws MalformedURLException {
        classLoaderService.releaseClassLoader(
                2L,
                Lists.newArrayList(new URL("file:///fake.jar"), new URL("file:///console.jar")));
        Assertions.assertEquals(0, classLoaderService.queryClassLoaderCount());
    }

    @Test
    void testDeploymentHandleResolvesOnlyRequestedClasspaths() throws MalformedURLException {
        List<URL> source = List.of(new URL("file:/source.jar"), new URL("file:/common.jar"));
        List<URL> sink = List.of(new URL("file:/sink.jar"));
        try (ClassLoaderLease lease = classLoaderService.registerClassLoaderLease(3L)) {
            ClassLoaderHandle handle;
            try (ClassLoaderLease.Usage usage = lease.beginUsage()) {
                handle = usage;
                Assertions.assertEquals(0, classLoaderService.queryClassLoaderCount());
                ClassLoader loader = handle.getOrResolveClassLoader(source);
                Assertions.assertNotSame(loader, handle.getOrResolveClassLoader(sink));
                Assertions.assertSame(
                        loader,
                        handle.getOrResolveClassLoader(List.of(source.get(1), source.get(0))));
                Assertions.assertEquals(
                        2, classLoaderService.queryClassLoaderReferenceCount(3L, source));
                Assertions.assertEquals(
                        1, classLoaderService.queryClassLoaderReferenceCount(3L, sink));
            }
            Assertions.assertThrows(
                    IllegalStateException.class, () -> handle.getOrResolveClassLoader(source));
            Assertions.assertEquals(
                    0, classLoaderService.queryClassLoaderReferenceCount(3L, source));
            Assertions.assertEquals(0, classLoaderService.queryClassLoaderReferenceCount(3L, sink));
        }
    }

    @Test
    void testLeaseRetirementAllowsExistingDeploymentToFinish() throws MalformedURLException {
        List<URL> jars = List.of(new URL("file:/connector.jar"));
        ClassLoaderLease lease = ClassLoaderLease.open(classLoaderService, 3L);
        ClassLoaderLease.Usage running = lease.beginUsage();
        ClassLoader loader = running.getOrResolveClassLoader(jars);
        try (ClassLoaderLease.Usage starting = lease.beginUsage()) {
            lease.close();
            Assertions.assertThrows(IllegalStateException.class, lease::beginUsage);
            Assertions.assertSame(loader, starting.getOrResolveClassLoader(jars));
            Assertions.assertSame(loader, starting.getOrResolveClassLoader(jars));
            Assertions.assertEquals(3, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
        }
        Assertions.assertEquals(1, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
        running.close();
        running.close();
        Assertions.assertThrows(
                IllegalStateException.class, () -> running.getOrResolveClassLoader(jars));
        Assertions.assertEquals(0, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
        Assertions.assertEquals(
                cacheMode(), classLoaderService.queryClassLoaderById(3L, jars).isPresent());
    }

    @Test
    void testDirectReleaseCannotConsumeLeasedReferences() {
        List<URL> jars = Collections.emptyList();
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try (ClassLoaderLease lease = ClassLoaderLease.open(classLoaderService, 3L)) {
            ClassLoader loader = classLoaderService.getClassLoader(3L, jars);
            try (ClassLoaderLease.Usage usage = lease.beginUsage()) {
                Assertions.assertSame(loader, usage.getOrResolveClassLoader(jars));
                Thread.currentThread().setContextClassLoader(loader);
                classLoaderService.releaseClassLoader(3L, jars);
                classLoaderService.releaseClassLoader(3L, jars);
                Assertions.assertEquals(
                        1, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
                Assertions.assertSame(loader, Thread.currentThread().getContextClassLoader());
            }
            if (cacheMode()) {
                Assertions.assertSame(loader, Thread.currentThread().getContextClassLoader());
            } else {
                Assertions.assertNull(Thread.currentThread().getContextClassLoader());
            }
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Test
    void testLeasedClassLoaderSharingAcrossJobs() {
        List<URL> jars = Collections.emptyList();
        try (ClassLoaderLease first = ClassLoaderLease.open(classLoaderService, 3L);
                ClassLoaderLease second = ClassLoaderLease.open(classLoaderService, 4L);
                ClassLoaderLease.Usage running = first.beginUsage()) {
            ClassLoader loader = running.getOrResolveClassLoader(jars);
            try (ClassLoaderLease.Usage other = second.beginUsage()) {
                ClassLoader secondLoader = other.getOrResolveClassLoader(jars);
                Assertions.assertEquals(cacheMode(), loader == secondLoader);
            }
            Assertions.assertSame(loader, classLoaderService.queryClassLoaderById(3L, jars).get());
            Assertions.assertEquals(1, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
        }
    }

    @Test
    void testLateReleaseAfterServiceCloseDoesNotConsumeReplacement() {
        List<URL> jars = Collections.emptyList();
        try (ClassLoaderLease lease = ClassLoaderLease.open(classLoaderService, 3L)) {
            ClassLoaderLease.Usage previous = lease.beginUsage();
            ClassLoader original = previous.getOrResolveClassLoader(jars);
            classLoaderService.close();
            try (ClassLoaderLease.Usage current = lease.beginUsage()) {
                ClassLoader replacement = current.getOrResolveClassLoader(jars);
                Assertions.assertNotSame(original, replacement);
                previous.close();
                Assertions.assertSame(
                        replacement, classLoaderService.queryClassLoaderById(3L, jars).get());
                Assertions.assertEquals(
                        1, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
            }
            Assertions.assertEquals(0, classLoaderService.queryClassLoaderReferenceCount(3L, jars));
        }
    }

    @AfterEach
    void close() {
        classLoaderService.close();
    }
}
