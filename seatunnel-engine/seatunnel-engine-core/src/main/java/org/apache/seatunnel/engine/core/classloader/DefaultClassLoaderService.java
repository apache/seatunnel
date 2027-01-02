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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.com.google.common.io.Closer;

import org.apache.seatunnel.engine.common.exception.ClassLoaderErrorCode;
import org.apache.seatunnel.engine.common.exception.ClassLoaderException;
import org.apache.seatunnel.engine.common.loader.SeaTunnelChildFirstClassLoader;

import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.net.URL;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

@Slf4j
public class DefaultClassLoaderService implements ClassLoaderService {
    private final boolean cacheMode;

    /** All entries and their counters are guarded by the service monitor. */
    private final Map<Long, Map<String, Entry>> classLoaderCache = new HashMap<>();

    private final NodeEngine nodeEngine;
    public static final String SKIP_CHECK_JAR = "CLASSLOADER_SERVICE_SKIP_CHECK_JAR";

    /**
     * Creates the classloader service of one node.
     *
     * @param cacheMode whether loaders with equal jar identities are shared across jobs
     * @param nodeEngine owning node for local artifact checks, or null when no node is available
     */
    public DefaultClassLoaderService(boolean cacheMode, NodeEngine nodeEngine) {
        this.cacheMode = cacheMode;
        this.nodeEngine = nodeEngine;
        log.info("start classloader service" + (cacheMode ? " with cache mode" : ""));
    }

    @Override
    public synchronized ClassLoader getClassLoader(long jobId, Collection<URL> jars) {
        Entry entry = resolve(jobId, jars);
        entry.directReferences++;
        return entry.loader;
    }

    /** Register a job whose deployments return references to the exact cached entry acquired. */
    @Override
    public ClassLoaderLease registerClassLoaderLease(long jobId) {
        return new ClassLoaderLease(jobId, this::acquireForLease);
    }

    /**
     * Bind each return to the acquired entry. A late return after a service reset must never
     * decrement the replacement loader under the same key.
     */
    private synchronized ClassLoader acquireForLease(
            long jobId, Collection<URL> jars, Closer releases) {
        Entry entry = resolve(jobId, jars);
        releases.register(() -> releaseForLease(entry));
        entry.leaseReferences++;
        return entry.loader;
    }

    private Entry resolve(long jobId, Collection<URL> jars) {
        log.debug("Get classloader for job {} with jars {}", jobId, jars);
        long scope = cacheScope(jobId);
        String key = jarsKey(jars);
        Map<String, Entry> entries = classLoaderCache.get(scope);
        if (entries != null && entries.containsKey(key)) {
            return entries.get(key);
        }
        checkJars(jars);
        Entry entry = new Entry(scope, key, new SeaTunnelChildFirstClassLoader(jars));
        classLoaderCache.computeIfAbsent(scope, ignored -> new HashMap<>()).put(key, entry);
        log.info("Create classloader for job {} with jars {}", jobId, jars);
        return entry;
    }

    @SneakyThrows
    private void checkJars(Collection<URL> jars) {
        if (Objects.nonNull(nodeEngine)
                && !Boolean.parseBoolean(System.getenv().getOrDefault(SKIP_CHECK_JAR, "false"))) {
            for (URL jar : jars) {
                File file = new File(jar.toURI().getPath());
                if (!file.exists()) {
                    String host =
                            ((NodeEngineImpl) nodeEngine).getNode().getThisAddress().getHost();
                    throw new ClassLoaderException(
                            ClassLoaderErrorCode.NOT_FOUND_JAR,
                            "The jar file "
                                    + jar
                                    + " can not be found in node "
                                    + host
                                    + ", please ensure that the deployment paths of SeaTunnel on different nodes are consistent.");
                }
            }
        } else {
            log.debug("Run the test class without file checking");
        }
    }

    @Override
    public synchronized void releaseClassLoader(long jobId, Collection<URL> jars) {
        log.debug("Release classloader for job {} with jars {}", jobId, jars);
        Entry entry = find(jobId, jars);
        // A release by key can only return a reference acquired through getClassLoader.
        if (entry == null || entry.directReferences == 0) {
            return;
        }
        entry.directReferences--;
        recycleIfUnused(entry);
    }

    private synchronized void releaseForLease(Entry entry) {
        entry.leaseReferences--;
        recycleIfUnused(entry);
    }

    private void recycleIfUnused(Entry entry) {
        if (cacheMode || entry.referenceCount() != 0) {
            return;
        }
        Map<String, Entry> entries = classLoaderCache.get(entry.scope);
        if (entries == null || !entries.remove(entry.key, entry)) {
            return;
        }
        if (entries.isEmpty()) {
            classLoaderCache.remove(entry.scope);
        }
        log.info("Release classloader for job {} with jars {}", entry.scope, entry.key);
        recycleClassLoaderFromThread(entry.loader);
    }

    private static void recycleClassLoaderFromThread(ClassLoader classLoader) {
        Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getContextClassLoader() == classLoader)
                .forEach(
                        thread -> {
                            log.info("recycle classloader for thread " + thread.getName());
                            thread.setContextClassLoader(null);
                        });
    }

    private long cacheScope(long jobId) {
        if (cacheMode) {
            return 1L;
        }
        return jobId;
    }

    private static String jarsKey(Collection<URL> jars) {
        return jars.stream().map(URL::toString).sorted().collect(Collectors.joining());
    }

    private Entry find(long jobId, Collection<URL> jars) {
        Map<String, Entry> entries = classLoaderCache.get(cacheScope(jobId));
        if (entries == null) {
            return null;
        }
        return entries.get(jarsKey(jars));
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized Optional<ClassLoader> queryClassLoaderById(
            long jobId, Collection<URL> jars) {
        return Optional.ofNullable(find(jobId, jars)).map(entry -> entry.loader);
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized int queryClassLoaderReferenceCount(long jobId, Collection<URL> jars) {
        return Optional.ofNullable(find(jobId, jars)).map(Entry::referenceCount).orElse(0);
    }

    /** Only for test */
    @VisibleForTesting
    public synchronized int queryClassLoaderCount() {
        return classLoaderCache.values().stream().mapToInt(Map::size).sum();
    }

    @Override
    public synchronized void close() {
        log.info("close classloader service");
        classLoaderCache.clear();
    }

    /** One shared loader with independent counts for direct callers and deployment usages. */
    private static final class Entry {
        private final long scope;
        private final String key;
        private final ClassLoader loader;
        private int directReferences;
        private int leaseReferences;

        private Entry(long scope, String key, ClassLoader loader) {
            this.scope = scope;
            this.key = key;
            this.loader = loader;
        }

        private int referenceCount() {
            return directReferences + leaseReferences;
        }
    }
}
