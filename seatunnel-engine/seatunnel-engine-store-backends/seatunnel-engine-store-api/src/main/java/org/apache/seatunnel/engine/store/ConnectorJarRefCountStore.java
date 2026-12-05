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

package org.apache.seatunnel.engine.store;

import java.util.Collection;

/** Shared connector archive references that survive coordinator failover. */
public interface ConnectorJarRefCountStore<K> {
    /**
     * Installs a missing archive once before publishing its first reference. An installation
     * failure leaves it retryable.
     */
    void retain(K key, Runnable installIfMissing);

    /** Acquires an existing archive, including an unreferenced archive awaiting cleanup. */
    boolean retainIfPresent(K key);

    /** Releases one reference. Repeated releases after the count reaches zero leave it at zero. */
    void release(K key);

    /**
     * Returns whether the archive has a reference-count entry, including an entry at zero awaiting
     * cleanup.
     */
    boolean contains(K key);

    /**
     * Returns cleanup candidates. A concurrent submission can acquire any of them before deletion.
     */
    Collection<K> unusedKeys();

    /**
     * Rechecks the count and excludes acquisitions while deleting. A failed deletion remains
     * eligible for retry.
     */
    void deleteIfUnused(K key, Runnable delete);

    /** Returns the number of archive keys tracked by this store. */
    int size();

    /** Returns the sum of the reference counts across all tracked archives. */
    long totalReferences();
}
