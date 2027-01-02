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

package org.apache.seatunnel.engine.server.common.statestore.jar;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;

/**
 * Store of the reference counts of shared connector jars.
 *
 * <p>Each entry records how many jobs use a connector jar that is stored in {@code SHARED} mode.
 * The jar file is deleted only after its count has dropped to zero, so a new master must read the
 * same counts after a failover.
 *
 * <p>Of the updates to a count, only {@link #decrementAndGet} is atomic. Callers raise a count with
 * {@code get} followed by {@code put}, and drop an unused jar with {@code get} followed by {@code
 * remove}. Neither sequence is atomic, so a concurrent update of the same jar can be lost.
 *
 * <p>The store exposes iteration to engine code because the cleanup task has to find every unused
 * jar and the metrics report the total of all counts. {@code entrySet()} and {@code values()}
 * return a snapshot that is not backed by the store, so entries may be removed from the store while
 * the snapshot is iterated.
 */
public interface ConnectorJarRefCountStateStore
        extends IterableStateStore<ConnectorJarIdentifier, RefCount> {

    /**
     * Atomically decrements the reference count of a connector jar by one.
     *
     * <p>The count has no lower bound: decrementing a count of zero gives {@code -1}. The cleanup
     * task treats every count of zero or less as unused.
     *
     * @param identifier connector jar whose count is decremented
     * @return the updated count, or {@code null} if the jar is not tracked
     * @implSpec Implementations must not start tracking an absent jar and must return {@code null}
     *     for it.
     */
    RefCount decrementAndGet(ConnectorJarIdentifier identifier);
}
