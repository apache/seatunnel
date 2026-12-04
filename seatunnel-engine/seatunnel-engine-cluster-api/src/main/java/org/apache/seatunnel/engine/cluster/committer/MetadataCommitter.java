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

package org.apache.seatunnel.engine.cluster.committer;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;

import java.util.List;

/**
 * Commits a batch of metadata records as one atomic, durable state transition.
 *
 * <p>Business code writes through domain repositories, which build a batch for one logical change
 * and hand it to this interface. The quorum implementation waits for a majority; the in-memory
 * implementation applies the batch directly for local mode and tests. Implementations must either
 * make the whole batch visible or none of it.
 */
@Experimental
public interface MetadataCommitter {

    /**
     * Commits records atomically and returns after they are durable.
     *
     * @param records records that belong to one logical state transition
     * @throws org.apache.seatunnel.engine.cluster.exception.ClusterException when the commit fails
     * @throws org.apache.seatunnel.engine.cluster.metadata.MetadataInvariantException when a record
     *     violates an authoritative-state invariant
     */
    void commit(List<MetadataRecord> records);
}
