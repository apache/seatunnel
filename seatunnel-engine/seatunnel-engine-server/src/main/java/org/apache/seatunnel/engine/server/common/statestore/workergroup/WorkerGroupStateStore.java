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

package org.apache.seatunnel.engine.server.common.statestore.workergroup;

import java.util.NavigableMap;

/**
 * Store for the worker group definition of the cluster.
 *
 * <p>The definition decides which workers a job may be placed on, so a master that takes over must
 * read the same definition the previous master wrote. It is therefore authoritative state and has
 * to be at least as durable as the state of the jobs that name the groups.
 *
 * <p>The whole definition is one document. It is written only by the active master and replaced as
 * a whole, so the store needs no partial updates.
 *
 * <p>Every document is stored with its version, and the stored definition is the document with the
 * highest version. The version of the document decides which one is the latest, not the time at
 * which it was stored.
 *
 * <p>The store does not look into the documents and never removes one on its own. Which versions
 * are still needed is decided by the caller: a document that cannot be read must stay until an
 * administrator has dealt with it, and only the caller knows whether a document can be read.
 */
public interface WorkerGroupStateStore {

    /**
     * Reads every stored version of the definition.
     *
     * @return the stored documents by their version, the lowest version first; empty when nothing
     *     has been stored yet
     */
    NavigableMap<Long, String> readAll();

    /**
     * Stores a document under its version. The documents of the other versions stay as they are.
     *
     * @param version the version of the document; higher than every version that is stored
     * @param definition the definition document to store
     */
    void write(long version, String definition);

    /**
     * Removes the documents of the versions below the given one.
     *
     * <p>This only frees space. The documents that stay are never read instead of a higher version,
     * so a failure is reported by the store and not thrown: the next call removes what is left.
     *
     * @param version the lowest version to keep
     */
    void removeVersionsBelow(long version);
}
