/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.checkpoint.storage.api;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import java.util.Map;

/**
 * Creates checkpoint storage from the plugin configuration for a member. Providers are discovered
 * through the factory SPI and selected by their configured identifier.
 */
public interface CheckpointStorageFactory {

    /**
     * Returns the identifier matched against the checkpoint storage type in engine configuration.
     */
    String factoryIdentifier();

    /**
     * Opens storage using the plugin-specific configuration.
     *
     * @param configuration settings for this storage instance, including its filesystem or
     *     namespace where required
     * @return a storage instance ready to read and write pipeline state
     * @throws CheckpointStorageException if the plugin cannot initialize the storage
     */
    CheckpointStorage create(Map<String, String> configuration) throws CheckpointStorageException;
}
