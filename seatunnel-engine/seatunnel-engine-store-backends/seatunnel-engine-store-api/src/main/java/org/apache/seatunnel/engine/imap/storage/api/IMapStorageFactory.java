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

package org.apache.seatunnel.engine.imap.storage.api;

import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;

import java.util.Map;

/** Discovers and creates map persistence plugins by the configured factory identifier. */
public interface IMapStorageFactory {

    /** Returns the identifier accepted in the map storage configuration. */
    String factoryIdentifier();

    /** Creates a storage instance with the supplied configuration for the map. */
    IMapStorage create(Map<String, Object> configuration) throws IMapStorageException;
}
