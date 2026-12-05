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

package org.apache.seatunnel.engine.serializer.api;

import java.io.IOException;

/**
 * Encodes individual engine storage records, including checkpoint state and persisted map entries.
 * Recovery selects the record's class before decoding its bytes. Implementations used for persisted
 * data must retain a reader for the formats already written by that store.
 */
public interface Serializer {

    /**
     * Encodes one record for storage.
     *
     * @param obj non-null record whose concrete type selects its storage schema
     * @return encoded record bytes
     * @throws IOException if the record cannot be encoded
     */
    <T> byte[] serialize(T obj) throws IOException;

    /**
     * Reconstructs one record with its storage schema.
     *
     * @param data bytes from the compatible writer
     * @param clz record type expected by the store
     * @return the decoded record
     * @throws IOException if the data cannot be decoded
     */
    <T> T deserialize(byte[] data, Class<T> clz) throws IOException;
}
