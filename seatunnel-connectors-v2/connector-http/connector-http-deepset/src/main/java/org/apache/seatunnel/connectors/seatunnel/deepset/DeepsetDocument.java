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
package org.apache.seatunnel.connectors.seatunnel.deepset;

/**
 * Holds one validated Markdown upload and its provider reconciliation metadata.
 *
 * <p>Payloads live only until the synchronous write returns.
 */
final class DeepsetDocument {
    static final String OWNER_FIELD = "seatunnel_document_id";
    static final String FINGERPRINT_FIELD = "seatunnel_document_fingerprint";

    final String name;
    final String owner;
    final String fingerprint;
    final byte[] contents;
    final String metadata;

    DeepsetDocument(
            String name, String owner, String fingerprint, byte[] contents, String metadata) {
        this.name = name;
        this.owner = owner;
        this.fingerprint = fingerprint;
        this.contents = contents;
        this.metadata = metadata;
    }
}
