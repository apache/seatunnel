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

package org.apache.seatunnel.engine.cluster.blob;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;

/** A metadata blob is missing, truncated or does not match its handle. */
@Experimental
public class BlobIntegrityException extends ClusterException {

    private static final long serialVersionUID = 1L;

    private final String digest;

    public BlobIntegrityException(String digest, String message) {
        super("Metadata blob " + digest + ": " + message);
        this.digest = digest;
    }

    public BlobIntegrityException(String digest, String message, Throwable cause) {
        super("Metadata blob " + digest + ": " + message, cause);
        this.digest = digest;
    }

    public String getDigest() {
        return digest;
    }
}
