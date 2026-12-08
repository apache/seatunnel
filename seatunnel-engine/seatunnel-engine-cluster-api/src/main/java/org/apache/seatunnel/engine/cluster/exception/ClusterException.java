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

package org.apache.seatunnel.engine.cluster.exception;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Base class for control-plane failures the engine business layer can reason about.
 *
 * <p>Both control-plane implementations translate their native failures into this model, so retry
 * decisions never depend on Hazelcast exception classes or gRPC status codes.
 */
@Experimental
public class ClusterException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates a cluster failure.
     *
     * @param message failure details
     */
    public ClusterException(String message) {
        super(message);
    }

    /**
     * Creates a cluster failure with its native cause.
     *
     * @param message failure details
     * @param cause native transport or control-plane failure
     */
    public ClusterException(String message, Throwable cause) {
        super(message, cause);
    }
}
