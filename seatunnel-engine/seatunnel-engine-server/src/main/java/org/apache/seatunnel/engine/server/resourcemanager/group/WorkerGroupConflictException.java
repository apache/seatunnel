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

package org.apache.seatunnel.engine.server.resourcemanager.group;

/**
 * Thrown when a well-formed change to the worker group definition cannot be applied to the current
 * state: the request is based on an outdated version, or it deletes a group that jobs still use.
 *
 * <p>It is kept apart from {@link IllegalArgumentException}, which reports a malformed request, so
 * that a caller can tell "read again and retry" from "fix the request".
 */
public class WorkerGroupConflictException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public WorkerGroupConflictException(String message) {
        super(message);
    }
}
