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
 * Thrown when a change names something that does not exist: a group that is not defined, or a
 * worker that is not a member of the group it should be removed from.
 *
 * <p>It is kept apart from {@link IllegalArgumentException}, which reports a malformed request, so
 * that a caller who repeats a removal that was already applied can tell it from a mistake in the
 * request itself.
 */
public class WorkerGroupNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public WorkerGroupNotFoundException(String message) {
        super(message);
    }
}
