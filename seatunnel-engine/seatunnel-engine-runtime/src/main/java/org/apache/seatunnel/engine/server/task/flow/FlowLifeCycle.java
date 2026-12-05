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

package org.apache.seatunnel.engine.server.task.flow;

import java.io.IOException;

/**
 * Lifecycle of an operator in a task's processing chain. Implementations acquire resources at
 * startup and can interrupt blocking work on cancellation.
 */
public interface FlowLifeCycle {

    /** Initializes the operator before it is opened for record processing. */
    default void init() throws Exception {}

    /** Opens the operator and its external resources for this execution attempt. */
    default void open() throws Exception {}

    /**
     * Requests cancellation of work in progress, including blocking calls owned by the operator.
     */
    default void cancel() {}

    /** Releases resources when this execution attempt ends. */
    default void close() throws IOException {}

    /** Runs the operator's startup hook once the surrounding flow is ready. */
    default void hook() throws IOException {}

    /** Prepares the operator for closing while its resources are still available. */
    default void prepareClose() throws IOException {}
}
