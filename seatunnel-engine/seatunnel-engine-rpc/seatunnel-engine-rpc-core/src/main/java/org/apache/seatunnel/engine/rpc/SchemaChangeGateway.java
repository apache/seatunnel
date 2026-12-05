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

package org.apache.seatunnel.engine.rpc;

import java.util.concurrent.CompletionStage;

/**
 * Requests the checkpoints bracketing a schema change at the coordinator. The returned stage
 * acknowledges the coordinator's handling of the request. Callers wait for the corresponding
 * barrier and end notification before resuming work that depends on the schema change.
 *
 * @param <T> identity used to locate the source task within its pipeline
 */
public interface SchemaChangeGateway<T> {
    /** Requests the barrier that precedes the task's schema change. */
    CompletionStage<Object> schemaChangeBeforeCheckpoint(T task);

    /** Requests the barrier that follows the task's schema change. */
    CompletionStage<Object> schemaChangeAfterCheckpoint(T task);
}
