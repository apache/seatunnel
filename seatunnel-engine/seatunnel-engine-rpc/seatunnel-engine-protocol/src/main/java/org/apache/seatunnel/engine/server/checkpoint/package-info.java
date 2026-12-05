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

/**
 * Checkpoint messages shared by engine tasks and the member protocol. SeaTunnel 3.1.0 registered
 * its checkpoint-trigger operation by factory and type ID, then serialized the operation's {@link
 * org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier} as a nested object. Keeping this
 * serializable class at its published JVM name allows those payloads to resolve it.
 *
 * <p>The engine worker protocol writes the checkpoint ID, timestamp, type and task sets as fields
 * of its own frame. It reconstructs the barrier from those fields on the receiving member.
 */
package org.apache.seatunnel.engine.server.checkpoint;
