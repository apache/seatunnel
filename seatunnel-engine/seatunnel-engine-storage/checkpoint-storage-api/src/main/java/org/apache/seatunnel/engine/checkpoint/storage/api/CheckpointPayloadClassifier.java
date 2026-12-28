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

package org.apache.seatunnel.engine.checkpoint.storage.api;

/** Decides from a checkpoint file's current payload whether that file may be deleted. */
@FunctionalInterface
public interface CheckpointPayloadClassifier {

    /**
     * Whether the file carrying {@code payload} is still the deletable entry the caller classified.
     * Returns false to keep the file: an entry whose payload is gone, unreadable, or no longer a
     * deletable automatic checkpoint may be a savepoint that reused the checkpoint id after the
     * caller's classification pass.
     *
     * @param payload the current payload of the candidate file
     * @return true when the file may be deleted, false to keep it
     */
    boolean isDeletable(byte[] payload);
}
