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

package org.apache.seatunnel.resource.process.ipc.protocol;

/** Independent request and byte budgets. Large split transfers share checkpoint capacity. */
public enum TrafficClass {
    ORDINARY(32 * 1024 * 1024),
    CHECKPOINT(64 * 1024 * 1024),
    CONTROL(64 * 1024 * 1024),
    // A full control frame must leave room for the next renewal and its acknowledgement.
    LEASE(IpcFrameHeader.SEGMENT_BYTES);

    public final int maxBytes;

    TrafficClass(int maxBytes) {
        this.maxBytes = maxBytes;
    }
}
