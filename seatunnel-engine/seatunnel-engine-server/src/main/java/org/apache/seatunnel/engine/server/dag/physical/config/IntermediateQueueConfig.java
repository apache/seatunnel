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

package org.apache.seatunnel.engine.server.dag.physical.config;

public class IntermediateQueueConfig implements FlowConfig {
    private static final long serialVersionUID = 359090775438200503L;

    private final long queueID;
    /** 0 means use default capacity decided by engine runtime. */
    private final int capacity;

    public IntermediateQueueConfig(long queueID, int capacity) {
        this.queueID = queueID;
        this.capacity = capacity;
    }

    public long getQueueID() {
        return queueID;
    }

    public int getCapacity() {
        return capacity;
    }
}
