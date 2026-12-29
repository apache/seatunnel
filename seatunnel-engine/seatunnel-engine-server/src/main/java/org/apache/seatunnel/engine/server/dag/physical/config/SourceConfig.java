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

import org.apache.seatunnel.engine.server.execution.TaskLocation;

public class SourceConfig implements FlowConfig {

    private TaskLocation enumeratorTask;
    // Assigned by physical planning for the dedicated fact reader, never for ordinary sources.
    private boolean dynamicLookupFactGate;
    // Enables the ordered bootstrap marker on the paired dimension source.
    private boolean dynamicLookupDimension;
    // Local handoff from lookup checkpoint completion to the fact reader's lifecycle thread.
    private IntermediateQueueConfig dynamicLookupGateCommandQueue;

    public TaskLocation getEnumeratorTask() {
        return enumeratorTask;
    }

    public void setEnumeratorTask(TaskLocation enumeratorTask) {
        this.enumeratorTask = enumeratorTask;
    }

    public boolean isDynamicLookupFactGate() {
        return dynamicLookupFactGate;
    }

    public boolean isDynamicLookupDimension() {
        return dynamicLookupDimension;
    }

    public void setDynamicLookupDimension(boolean dynamicLookupDimension) {
        this.dynamicLookupDimension = dynamicLookupDimension;
    }

    public void setDynamicLookupFactGate(boolean dynamicLookupFactGate) {
        this.dynamicLookupFactGate = dynamicLookupFactGate;
    }

    public IntermediateQueueConfig getDynamicLookupGateCommandQueue() {
        return dynamicLookupGateCommandQueue;
    }

    public void setDynamicLookupGateCommandQueue(
            IntermediateQueueConfig dynamicLookupGateCommandQueue) {
        this.dynamicLookupGateCommandQueue = dynamicLookupGateCommandQueue;
    }
}
