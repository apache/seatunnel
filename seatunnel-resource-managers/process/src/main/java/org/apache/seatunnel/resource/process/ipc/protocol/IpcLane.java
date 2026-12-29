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

/** Execution lanes isolate lease renewals and control traffic from blocking task calls. */
public enum IpcLane {
    ORDINARY(TrafficClass.ORDINARY),
    CHECKPOINT(TrafficClass.CHECKPOINT),
    CONTROL(TrafficClass.CONTROL),
    LEASE(TrafficClass.CONTROL),
    REPLY(TrafficClass.CONTROL);

    final TrafficClass trafficClass;

    IpcLane(TrafficClass trafficClass) {
        this.trafficClass = trafficClass;
    }
}
