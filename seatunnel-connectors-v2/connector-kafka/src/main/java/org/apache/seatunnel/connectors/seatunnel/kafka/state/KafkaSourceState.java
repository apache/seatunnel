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

package org.apache.seatunnel.connectors.seatunnel.kafka.state;

import org.apache.seatunnel.connectors.seatunnel.kafka.source.KafkaSourceSplit;

import java.io.Serializable;
import java.util.Set;

public class KafkaSourceState implements Serializable {

    private static final long serialVersionUID = 2554717972821706108L;
    private Set<KafkaSourceSplit> assignedSplit;
    // Null in legacy snapshots and managed v1. Never recompute these offsets on recovery.
    private Set<KafkaSourceSplit> pendingSplits;

    public KafkaSourceState(
            Set<KafkaSourceSplit> assignedSplit, Set<KafkaSourceSplit> pendingSplits) {
        this.assignedSplit = assignedSplit;
        this.pendingSplits = pendingSplits;
    }

    public Set<KafkaSourceSplit> getPendingSplits() {
        return pendingSplits;
    }

    public KafkaSourceState(Set<KafkaSourceSplit> assignedSplit) {
        this.assignedSplit = assignedSplit;
    }

    public Set<KafkaSourceSplit> getAssignedSplit() {
        return assignedSplit;
    }

    public void setAssignedSplit(Set<KafkaSourceSplit> assignedSplit) {
        this.assignedSplit = assignedSplit;
    }
}
