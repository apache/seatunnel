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

package org.apache.seatunnel.engine.server.event;

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.List;

/** Sends engine events using the batch operation understood by SeaTunnel 3.1.0 members. */
public final class HazelcastJobEventReporter implements JobEventReporter {
    private final NodeEngineImpl node;

    /** @param node already-running member used to locate the coordinator for each attempt */
    public HazelcastJobEventReporter(NodeEngineImpl node) {
        this.node = node;
    }

    @Override
    public void report(List<Event> events) {
        NodeEngineUtil.sendOperationToMasterNode(node, new JobEventReportOperation(events)).join();
    }
}
