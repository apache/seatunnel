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

import java.util.List;

/** Forwards a local member's event batch to the active coordinator. */
@FunctionalInterface
public interface JobEventReporter {
    /**
     * Sends one batch to the coordinator selected for this attempt and waits for its response. The
     * caller owns retries. A missing response can follow successful delivery, so a retried batch
     * can be observed twice.
     *
     * @param events events in their local queue order; the sender may reuse the list once the call
     *     returns
     */
    void report(List<Event> events);
}
