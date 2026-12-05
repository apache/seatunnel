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
 * Worker implementations for deployed tasks. Task payloads from SeaTunnel 3.1 refer to classes
 * in this package. The Hazelcast compatibility adapter accepts the released reader and writer
 * registration operations and schema-change checkpoint operations and dispatches them to the
 * worker using engine-owned endpoints and futures.
 *
 * <p>Applications that linked directly to Hazelcast address or invocation-future methods on
 * SeaTunnelTask, SourceSplitEnumeratorTask or SinkAggregatedCommitterTask need to migrate those
 * calls. The public connector SPI and the 3.1 member protocol have separate binary contracts.
 */
package org.apache.seatunnel.engine.server.task;
