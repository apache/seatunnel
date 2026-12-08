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
 * Adapters between engine deployments and the Hazelcast data used by 3.1 members and durable job
 * records. For example, {@link org.apache.seatunnel.engine.compat.hazelcast.WireTaskLocation}
 * retains the registered task-location type ID and field layout. The deployment codec uses the
 * job's class loader to resolve connector classes when reading existing payloads.
 */
package org.apache.seatunnel.engine.compat.hazelcast;
