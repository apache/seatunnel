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
 * Hazelcast message tasks for the 3.1 client protocol. Hazelcast loads {@link
 * org.apache.seatunnel.engine.server.protocol.task.SeaTunnelMessageTaskFactoryProvider} by the name
 * registered in {@code
 * META-INF/services/com.hazelcast.client.impl.protocol.MessageTaskFactoryProvider}. The provider
 * binds released message IDs to their decoders. A forwarded request still returns its reply through
 * the original client codec.
 */
package org.apache.seatunnel.engine.server.protocol.task;
