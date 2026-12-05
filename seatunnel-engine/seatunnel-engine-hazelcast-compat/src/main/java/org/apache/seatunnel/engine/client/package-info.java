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
 * The Java client entry points published with SeaTunnel 3.1. Applications compiled against {@link
 * org.apache.seatunnel.engine.client.SeaTunnelClient} resolve its constructor accepting {@code
 * com.hazelcast.client.config.ClientConfig} and its Hazelcast logger by their original JVM
 * descriptors. This compatibility artifact supplies those types to the embedded SDK and CLI.
 */
package org.apache.seatunnel.engine.client;
