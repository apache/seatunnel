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
 * The 3.1 application deployment SPI. Platform plugins register {@link
 * org.apache.seatunnel.engine.client.deployment.ApplicationClusterDescriptorFactory} by its fully
 * qualified name under {@code META-INF/services}. Retaining that name and the {@link
 * org.apache.seatunnel.engine.client.deployment.ClusterDescriptor} return type allows an existing
 * plugin JAR to be discovered and invoked without recompilation.
 */
package org.apache.seatunnel.engine.client.deployment;
