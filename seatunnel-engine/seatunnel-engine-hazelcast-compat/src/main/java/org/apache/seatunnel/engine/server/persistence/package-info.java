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
 * Hazelcast map persistence entry points referenced by released member configurations.
 *
 * <p>SeaTunnel 3.1.0 configuration names {@code
 * org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory} in Hazelcast's {@code
 * factory-class-name} setting. The factory passes the map name as the persistence namespace. Its
 * {@link org.apache.seatunnel.engine.server.persistence.FileMapStore} adapter opens the configured
 * map storage plugin and restores its recorded expiration times.
 *
 * <p>The file plugin owns the write-ahead log format. This adapter converts task locations embedded
 * in checkpoint coordination records between their member representation and the task type readable
 * by 3.1.0.
 */
package org.apache.seatunnel.engine.server.persistence;
