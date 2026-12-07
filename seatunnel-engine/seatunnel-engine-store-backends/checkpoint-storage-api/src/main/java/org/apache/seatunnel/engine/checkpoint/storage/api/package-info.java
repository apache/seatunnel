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
 * Checkpoint storage SPI published in SeaTunnel 3.1.0.
 *
 * <p>Members discover factories through {@code
 * META-INF/services/org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory}.
 * The built-in factories accept {@code localfile} and {@code hdfs} as the configured storage type.
 * Previously compiled plugins implement these same interfaces and may inherit from {@link
 * org.apache.seatunnel.engine.checkpoint.storage.api.AbstractCheckpointStorage}. Keep their binary
 * names and method descriptors when moving the storage API between artifacts.
 */
package org.apache.seatunnel.engine.checkpoint.storage.api;
