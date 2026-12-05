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
 * Engine settings shared by the planner, members and the SeaTunnel 3.1 configuration entry points.
 *
 * <p>The released {@link org.apache.seatunnel.engine.common.config.EngineConfig} stays in this
 * package so existing Java clients and configuration providers can link its getters and setters.
 * The YAML reader shares package access with the 3.1 adapter that resolves imports and properties.
 * Job settings keep transient sample controls package-private to the configuration code.
 */
package org.apache.seatunnel.engine.common.config;
