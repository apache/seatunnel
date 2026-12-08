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
 * Hazelcast serializer registrations for member messages, job records and checkpoint operations.
 * The {@code META-INF/services/com.hazelcast.DataSerializerHook} entries name the factory classes
 * in this package. Persisted values and peer messages select readers by factory and type ID.
 * Packaging changes must retain the registrations, IDs and field order used by those readers.
 */
package org.apache.seatunnel.engine.server.serializable;
