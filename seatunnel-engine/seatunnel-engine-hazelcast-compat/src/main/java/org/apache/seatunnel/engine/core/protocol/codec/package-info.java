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
 * Hazelcast client message codecs used by the 3.1 CLI and SDK. Each operation has a fixed request
 * ID, response ID and field layout. For example, a released SubmitJob request uses type 14549504
 * and carries an encoded job payload. The member translates these messages at the compatibility
 * boundary; the Java package name is part of the codec API, while the IDs identify frames on the
 * wire.
 */
package org.apache.seatunnel.engine.core.protocol.codec;
