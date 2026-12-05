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

package org.apache.seatunnel.engine.client;

import org.junitpioneer.jupiter.SetSystemProperty;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Starts embedded SDK tests with the member, client and engine settings used by 3.1. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SetSystemProperty(key = "seatunnel.config", value = "src/test/resources/client/seatunnel.yaml")
@SetSystemProperty(key = "hazelcast.config", value = "src/test/resources/client/hazelcast.yaml")
@SetSystemProperty(
        key = "hazelcast.client.config",
        value = "src/test/resources/client/hazelcast-client.yaml")
@interface ClientClusterConfiguration {}
