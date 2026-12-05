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
 * Execution identities shared by the planner, worker and state backends. The 3.1 task and task
 * group locations are serializable keys. A Java serialization stream records their binary class
 * names, and a worker reconstructing an existing key also needs its original equality and hash-code
 * semantics. Their placement in the base artifact lets storage and protocol code reuse those types.
 */
package org.apache.seatunnel.engine.server.execution;
