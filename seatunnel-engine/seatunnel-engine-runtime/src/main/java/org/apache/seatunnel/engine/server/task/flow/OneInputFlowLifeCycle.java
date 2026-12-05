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

package org.apache.seatunnel.engine.server.task.flow;

import java.io.IOException;

/**
 * A processing component that gets one piece of data at one time from other components inside the
 * engine
 *
 * @see OneOutputFlowLifeCycle
 * @see SourceFlowLifeCycle
 */
public interface OneInputFlowLifeCycle<T> extends FlowLifeCycle {

    /** Processes a record delivered by the upstream flow. */
    void received(T record) throws IOException;
}
