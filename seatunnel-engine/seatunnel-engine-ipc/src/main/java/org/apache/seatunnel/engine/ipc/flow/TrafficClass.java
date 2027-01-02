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

package org.apache.seatunnel.engine.ipc.flow;

/** Scheduling choices for a stream. Both peers must classify a given wire type the same way. */
public enum TrafficClass {
    /**
     * The default scheduler writes these frames in enqueue order. Concurrent callers may finish
     * encoding in a different order than they started. Custom schedulers may insert normal frames
     * between segments if the entire payload fits in one segment.
     */
    NORMAL,
    /** Fits in a single segment and can pass a normal frame at an insertion point. */
    PRIORITY
}
