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

package org.apache.seatunnel.engine.cluster.event;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * One read from an {@link EventBuffer}.
 *
 * <p>{@link #size()} counts the events that are readable now and {@link #readCount()} counts the
 * events the buffer advanced over, which can be larger when sequences were skipped.
 *
 * @param <T> event type
 */
@Experimental
public interface EventBufferBatch<T> extends Iterable<T> {

    /**
     * Returns the number of events in this batch.
     *
     * @return event count
     */
    int size();

    /**
     * Returns how many sequences the batch covers.
     *
     * @return sequences consumed by this read
     */
    int readCount();
}
