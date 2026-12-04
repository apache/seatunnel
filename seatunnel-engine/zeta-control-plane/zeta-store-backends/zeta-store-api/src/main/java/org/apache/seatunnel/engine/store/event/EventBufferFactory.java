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

package org.apache.seatunnel.engine.store.event;

/**
 * Creates the bounded event buffers used by job event handlers.
 *
 * <p>Buffer names identify independent event streams within a cluster. All writers and readers
 * for one name must agree on the element type and capacity.
 */
public interface EventBufferFactory {

    /**
     * Creates a bounded buffer of the given name and capacity.
     *
     * <p>Creating a buffer twice with the same name returns a view over the existing storage.
     *
     * @param name buffer name
     * @param capacity maximum number of events kept
     * @param <T> event type
     * @return the event buffer
     */
    <T> EventBuffer<T> create(String name, int capacity);
}
