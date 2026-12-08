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

package org.apache.seatunnel.engine.server.task.error;

/**
 * Decides whether a failure can be handled for an individual row. System failures must propagate so
 * the task can fail or recover.
 */
public interface RowErrorClassifier<T> {

    /**
     * Determines if the error is row-level for the given row and context.
     *
     * @param t the thrown error
     * @param row the row being processed
     * @param ctx error context
     * @return true if row-level error, false if system-level
     */
    boolean isRowError(Throwable t, T row, RowErrorContext ctx);
}
