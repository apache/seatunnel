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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;

/**
 * Controls one published execution, even when a replacement later occupies the same location.
 * Retaining this handle does not keep the execution active. A command must never look up a
 * different group after this execution has rejected it.
 *
 * <p>Implementations must serialize cancellation with callback admission. The callback body runs
 * outside that critical section and may request cancellation of its own execution.
 */
public interface TaskGroupExecution {
    /**
     * Returns the context bound to this execution.
     *
     * @return the original context, never a replacement at the same location
     */
    TaskGroupContext getContext();

    /**
     * Requests cancellation and stops admitting callbacks. Returns without waiting for tasks or
     * callbacks already in progress. Repeated calls have no additional effect.
     */
    void cancel();

    /**
     * Submits work to this execution. If cancellation wins before the callback enters, the callback
     * is discarded. Admitted work retains the execution resources until it returns.
     *
     * @param callback work to run on a worker thread
     * @throws TaskGroupContextNotFoundException if the execution has already stopped
     * @throws java.util.concurrent.RejectedExecutionException if the executor rejects the work
     */
    void executeAsync(Runnable callback);
}
