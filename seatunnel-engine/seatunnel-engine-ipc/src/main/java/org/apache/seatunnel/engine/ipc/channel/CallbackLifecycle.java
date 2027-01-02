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

package org.apache.seatunnel.engine.ipc.channel;

/**
 * Coordinates callback admission and shutdown on one connection. The lifecycle itself guards
 * endpoint callbacks. The pipeline binds {@link #transportAdmission()} once for the transport and
 * codecs, which must allow stream closure even while a read is blocked.
 *
 * <p>Use a fresh instance per channel. Implementations must be thread-safe, nonblocking and must
 * not throw. Extend {@link DefaultCallbackLifecycle} to customize admission while retaining its
 * shutdown ordering.
 */
public interface CallbackLifecycle extends CallbackAdmission {
    /** @return whether the connection is still accepting callbacks */
    boolean isActive();

    /**
     * @return the gate for blocking stream operations. It must observe the same stop signal without
     *     counting these operations as outstanding endpoint callbacks.
     */
    default CallbackAdmission transportAdmission() {
        return this::isActive;
    }

    /**
     * Reject further entries. The channel calls this once outside its monitor before notifying the
     * owner, even if it closes before start or during initialization. Any existing pipeline has
     * stopped dispatch. Admitted callbacks may still finish.
     */
    void stopAdmission();

    /**
     * Stop admission and arrange cleanup once all admitted endpoint callbacks have returned. Run
     * cleanup outside lifecycle locks, immediately when idle or on the last callback's exit.
     *
     * @param finish terminal notification and physical stream closure to run exactly once
     */
    void closeWhenIdle(Runnable finish);
}
