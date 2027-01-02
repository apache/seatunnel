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
 * Tracks the endpoint callbacks using one channel's resources. Stopping admission prevents new
 * entries. Already admitted callbacks may finish before handlers receive the terminal event.
 *
 * <p>One monitor orders admission, stop and the last callback's return. Transport and codec
 * handlers only observe the volatile flag through {@link #isActive()}. No user code or stream
 * operation runs under this monitor.
 */
public class DefaultCallbackLifecycle implements CallbackLifecycle {
    private volatile boolean inactive;
    private int inFlight;
    private Runnable deferredClose;

    @Override
    public boolean isActive() {
        return !inactive;
    }

    @Override
    public synchronized boolean tryEnter() {
        if (inactive) {
            return false;
        }
        inFlight++;
        return true;
    }

    @Override
    public synchronized void stopAdmission() {
        inactive = true;
    }

    @Override
    public void leave() {
        Runnable finish;
        synchronized (this) {
            if (--inFlight != 0 || deferredClose == null) {
                return;
            }
            finish = deferredClose;
            deferredClose = null;
        }
        finish.run();
    }

    /**
     * Run cleanup after owner notification and the last endpoint callback, in either order. If a
     * handler closes its own channel, its return can complete cleanup without waiting.
     *
     * @param finish delivers the terminal event and closes the streams outside the monitor
     */
    @Override
    public void closeWhenIdle(Runnable finish) {
        synchronized (this) {
            inactive = true;
            if (inFlight != 0) {
                if (deferredClose == null) {
                    deferredClose = finish;
                }
                return;
            }
        }
        finish.run();
    }
}
