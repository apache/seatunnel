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

package org.apache.seatunnel.api.common.metrics;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;

public class ThreadSafeCounter implements Counter, Serializable {

    private static final long serialVersionUID = 1L;

    private final String name;
    private final Unit unit;
    private static final AtomicLongFieldUpdater<ThreadSafeCounter> VOLATILE_VALUE_UPDATER =
            AtomicLongFieldUpdater.newUpdater(ThreadSafeCounter.class, "value");

    private volatile long value;

    public ThreadSafeCounter(String name) {
        this(name, Unit.COUNT, 0L);
    }

    /** Restores the measured value and unit without replaying counter increments. */
    public ThreadSafeCounter(String name, Unit unit, long initialCount) {
        this.name = name;
        this.unit = unit;
        this.value = initialCount;
    }

    @Override
    public void inc() {
        VOLATILE_VALUE_UPDATER.incrementAndGet(this);
    }

    @Override
    public void inc(long n) {
        VOLATILE_VALUE_UPDATER.addAndGet(this, n);
    }

    @Override
    public void dec() {
        VOLATILE_VALUE_UPDATER.decrementAndGet(this);
    }

    @Override
    public void dec(long n) {
        VOLATILE_VALUE_UPDATER.addAndGet(this, -n);
    }

    @Override
    public void set(long n) {
        VOLATILE_VALUE_UPDATER.set(this, n);
    }

    @Override
    public long getCount() {
        return VOLATILE_VALUE_UPDATER.get(this);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Unit unit() {
        // Serialized counters written by 3.1.0 have no unit field.
        return unit == null ? Unit.COUNT : unit;
    }

    @Override
    public String toString() {
        return "ThreadSafeCounter{" + "name='" + name + '\'' + ", value=" + value + '}';
    }
}
