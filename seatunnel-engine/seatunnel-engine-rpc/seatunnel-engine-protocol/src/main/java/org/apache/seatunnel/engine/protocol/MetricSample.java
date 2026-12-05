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

package org.apache.seatunnel.engine.protocol;

import java.util.Map;

/**
 * Read-only description of a worker metric. The view is valid only during its receiver callback.
 */
public interface MetricSample {
    /** @return the name published by the task, including any metric-specific suffix */
    String name();

    /**
     * @param key name of a tag on the current sample
     * @return the tag value, or null when the worker omitted it
     */
    String tag(String key);

    /**
     * @return an independent, mutable copy of the tags for a measurement retained by the
     *     coordinator
     */
    Map<String, String> tags();

    /**
     * Decodes one worker metrics payload. Readers can reuse a descriptor across callbacks because
     * receivers retain measurements by copying their tags and numeric values.
     */
    @FunctionalInterface
    interface Reader {
        /** Calls the receiver synchronously, in wire order, before returning to the caller. */
        void read(byte[] encoded, Receiver receiver);
    }

    /** Receives each sample in the order encoded, preserving its numeric type and precision. */
    interface Receiver {
        /**
         * @param sample descriptor valid for this callback only
         * @param value integral value as encoded by the worker
         */
        void consumeLong(MetricSample sample, long value);

        /**
         * @param sample descriptor valid for this callback only
         * @param value floating-point value as encoded by the worker
         */
        void consumeDouble(MetricSample sample, double value);
    }
}
