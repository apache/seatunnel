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

package org.apache.seatunnel.engine.server.utils;

import org.slf4j.Logger;

import java.util.function.BiConsumer;

/**
 * Logging helpers for asynchronous completion callbacks.
 *
 * <p>A callback that throws after the operation completed has nowhere to propagate the failure, so
 * it is logged and the thread is not interrupted further. The engine keeps this helper independent
 * of Hazelcast so business callbacks no longer need a Hazelcast logger.
 */
public final class EngineLoggerUtils {

    private static final String DEFAULT_FAILURE_MESSAGE = "Completion callback failed";

    private EngineLoggerUtils() {}

    /**
     * Wraps a completion callback so a failure inside it is logged instead of escaping.
     *
     * @param logger logger of the calling component
     * @param consumer callback receiving the result and the failure
     * @return a callback that never throws
     */
    public static <T> BiConsumer<T, ? super Throwable> withTryCatch(
            Logger logger, BiConsumer<T, ? super Throwable> consumer) {
        return withTryCatch(logger, DEFAULT_FAILURE_MESSAGE, consumer);
    }

    /**
     * Wraps a completion callback with a caller-supplied failure message.
     *
     * @param logger logger of the calling component
     * @param message message logged when the callback throws
     * @param consumer callback receiving the result and the failure
     * @return a callback that never throws
     */
    public static <T> BiConsumer<T, ? super Throwable> withTryCatch(
            Logger logger, String message, BiConsumer<T, ? super Throwable> consumer) {
        return (value, throwable) -> {
            try {
                consumer.accept(value, throwable);
            } catch (Throwable failure) {
                logger.error(message, failure);
            }
        };
    }
}
