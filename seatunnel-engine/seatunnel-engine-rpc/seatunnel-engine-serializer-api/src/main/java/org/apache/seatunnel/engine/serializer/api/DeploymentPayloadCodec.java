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

package org.apache.seatunnel.engine.serializer.api;

/**
 * Encodes the independently loadable objects in a job or task deployment.
 *
 * <p>A job can use a distinct plugin class loader for each logical vertex and each worker task. The
 * caller acquires and releases those loaders. A codec must restore any thread context it changes
 * before returning, including when deserialization fails.
 *
 * <p>The component writing a deployment must select a format readable by its recipients and by the
 * future coordinator restoring that deployment. The store and transport preserve those bytes
 * unchanged. The decoder may instantiate plugin classes, so its caller must establish the payload's
 * provenance before decoding. Calls may run concurrently.
 */
public interface DeploymentPayloadCodec {
    /**
     * Encodes one deployment object for transport or later recovery.
     *
     * @param value object accepted by this codec's deployment format
     * @return bytes to pass unchanged to a compatible decoder
     */
    byte[] encode(Object value);

    /**
     * Restores one deployment object with the caller's class loader and checks the expected type.
     *
     * @param payload bytes produced by a compatible encoder
     * @param type type required by this part of the deployment
     * @param classLoader job class loader, or null to use the codec's normal resolution
     * @param <T> deployment object type
     * @return decoded object of the expected type
     */
    <T> T decode(byte[] payload, Class<T> type, ClassLoader classLoader);
}
