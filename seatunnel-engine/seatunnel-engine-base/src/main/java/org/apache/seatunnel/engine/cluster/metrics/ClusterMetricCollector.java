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

package org.apache.seatunnel.engine.cluster.metrics;

/**
 * Receives a service's measurements during one collection pass.
 *
 * <p>Collectors and their children belong to that pass; a source must not retain them for
 * asynchronous reporting. Child collectors inherit all existing tags.
 */
public interface ClusterMetricCollector {
    /**
     * Derives the scope for a service, task group, or task without modifying the parent scope.
     *
     * @param name tag name
     * @param value tag value
     * @return a collector that adds the tag to all of its samples
     */
    ClusterMetricCollector withTag(String name, String value);

    /**
     * Emits an integral measurement without losing precision to floating-point conversion.
     *
     * @param name metric name within the current scope
     * @param unit name of the measurement unit declared by the engine metric
     * @param value current sample
     */
    void collect(String name, String unit, long value);

    /**
     * Emits a floating-point measurement, such as a meter's event rate.
     *
     * @param name metric name within the current scope
     * @param unit name of the measurement unit declared by the engine metric
     * @param value current sample
     */
    void collect(String name, String unit, double value);
}
