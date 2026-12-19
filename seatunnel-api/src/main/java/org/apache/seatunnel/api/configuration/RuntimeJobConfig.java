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

package org.apache.seatunnel.api.configuration;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * An immutable node in the submitted configuration. Each lookup uses one literal key or array
 * index. No defaults, option conversions or path parsing are applied. Treat the entire tree as
 * sensitive, including fields belonging to other plugins.
 */
public final class RuntimeJobConfig implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final RuntimeJobConfig MISSING = new RuntimeJobConfig(null, true);

    // A scalar, explicit null, or an immutable container whose children are RuntimeJobConfig nodes.
    private final Object value;

    // Both missing and explicit null have a null payload. Keep the distinction across
    // serialization.
    private final boolean missing;

    private RuntimeJobConfig(Object value, boolean missing) {
        this.value = value;
        this.missing = missing;
    }

    /** Detach the submitted tree once, before plugin-specific options are expanded. */
    public static RuntimeJobConfig fromConfig(Config config) {
        return freeze(config.root().unwrapped());
    }

    /** Recursively copies each object and array so callers cannot mutate a nested container. */
    private static RuntimeJobConfig freeze(Object raw) {
        if (raw instanceof Map) {
            Map<String, RuntimeJobConfig> children = new LinkedHashMap<>();
            ((Map<?, ?>) raw).forEach((key, child) -> children.put((String) key, freeze(child)));
            return new RuntimeJobConfig(Collections.unmodifiableMap(children), false);
        }
        if (raw instanceof List) {
            List<RuntimeJobConfig> children = new ArrayList<>(((List<?>) raw).size());
            for (Object child : (List<?>) raw) {
                children.add(freeze(child));
            }
            return new RuntimeJobConfig(Collections.unmodifiableList(children), false);
        }
        return new RuntimeJobConfig(raw, false);
    }

    /**
     * Looks up one literal key, including any dots. Missing nodes propagate through further
     * lookups.
     *
     * @throws IllegalStateException if this node exists but is not an object
     */
    public RuntimeJobConfig get(String key) {
        Objects.requireNonNull(key, "key");
        return missing ? MISSING : fields().getOrDefault(key, MISSING);
    }

    /**
     * Returns a missing node if this node is missing or the index is past the end of the array.
     *
     * @throws IllegalArgumentException if the index is negative
     * @throws IllegalStateException if this node exists but is not an array
     */
    public RuntimeJobConfig get(int index) {
        if (index < 0) {
            throw new IllegalArgumentException("Expected a non-negative job configuration index");
        }
        if (missing) {
            return MISSING;
        }
        if (!(value instanceof List)) {
            throw new IllegalStateException("Expected a job configuration array");
        }
        List<?> elements = (List<?>) value;
        return index < elements.size() ? (RuntimeJobConfig) elements.get(index) : MISSING;
    }

    /**
     * Only freeze creates object nodes, so every entry has a literal string key and a node value.
     */
    @SuppressWarnings("unchecked")
    private Map<String, RuntimeJobConfig> fields() {
        if (!(value instanceof Map)) {
            throw new IllegalStateException("Expected a job configuration object");
        }
        return (Map<String, RuntimeJobConfig>) value;
    }

    /**
     * Returns the read-only set of literal keys.
     *
     * @throws IllegalStateException if this node is missing or is not an object
     */
    public Set<String> keys() {
        return fields().keySet();
    }

    /**
     * Counts direct children of an object or array.
     *
     * @throws IllegalStateException if this node is missing, null or a scalar
     */
    public int size() {
        return value instanceof List ? ((List<?>) value).size() : fields().size();
    }

    /** Returns true for an absent key or out-of-range index, including descendants of either. */
    public boolean isMissing() {
        return missing;
    }

    /** Returns true only for a value explicitly set to null in the submitted configuration. */
    public boolean isNull() {
        return !missing && value == null;
    }

    /** Returns the parsed string, boolean, number or explicit null. Never exposes a container. */
    public Object scalar() {
        if (missing || value instanceof Map || value instanceof List) {
            throw new IllegalStateException("Expected an existing job configuration scalar");
        }
        return value;
    }

    @Override
    public String toString() {
        return "RuntimeJobConfig{redacted}";
    }
}
