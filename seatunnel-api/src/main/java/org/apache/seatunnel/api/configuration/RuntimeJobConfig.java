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

    private final Object value;
    private final boolean missing;

    private RuntimeJobConfig(Object value, boolean missing) {
        this.value = value;
        this.missing = missing;
    }

    /** Detach the submitted tree once, before plugin-specific options are expanded. */
    public static RuntimeJobConfig fromConfig(Config config) {
        return freeze(config.root().unwrapped());
    }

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

    /** A dot in the key is literal. Missing children remain missing on further lookups. */
    public RuntimeJobConfig get(String key) {
        Objects.requireNonNull(key, "key");
        return missing ? MISSING : fields().getOrDefault(key, MISSING);
    }

    /** A non-negative index beyond the array returns a missing node. */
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

    @SuppressWarnings("unchecked")
    private Map<String, RuntimeJobConfig> fields() {
        if (!(value instanceof Map)) {
            throw new IllegalStateException("Expected a job configuration object");
        }
        return (Map<String, RuntimeJobConfig>) value;
    }

    public Set<String> keys() {
        return fields().keySet();
    }

    public int size() {
        return value instanceof List ? ((List<?>) value).size() : fields().size();
    }

    public boolean isMissing() {
        return missing;
    }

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
