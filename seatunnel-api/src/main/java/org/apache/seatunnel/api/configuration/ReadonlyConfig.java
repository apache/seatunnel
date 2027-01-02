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
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigList;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigObject;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValue;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValueType;
import org.apache.seatunnel.shade.com.typesafe.config.impl.ConfigNumberUtils;

import org.apache.seatunnel.api.configuration.util.ConfigMapPathUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.seatunnel.api.configuration.util.ConfigUtil.convertToJsonString;
import static org.apache.seatunnel.api.configuration.util.ConfigUtil.convertValue;

@Slf4j
public class ReadonlyConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    /** Stores the concrete key/value pairs of this configuration object. */
    protected final Map<String, Object> confData;

    private ReadonlyConfig(Map<String, Object> confData) {
        this.confData = confData;
    }

    public static ReadonlyConfig fromMap(Map<String, Object> map) {
        return new ReadonlyConfig(map);
    }

    public static ReadonlyConfig fromConfig(Config config) {
        return fromMap(unwrapConfigObject(config.root()));
    }

    private static Map<String, Object> unwrapConfigObject(ConfigObject configObject) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<String, ConfigValue> entry : configObject.entrySet()) {
            result.put(entry.getKey(), unwrapConfigValue(entry.getValue()));
        }
        return result;
    }

    private static Object unwrapConfigValue(ConfigValue value) {
        if (value instanceof ConfigObject) {
            return unwrapConfigObject((ConfigObject) value);
        }
        if (value instanceof ConfigList) {
            List<Object> list = new ArrayList<>(((ConfigList) value).size());
            for (ConfigValue item : (ConfigList) value) {
                list.add(unwrapConfigValue(item));
            }
            return list;
        }
        if (value.valueType() == ConfigValueType.NUMBER) {
            return unwrapConfigNumber(value);
        }
        return value.unwrapped();
    }

    private static Object unwrapConfigNumber(ConfigValue value) {
        String originalText = ConfigNumberUtils.getOriginalText(value);
        if (originalText != null && isDecimalText(originalText)) {
            try {
                return normalizeDecimal(new BigDecimal(originalText));
            } catch (NumberFormatException ignored) {
                // Fall back to Typesafe Config's unwrapped value for non-decimal formats.
            }
        }
        return value.unwrapped();
    }

    /**
     * Returns a {@link Double} when {@code exact} can be represented without precision loss,
     * otherwise keeps the exact {@link BigDecimal}.
     */
    public static Object normalizeDecimal(BigDecimal exact) {
        double asDouble = exact.doubleValue();
        if (Double.isFinite(asDouble) && BigDecimal.valueOf(asDouble).compareTo(exact) == 0) {
            return asDouble;
        }
        // Keep a decimal marker for scale <= 0 (e.g. 9.007199254740993e15) so subsequent
        // Config/JSON round-trips do not drop it and fall back to a rounded double or long.
        return exact.scale() <= 0 ? exact.setScale(1) : exact;
    }

    private static boolean isDecimalText(String text) {
        return text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0;
    }

    public <T> T get(Option<T> option) {
        return getOptional(option).orElseGet(option::defaultValue);
    }

    /**
     * Transform to Config todo: This method should be removed after we remove Config
     *
     * @return Config
     * @deprecated Please use ReadonlyConfig directly
     */
    @Deprecated
    public Config toConfig() {
        return ConfigFactory.parseMap(ConfigMapPathUtils.quoteInvalidPathKeys(confData));
    }

    public Map<String, String> toMap() {
        if (confData.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<String, String> result = new LinkedHashMap<>();
        toMap(result);
        return result;
    }

    public void toMap(Map<String, String> result) {
        if (confData.isEmpty()) {
            return;
        }
        for (Map.Entry<String, Object> entry : confData.entrySet()) {
            result.put(entry.getKey(), convertToJsonString(entry.getValue()));
        }
    }

    public Map<String, Object> getSourceMap() {
        return confData;
    }

    public <T> Optional<T> getOptional(Option<T> option) {
        if (option == null) {
            throw new NullPointerException("Option not be null.");
        }
        Object value = getValue(option.key());
        if (value == null) {
            for (String fallbackKey : option.getFallbackKeys()) {
                value = getValue(fallbackKey);
                if (value != null) {
                    log.warn(
                            "Please use the new key '{}' instead of the deprecated key '{}'.",
                            option.key(),
                            fallbackKey);
                    break;
                }
            }
        }
        if (value == null) {
            return Optional.empty();
        }
        return Optional.of(convertValue(value, option));
    }

    private Object getValue(String key) {
        if (this.confData.containsKey(key)) {
            return this.confData.get(key);
        } else {
            String[] keys = key.split("\\.");
            Map<String, Object> data = this.confData;
            Object value = null;
            for (int i = 0; i < keys.length; i++) {
                value = data.get(keys[i]);
                if (i < keys.length - 1) {
                    if (!(value instanceof Map)) {
                        return null;
                    } else {
                        data = (Map<String, Object>) value;
                    }
                }
            }
            return value;
        }
    }

    @Override
    public int hashCode() {
        int hash = 0;
        for (String s : this.confData.keySet()) {
            hash ^= s.hashCode();
        }
        return hash;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ReadonlyConfig)) {
            return false;
        }
        Map<String, Object> otherConf = ((ReadonlyConfig) obj).confData;
        return this.confData.equals(otherConf);
    }

    @Override
    public String toString() {
        return convertToJsonString(this.confData);
    }
}
