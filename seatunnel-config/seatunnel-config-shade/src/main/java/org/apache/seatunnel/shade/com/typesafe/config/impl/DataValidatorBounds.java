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

package org.apache.seatunnel.shade.com.typesafe.config.impl;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.function.UnaryOperator;

/** Preserve lossy RANGE literals before rendering or unwrapping discards their original text. */
final class DataValidatorBounds {
    private DataValidatorBounds() {}

    static SimpleConfigObject preserveInRoot(SimpleConfigObject root) {
        if (root.containsKey("transform")) {
            return preserveInJob(root);
        }
        // Standalone field_rules fragments may omit the plugin wrapper.
        return root.containsKey("plugin_name") ? preserveInPlugin(root) : preserveRules(root);
    }

    static SimpleConfigObject preserveInJob(SimpleConfigObject root) {
        // HOCON plugin blocks and JSON transform entries both expose plugin_name here.
        return mapObjects(root, "transform", DataValidatorBounds::preserveInPlugin);
    }

    private static SimpleConfigObject preserveInPlugin(SimpleConfigObject plugin) {
        return matches(plugin.get("plugin_name"), "DataValidator") ? preserveRules(plugin) : plugin;
    }

    private static SimpleConfigObject preserveRules(SimpleConfigObject plugin) {
        return mapObjects(
                preserveFields(plugin), "table_transform", DataValidatorBounds::preserveFields);
    }

    private static SimpleConfigObject preserveFields(SimpleConfigObject config) {
        return mapObjects(
                config,
                "field_rules",
                field ->
                        field.get("rules") instanceof SimpleConfigList
                                ? mapObjects(field, "rules", DataValidatorBounds::preserveRule)
                                : preserveRule(field));
    }

    private static SimpleConfigObject preserveRule(SimpleConfigObject rule) {
        if (!matches(rule.get("rule_type"), "RANGE")) {
            return rule;
        }
        return preserveBound(preserveBound(rule, "min_value"), "max_value");
    }

    private static boolean matches(AbstractConfigValue value, String name) {
        return value instanceof ConfigString && name.equalsIgnoreCase(value.transformToString());
    }

    private static SimpleConfigObject preserveBound(SimpleConfigObject rule, String key) {
        AbstractConfigValue bound = rule.get(key);
        if (!(bound instanceof ConfigNumber)) {
            return rule;
        }
        String literal = bound.transformToString();
        String rendered = bound.unwrapped().toString();
        if (literal.equals(rendered) || sameNumber(literal, rendered)) {
            return rule;
        }
        return rule.withValue(key, new ConfigString.Quoted(bound.origin(), literal));
    }

    private static boolean sameNumber(String literal, String rendered) {
        try {
            return new BigDecimal(literal).compareTo(new BigDecimal(rendered)) == 0;
        } catch (NumberFormatException e) {
            // A decimal literal can overflow to infinity when parsed as a double.
            return false;
        }
    }

    // A substitution can share the same rules with another plugin. Copy only changed paths.
    private static SimpleConfigObject mapObjects(
            SimpleConfigObject parent, String key, UnaryOperator<SimpleConfigObject> update) {
        AbstractConfigValue value = parent.get(key);
        if (!(value instanceof SimpleConfigList)) {
            return parent;
        }
        SimpleConfigList entries = (SimpleConfigList) value;
        AbstractConfigValue[] changed = null;
        for (int i = 0; i < entries.size(); i++) {
            AbstractConfigValue entry = entries.get(i);
            if (!(entry instanceof SimpleConfigObject)) {
                continue;
            }
            SimpleConfigObject result = update.apply((SimpleConfigObject) entry);
            if (result != entry) {
                if (changed == null) {
                    changed = entries.toArray(new AbstractConfigValue[0]);
                }
                changed[i] = result;
            }
        }
        return changed == null
                ? parent
                : parent.withValue(
                        key, new SimpleConfigList(entries.origin(), Arrays.asList(changed)));
    }
}
