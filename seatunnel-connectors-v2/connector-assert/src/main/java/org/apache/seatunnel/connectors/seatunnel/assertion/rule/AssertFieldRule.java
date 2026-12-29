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

package org.apache.seatunnel.connectors.seatunnel.assertion.rule;

import org.apache.seatunnel.api.table.type.SeaTunnelDataType;

import lombok.Data;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;

@Data
public class AssertFieldRule implements Serializable {
    private String fieldName;
    private SeaTunnelDataType<?> fieldType;
    private List<AssertRule> fieldRules;

    @Data
    public static class AssertRule implements Serializable {
        private AssertRuleType ruleType;
        private Double ruleValue;
        private BigDecimal exactRuleValue;
        private Object equalTo;

        public BigDecimal getExactRuleValue() {
            if (exactRuleValue != null) {
                return exactRuleValue;
            }
            if (ruleValue != null) {
                return BigDecimal.valueOf(ruleValue);
            }
            return null;
        }

        public void setExactRuleValue(BigDecimal exactRuleValue) {
            this.exactRuleValue = exactRuleValue;
            this.ruleValue = exactRuleValue == null ? null : exactRuleValue.doubleValue();
        }
    }

    public static BigDecimal toBigDecimal(Object rawValue) {
        if (rawValue instanceof BigDecimal) {
            return (BigDecimal) rawValue;
        }
        if (rawValue instanceof BigInteger) {
            return new BigDecimal((BigInteger) rawValue);
        }
        if (rawValue instanceof Long
                || rawValue instanceof Integer
                || rawValue instanceof Short
                || rawValue instanceof Byte) {
            return BigDecimal.valueOf(((Number) rawValue).longValue());
        }
        if (rawValue instanceof Double || rawValue instanceof Float) {
            return BigDecimal.valueOf(((Number) rawValue).doubleValue());
        }
        if (rawValue instanceof String) {
            return new BigDecimal(((String) rawValue).trim());
        }
        throw new IllegalArgumentException(
                String.format("Unsupported numeric value type: %s", rawValue.getClass()));
    }

    /**
     * Here is all supported value assert rule type, An exception will be thrown if a field value
     * break the rule
     */
    public enum AssertRuleType {
        /** value can be null */
        NULL,
        /** value can't be null */
        NOT_NULL,
        /** minimum value of the data */
        MIN,
        /** maximum value of the data */
        MAX,
        /** minimum string length of a string data */
        MIN_LENGTH,
        /** maximum string length of a string data */
        MAX_LENGTH,
        /** maximum number of rows */
        MAX_ROW,
        /** minimum number of rows */
        MIN_ROW
    }
}
