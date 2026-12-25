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

package org.apache.seatunnel.connectors.cdc.base.source.offset;

import org.apache.kafka.connect.errors.ConnectException;

import lombok.Getter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A structure describes a fine-grained offset in a change event including change log position.
 *
 * <p>This structure can also be used to deal the change event in transaction, a transaction may
 * contain multiple change events, and each change event may contain multiple rows. When restart
 * from a specific {@link Offset}, we need to skip the processed change events and the processed
 * rows.
 */
public abstract class Offset implements Comparable<Offset>, Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * Prefix of the per-table event counts Debezium stores when transaction metadata is enabled.
     */
    private static final String TRANSACTION_TABLE_COUNT_PREFIX =
            "transaction_data_collection_order_";

    @Getter protected Map<String, String> offset;

    /**
     * Returns the offset in the form Debezium's offset loaders expect. All values are saved as
     * strings, but Debezium casts the per-table event counts of a transaction to {@link Long}.
     *
     * @return a copy of the offset with the per-table event counts as {@link Long}
     */
    public Map<String, Object> toDebeziumOffset() {
        Map<String, Object> debeziumOffset = new HashMap<>(offset);
        debeziumOffset.replaceAll(
                (key, value) ->
                        value != null && key.startsWith(TRANSACTION_TABLE_COUNT_PREFIX)
                                ? (Object) longOffsetValue(offset, key)
                                : value);
        return debeziumOffset;
    }

    protected long longOffsetValue(Map<String, ?> values, String key) {
        Object obj = values.get(key);
        if (obj == null) {
            return 0L;
        }
        if (obj instanceof Number) {
            return ((Number) obj).longValue();
        }
        try {
            return Long.parseLong(obj.toString());
        } catch (NumberFormatException e) {
            throw new ConnectException(
                    "Source offset '"
                            + key
                            + "' parameter value "
                            + obj
                            + " could not be converted to a long");
        }
    }

    public boolean isAtOrBefore(Offset that) {
        return this.compareTo(that) <= 0;
    }

    public boolean isBefore(Offset that) {
        return this.compareTo(that) < 0;
    }

    public boolean isAtOrAfter(Offset that) {
        return this.compareTo(that) >= 0;
    }

    public boolean isAfter(Offset that) {
        return this.compareTo(that) > 0;
    }

    /**
     * Check if this offset represents a "never stop" sentinel value. Subclasses should override
     * this method if they use a special sentinel value for unbounded reads.
     *
     * @return true if this is a never-stop sentinel value, false otherwise
     */
    public boolean isNeverStop() {
        return false;
    }

    @Override
    public String toString() {
        return offset.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Offset)) {
            return false;
        }
        Offset that = (Offset) o;
        return offset.equals(that.offset);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(offset);
    }
}
