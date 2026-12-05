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

package org.apache.seatunnel.engine.hazelcast.compat;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.engine.protocol.MetricSample;

import com.hazelcast.cluster.Member;
import com.hazelcast.internal.metrics.MetricConsumer;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.internal.util.MapUtil;

import java.util.Map;
import java.util.function.UnaryOperator;

/** Reads the compressed member metrics format used in 3.1.0 replies and stored job snapshots. */
public class V31MetricSamples {
    /** Also used by the legacy static JobMetricsUtil methods inherited by existing callers. */
    protected V31MetricSamples() {}

    public static void read(byte[] blob, MetricSample.Receiver receiver) {
        MetricsCompressor.extractMetrics(blob, new Decoder(receiver));
    }

    public static String getTaskGroupLocationFromMetricsDescriptor(MetricDescriptor descriptor) {
        return descriptor.tagValue(MetricTags.TASK_GROUP_LOCATION);
    }

    public static UnaryOperator<MetricDescriptor> addMemberPrefixFn(Member member) {
        String uuid = member.getUuid().toString();
        String address = member.getAddress().toString();
        return d -> d.copy().withTag(MetricTags.MEMBER, uuid).withTag(MetricTags.ADDRESS, address);
    }

    /** One descriptor view per incoming blob, including when the source reuses its descriptor. */
    private static final class Decoder implements MetricConsumer, MetricSample {
        private final MetricSample.Receiver receiver;
        private MetricDescriptor current;

        Decoder(MetricSample.Receiver receiver) {
            this.receiver = receiver;
        }

        @Override
        public void consumeLong(MetricDescriptor descriptor, long value) {
            current = descriptor;
            receiver.consumeLong(this, value);
        }

        @Override
        public void consumeDouble(MetricDescriptor descriptor, double value) {
            current = descriptor;
            receiver.consumeDouble(this, value);
        }

        @Override
        public String name() {
            return current.metric();
        }

        @Override
        public String tag(String key) {
            return current.tagValue(key);
        }

        @Override
        public Map<String, String> tags() {
            Map<String, String> tags = MapUtil.createHashMap(current.tagCount());
            for (int i = 0; i < current.tagCount(); i++) {
                tags.put(current.tag(i), current.tagValue(i));
            }
            if (current.discriminator() != null || current.discriminatorValue() != null) {
                tags.put(current.discriminator(), current.discriminatorValue());
            }
            return tags;
        }
    }
}
