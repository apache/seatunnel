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

package org.apache.seatunnel.engine.protocol;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.Metric;
import org.apache.seatunnel.api.common.metrics.ThreadSafeCounter;
import org.apache.seatunnel.api.common.metrics.ThreadSafeQPSMeter;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ProtocolException;
import java.util.HashMap;
import java.util.Map;

/**
 * Captures counter values and meter counts and rates without serializing plugin implementations.
 */
public final class WorkerMetricsProtocol {
    private static final int COUNTER = 1;
    private static final int QPS_METER = 2;
    private static final int SAMPLED_METER = 3;

    private WorkerMetricsProtocol() {}

    public static void write(DataOutputStream out, SeaTunnelMetricsContext context)
            throws IOException {
        out.writeBoolean(context != null);
        if (context == null) {
            return;
        }
        Map<String, Metric> snapshot = new HashMap<>(context.registeredMetrics());
        out.writeInt(snapshot.size());
        for (Map.Entry<String, Metric> entry : snapshot.entrySet()) {
            Metric metric = entry.getValue();
            out.writeUTF(entry.getKey());
            out.writeUTF(metric.name());
            out.writeUTF(metric.unit().name());
            if (metric instanceof Counter) {
                out.writeByte(COUNTER);
                out.writeLong(((Counter) metric).getCount());
            } else if (metric instanceof Meter) {
                Meter meter = (Meter) metric;
                if (meter.getClass() == ThreadSafeQPSMeter.class
                        && !((ThreadSafeQPSMeter) meter).hasSampledRate()) {
                    out.writeByte(QPS_METER);
                    out.writeLong(meter.getCount());
                    out.writeLong(((ThreadSafeQPSMeter) meter).getStartTimeMillis());
                } else {
                    out.writeByte(SAMPLED_METER);
                    out.writeLong(meter.getCount());
                    out.writeLong(System.currentTimeMillis());
                    out.writeDouble(meter.getRate());
                }
            } else {
                throw new ProtocolException("Unsupported metric " + metric.getClass().getName());
            }
        }
    }

    public static SeaTunnelMetricsContext read(DataInputStream in) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        SeaTunnelMetricsContext context = new SeaTunnelMetricsContext();
        // The three UTF lengths precede the kind byte and metric value.
        int entries = WorkerCommandProtocol.readCount(in, 3 * Short.BYTES + 1 + Long.BYTES);
        for (int i = 0; i < entries; i++) {
            String key = in.readUTF();
            String name = in.readUTF();
            Unit unit = Unit.valueOf(in.readUTF());
            int type = in.readUnsignedByte();
            long value = in.readLong();
            if (type == COUNTER) {
                context.counter(key, new ThreadSafeCounter(name, unit, value));
            } else if (type == QPS_METER) {
                context.meter(key, new ThreadSafeQPSMeter(name, unit, value, in.readLong(), null));
            } else if (type == SAMPLED_METER) {
                long sampledAt = in.readLong();
                double rate = in.readDouble();
                // Older binaries ignore sampledRate but can still approximate the custom rate
                // from the event count and time origin stored in the 3.1 meter layout.
                long duration = rate > 0 ? (long) (value * 1000.0 / rate) : 0L;
                context.meter(
                        key, new ThreadSafeQPSMeter(name, unit, value, sampledAt - duration, rate));
            } else {
                throw new ProtocolException("Unknown reported metric type " + type);
            }
        }
        return context;
    }
}
