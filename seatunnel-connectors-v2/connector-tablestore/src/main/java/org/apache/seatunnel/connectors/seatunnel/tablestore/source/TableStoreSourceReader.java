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

package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.tablestore.config.TableStoreConfig;

import com.alicloud.openservices.tablestore.TunnelClient;
import com.alicloud.openservices.tablestore.model.tunnel.CreateTunnelRequest;
import com.alicloud.openservices.tablestore.model.tunnel.DeleteTunnelRequest;
import com.alicloud.openservices.tablestore.model.tunnel.DescribeTunnelRequest;
import com.alicloud.openservices.tablestore.model.tunnel.TunnelInfo;
import com.alicloud.openservices.tablestore.model.tunnel.TunnelStage;
import com.alicloud.openservices.tablestore.model.tunnel.TunnelType;
import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorker;
import com.alicloud.openservices.tablestore.tunnel.worker.TunnelWorkerConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

@Slf4j
public class TableStoreSourceReader implements SourceReader<SeaTunnelRow, TableStoreSourceSplit> {

    protected SourceReader.Context context;
    protected TableStoreConfig tableStoreConfig;
    protected SeaTunnelRowType seaTunnelRowType;
    private final ConcurrentLinkedDeque<TableStoreSourceSplit> pendingSplits =
            new ConcurrentLinkedDeque<>();
    private final List<ActiveTunnel> activeTunnels = new ArrayList<>();
    private volatile boolean noMoreSplit;
    private TunnelClient tunnelClient;

    public TableStoreSourceReader(
            SourceReader.Context context,
            TableStoreConfig options,
            SeaTunnelRowType seaTunnelRowType) {

        this.context = context;
        this.tableStoreConfig = options;
        this.seaTunnelRowType = seaTunnelRowType;
    }

    @Override
    public void open() throws Exception {
        tunnelClient =
                new TunnelClient(
                        tableStoreConfig.getEndpoint(),
                        tableStoreConfig.getAccessKeyId(),
                        tableStoreConfig.getAccessKeySecret(),
                        tableStoreConfig.getInstanceName());
    }

    @Override
    public void close() throws IOException {
        activeTunnels.forEach(ActiveTunnel::close);
        activeTunnels.clear();
        if (tunnelClient != null) {
            tunnelClient.shutdown();
        }
    }

    /** A tunnel worker connects asynchronously. Keep its split until the full read completes. */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        for (ActiveTunnel tunnel : activeTunnels) {
            tunnel.processor.checkError();
        }
        TableStoreSourceSplit split = pendingSplits.peek();
        if (split != null) {
            startTunnel(split, output);
            return;
        }

        if (context.getBoundedness() == Boundedness.BOUNDED) {
            closeFinishedTunnels(output);
            if (noMoreSplit && pendingSplits.isEmpty() && activeTunnels.isEmpty()) {
                context.signalNoMoreElement();
                return;
            }
        }
        // Avoid polling the service in a tight loop. Worker callbacks need the checkpoint lock.
        Thread.sleep(1000L);
    }

    private void closeFinishedTunnels(Collector<SeaTunnelRow> output) {
        Iterator<ActiveTunnel> tunnels = activeTunnels.iterator();
        while (tunnels.hasNext()) {
            ActiveTunnel tunnel = tunnels.next();
            // A BaseData tunnel enters ProcessStream after the last channel checkpoints.
            if (describeTunnel(tunnel.split).getStage() == TunnelStage.ProcessStream) {
                tunnel.close();
                tunnel.processor.checkError();
                synchronized (output.getCheckpointLock()) {
                    tunnels.remove();
                }
            }
        }
    }

    private void startTunnel(TableStoreSourceSplit split, Collector<SeaTunnelRow> output)
            throws Exception {
        String tunnelId = getTunel(split);
        TableStoreProcessor processor =
                new TableStoreProcessor(split.getTableName(), split.getPrimaryKey(), output);
        TunnelWorkerConfig workerConfig = new TunnelWorkerConfig(processor);
        TunnelWorker worker = new TunnelWorker(tunnelId, tunnelClient, workerConfig);
        TableStoreSourceSplit activeSplit =
                new TableStoreSourceSplit(
                        split.getSplitId(), split.getTableName(), split.getPrimaryKey(), tunnelId);
        ActiveTunnel tunnel = new ActiveTunnel(activeSplit, processor, workerConfig, worker);
        // The first callback may run before connectAndWorking returns. Publish its tunnel ID first.
        synchronized (output.getCheckpointLock()) {
            activeTunnels.add(tunnel);
            pendingSplits.remove();
        }
        try {
            worker.connectAndWorking();
        } catch (Exception e) {
            synchronized (output.getCheckpointLock()) {
                activeTunnels.remove(tunnel);
                pendingSplits.addFirst(activeSplit);
            }
            tunnel.close();
            throw e;
        }
    }

    private TunnelInfo describeTunnel(TableStoreSourceSplit split) {
        String table = split.getTableName();
        TunnelInfo info =
                tunnelClient
                        .describeTunnel(new DescribeTunnelRequest(table, tunnelName(split)))
                        .getTunnelInfo();
        if (!split.getTunnelId().equals(info.getTunnelId()) || info.isExpired()) {
            throw new IllegalStateException(
                    "Tablestore tunnel "
                            + split.getTunnelId()
                            + " for table "
                            + table
                            + " expired or changed");
        }
        return info;
    }

    public String getTunel(TableStoreSourceSplit split) {
        // Reconnect to the checkpointed tunnel so its channel positions survive reassignment.
        if (split.getTunnelId() != null) {
            return describeTunnel(split).getTunnelId();
        }
        deleteTunel(split);
        TunnelType type =
                context.getBoundedness() == Boundedness.BOUNDED
                        ? TunnelType.BaseData
                        : TunnelType.BaseAndStream;
        return tunnelClient
                .createTunnel(
                        new CreateTunnelRequest(split.getTableName(), tunnelName(split), type))
                .getTunnelId();
    }

    private static String tunnelName(TableStoreSourceSplit split) {
        return split.getTableName() + "_migration2aws_tunnel4" + split.getSplitId();
    }

    public void deleteTunel(TableStoreSourceSplit split) {
        String tunnelName = tunnelName(split);
        try {
            tunnelClient.deleteTunnel(new DeleteTunnelRequest(split.getTableName(), tunnelName));
        } catch (Exception be) {
            log.warn("Could not delete previous Tablestore tunnel {}", tunnelName, be);
        }
    }

    @Override
    public List<TableStoreSourceSplit> snapshotState(long checkpointId) throws Exception {
        List<TableStoreSourceSplit> splits = new ArrayList<>();
        for (ActiveTunnel tunnel : activeTunnels) {
            splits.add(tunnel.split);
        }
        splits.addAll(pendingSplits);
        return splits;
    }

    @Override
    public void addSplits(List<TableStoreSourceSplit> splits) {
        this.pendingSplits.addAll(splits);
    }

    @Override
    public void handleNoMoreSplits() {
        log.info("Reader [{}] received noMoreSplit event.", context.getIndexOfSubtask());
        noMoreSplit = true;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {}

    @RequiredArgsConstructor
    private static class ActiveTunnel {
        private final TableStoreSourceSplit split;
        private final TableStoreProcessor processor;
        private final TunnelWorkerConfig config;
        private final TunnelWorker worker;

        private void close() {
            try {
                worker.shutdown();
            } finally {
                config.shutdown();
            }
        }
    }
}
