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

package org.apache.seatunnel.connectors.seatunnel.slack.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.slack.exception.SlackConnectorException;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

final class SlackSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {

    static SlackConnectorException failure(String message) {
        return new SlackConnectorException(
                CommonErrorCodeDeprecated.READER_OPERATION_FAILED, message);
    }

    private final SlackSourceConfig config;
    private final SingleSplitReaderContext context;
    private volatile boolean closed;
    private SlackSourceClient client;

    SlackSourceReader(SlackSourceConfig config, SingleSplitReaderContext context) {
        this.config = config;
        this.context = context;
    }

    /** Create HTTP resources on the worker, not inside serialized configuration or split state. */
    @Override
    public synchronized void open() {
        if (closed || client != null) {
            throw failure("Reader closed or already opened");
        }
        client = new SlackSourceClient(config);
    }

    /** Read a complete bounded snapshot. Recovery replays the snapshot from page 0. */
    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        Set<String> visitedCursors = new HashSet<>();
        String cursor = null;
        for (int page = 0; ; page++) {
            checkOpen();
            if (page >= config.maxPages) {
                throw failure("Slack query exceeds max_pages");
            }
            SlackPage result = client.page(cursor);
            if (result.nextCursor != null && !visitedCursors.add(result.nextCursor)) {
                throw failure("Slack returned a repeated pagination cursor");
            }
            for (SeaTunnelRow row : result.rows) {
                checkOpen();
                output.collect(row);
            }
            cursor = result.nextCursor;
            if (cursor == null) {
                break;
            }
        }
        checkOpen();
        context.signalNoMoreElement();
    }

    private void checkOpen() {
        if (closed || Thread.currentThread().isInterrupted() || client == null) {
            throw failure("Slack reader is not open or was cancelled");
        }
    }

    /** Abort in-flight requests, wake retry waits, and release all worker-local resources. */
    @Override
    public synchronized void close() throws IOException {
        closed = true;
        if (client != null) {
            client.close();
        }
    }
}
