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

package org.apache.seatunnel.engine.e2e.restorefailure;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Writer of {@link RestoreFailingSink}.
 *
 * <p>It counts the rows it consumed and exposes that counter as its checkpoint state, so the
 * savepoint taken by the test really carries sink state and the restore path has to call {@code
 * restoreWriter}. It also slows the stream down slightly, which keeps the job alive long enough for
 * a periodic checkpoint and the savepoint to complete.
 */
@Slf4j
public class RestoreFailingSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Long> {

    /** Bound on the writer's throughput so the streaming fixture stays alive for the savepoint. */
    private static final long ROW_INTERVAL_MILLIS = 1L;

    private final RestoreFailureProbe.Recorder recorder;

    private long rows;

    public RestoreFailingSinkWriter(RestoreFailureProbe.Recorder recorder, long restoredRows) {
        this.recorder = recorder;
        this.rows = restoredRows;
        log.warn("Restore-failing sink writer opened with {} restored rows", restoredRows);
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        rows++;
        recorder.recordRow();
        try {
            Thread.sleep(ROW_INTERVAL_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Restore-failing sink writer was interrupted", e);
        }
    }

    @Override
    public List<Long> snapshotState(long checkpointId) {
        return Collections.singletonList(rows);
    }

    @Override
    public void close() {}
}
