/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.imap.storage.file.disruptor;

import org.apache.seatunnel.engine.imap.storage.api.exception.IMapStorageException;
import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.config.FileConfiguration;
import org.apache.seatunnel.engine.imap.storage.file.future.RequestFuture;
import org.apache.seatunnel.engine.imap.storage.file.future.RequestFutureCache;
import org.apache.seatunnel.engine.serializer.api.Serializer;

import org.apache.hadoop.fs.FileSystem;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.EventTranslatorThreeArg;
import com.lmax.disruptor.ExceptionHandler;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.WorkHandler;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import lombok.extern.slf4j.Slf4j;

import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

@Slf4j
public class WALDisruptor implements Closeable {

    private volatile Disruptor<FileWALEvent> disruptor;

    private static final int DEFAULT_RING_BUFFER_SIZE = 1024;

    private static final int DEFAULT_CLOSE_WAIT_TIME_SECONDS = 5;

    private boolean isClosed = false;

    private static final EventTranslatorThreeArg<FileWALEvent, IMapFileData, WALEventType, Long>
            TRANSLATOR =
                    (event, sequence, data, walEventStatus, requestId) -> {
                        event.setData(data);
                        event.setType(walEventStatus);
                        event.setRequestId(requestId);
                    };

    public WALDisruptor(
            FileSystem fs,
            FileConfiguration fileConfiguration,
            String parentPath,
            Serializer serializer) {
        this(new WALWorkHandler(fs, fileConfiguration, parentPath, serializer));
    }

    WALDisruptor(WorkHandler<FileWALEvent> workHandler) {
        // Hazelcast calls the map store from several partition threads at once, so events are
        // published concurrently and a single-producer ring buffer would lose some of them.
        ThreadFactory threadFactory = DaemonThreadFactory.INSTANCE;
        this.disruptor =
                new Disruptor<>(
                        FileWALEvent.FACTORY,
                        DEFAULT_RING_BUFFER_SIZE,
                        threadFactory,
                        ProducerType.MULTI,
                        new BlockingWaitStrategy());

        // Replace LMAX Disruptor's default FatalExceptionHandler so a single storage exception
        // never terminates the sole consumer thread and permanently stalls the ring buffer.
        disruptor.setDefaultExceptionHandler(new WALExceptionHandler());
        disruptor.handleEventsWithWorkerPool(workHandler);

        disruptor.start();
    }

    public boolean tryPublish(IMapFileData message, WALEventType status, Long requestId) {
        if (isClosed()) {
            return false;
        }
        disruptor.getRingBuffer().publishEvent(TRANSLATOR, message, status, requestId);
        return true;
    }

    public boolean tryAppendPublish(IMapFileData message, long requestId) {
        return this.tryPublish(message, WALEventType.APPEND, requestId);
    }

    public boolean isClosed() {
        return isClosed;
    }

    @Override
    public void close() throws IOException {
        // we can wait for 5 seconds, so that backlog can be committed
        try {
            tryPublish(null, WALEventType.CLOSED, 0L);
            isClosed = true;
            disruptor.shutdown(DEFAULT_CLOSE_WAIT_TIME_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            log.error("WALDisruptor close timeout error", e);
            throw new IMapStorageException("WALDisruptor close timeout error", e);
        }
    }

    private static final class WALExceptionHandler implements ExceptionHandler<FileWALEvent> {

        @Override
        public void handleEventException(Throwable ex, long sequence, FileWALEvent event) {
            long requestId = event != null ? event.getRequestId() : -1L;
            log.error(
                    "Uncaught exception in WALDisruptor while processing sequence={}, requestId={}",
                    sequence,
                    requestId,
                    ex);
            if (event != null && event.getType() == WALEventType.APPEND) {
                RequestFuture future = RequestFutureCache.get(requestId);
                if (future != null) {
                    try {
                        future.done(false);
                    } catch (RuntimeException ignored) {
                        // Keep the consumer thread alive even if the caller already timed out.
                    }
                }
            }
            if (ex instanceof Error) {
                throw (Error) ex;
            }
        }

        @Override
        public void handleOnStartException(Throwable ex) {
            log.error("Exception during WALDisruptor start", ex);
        }

        @Override
        public void handleOnShutdownException(Throwable ex) {
            log.error("Exception during WALDisruptor shutdown", ex);
        }
    }
}
