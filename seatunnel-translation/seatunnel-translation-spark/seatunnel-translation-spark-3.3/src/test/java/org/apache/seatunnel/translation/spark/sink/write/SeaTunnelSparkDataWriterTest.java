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

package org.apache.seatunnel.translation.spark.sink.write;

import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Optional;

class SeaTunnelSparkDataWriterTest {
    @Test
    void completionPrecedesPrepareAndExternalCommit() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> delegate = Mockito.mock(SinkWriter.class);
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        SinkWriter.Context context = Mockito.mock(SinkWriter.Context.class);
        Mockito.when(context.getEventListener()).thenReturn(event -> {});
        Mockito.when(delegate.prepareCommit(1L)).thenReturn(Optional.of("commit"));
        SeaTunnelSparkDataWriter<String, String> writer =
                new SeaTunnelSparkDataWriter<>(delegate, committer, null, 1L, context);
        writer.commit();
        org.mockito.InOrder order = Mockito.inOrder(delegate, committer);
        order.verify(delegate).finish();
        order.verify(delegate).prepareCommit(1L);
        order.verify(delegate).snapshotState(1L);
        order.verify(committer).commit(Mockito.anyList());
        order.verify(delegate).close();
    }

    @Test
    void incompleteInputPreventsCommitAndAbortDoesNotFinish() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> delegate = Mockito.mock(SinkWriter.class);
        SinkCommitter<String> committer = Mockito.mock(SinkCommitter.class);
        IOException failure = new IOException("incomplete input");
        Mockito.doThrow(failure).when(delegate).finish();
        SinkWriter.Context context = Mockito.mock(SinkWriter.Context.class);
        Mockito.when(context.getEventListener()).thenReturn(event -> {});
        SeaTunnelSparkDataWriter<String, String> writer =
                new SeaTunnelSparkDataWriter<>(delegate, committer, null, 1L, context);
        Assertions.assertSame(failure, Assertions.assertThrows(IOException.class, writer::commit));
        Mockito.verify(delegate, Mockito.never()).prepareCommit(Mockito.anyLong());
        Mockito.verifyNoInteractions(committer);
        Mockito.clearInvocations(delegate);
        writer.abort();
        Mockito.verify(delegate, Mockito.never()).finish();
        Mockito.verify(delegate).abortPrepare();
        Mockito.verify(committer).abort(Mockito.anyList());
        Mockito.verify(delegate).close();
    }

    @Test
    void abortFailurePreservesCauseAndStillClosesWriter() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> delegate = Mockito.mock(SinkWriter.class);
        RuntimeException abortFailure = new RuntimeException("abort failed");
        IOException closeFailure = new IOException("close failed");
        Mockito.doThrow(abortFailure).when(delegate).abortPrepare();
        Mockito.doThrow(closeFailure).when(delegate).close();
        SeaTunnelSparkDataWriter<String, String> writer =
                new SeaTunnelSparkDataWriter<>(
                        delegate, null, null, 1L, Mockito.mock(SinkWriter.Context.class));
        Assertions.assertSame(
                abortFailure, Assertions.assertThrows(RuntimeException.class, writer::abort));
        Assertions.assertArrayEquals(new Throwable[] {closeFailure}, abortFailure.getSuppressed());
        Mockito.verify(delegate).close();
        Mockito.verify(delegate, Mockito.never()).finish();
    }

    @Test
    void cleanupClosesSharedResourcesEvenIfWriterCloseFails() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> delegate = Mockito.mock(SinkWriter.class);
        IOException failure = new IOException("close failed");
        Mockito.doThrow(failure).when(delegate).close();
        org.apache.seatunnel.api.sink.MultiTableResourceManager manager =
                Mockito.mock(org.apache.seatunnel.api.sink.MultiTableResourceManager.class);
        SeaTunnelSparkDataWriter<String, String> writer =
                new SeaTunnelSparkDataWriter<>(
                        delegate, null, null, 1L, Mockito.mock(SinkWriter.Context.class));
        writer.resourceManager = manager;
        Assertions.assertSame(failure, Assertions.assertThrows(IOException.class, writer::abort));
        Mockito.verify(manager).close();
        writer.abort();
        Mockito.verify(delegate, Mockito.times(1)).close();
        Mockito.verify(manager, Mockito.times(1)).close();
    }
}
