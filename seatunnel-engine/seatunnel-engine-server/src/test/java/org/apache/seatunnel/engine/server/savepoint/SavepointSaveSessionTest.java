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

package org.apache.seatunnel.engine.server.savepoint;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointMeta;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointRequest;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.savepoint.SavepointWriter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;

/** Publication semantics of one savepoint attempt. */
class SavepointSaveSessionTest {

    @Test
    void commitFailureBeforePublicationMustAbortTheAttempt() throws Exception {
        SavepointStorage storage = Mockito.mock(SavepointStorage.class);
        SavepointWriter writer = Mockito.mock(SavepointWriter.class);
        Mockito.when(writer.isPublished()).thenReturn(false);
        Mockito.doThrow(new CheckpointStorageException("publication failed"))
                .when(writer)
                .commitSavepoint(Mockito.any(SavepointMeta.class));
        SavepointSaveSession session = newSession(storage, writer);

        Assertions.assertThrows(CheckpointStorageException.class, session::commit);
        Assertions.assertFalse(session.isPublished());

        session.abort();
        Mockito.verify(writer).abortSavepoint();
    }

    @Test
    void commitFailureAfterPublicationMustPreserveTheBundle() throws Exception {
        SavepointStorage storage = Mockito.mock(SavepointStorage.class);
        SavepointWriter writer = Mockito.mock(SavepointWriter.class);
        Mockito.when(writer.isPublished()).thenReturn(true);
        Mockito.doThrow(new CheckpointStorageException("staging cleanup failed"))
                .when(writer)
                .commitSavepoint(Mockito.any(SavepointMeta.class));
        SavepointSaveSession session = newSession(storage, writer);

        Assertions.assertThrows(CheckpointStorageException.class, session::commit);
        Assertions.assertTrue(
                session.isPublished(), "a published bundle must survive a failing commit call");

        session.abort();
        Mockito.verify(writer, Mockito.never()).abortSavepoint();
    }

    @Test
    void successfulCommitIsPublishedAndNotAborted() throws Exception {
        SavepointStorage storage = Mockito.mock(SavepointStorage.class);
        SavepointWriter writer = Mockito.mock(SavepointWriter.class);
        Mockito.when(writer.isPublished()).thenReturn(true);
        SavepointSaveSession session = newSession(storage, writer);

        session.commit();

        Assertions.assertTrue(session.isPublished());
        session.abort();
        Mockito.verify(writer, Mockito.never()).abortSavepoint();
    }

    private SavepointSaveSession newSession(SavepointStorage storage, SavepointWriter writer)
            throws CheckpointStorageException {
        Mockito.when(storage.beginSavepoint(Mockito.any(SavepointRequest.class)))
                .thenReturn(writer);
        return new SavepointSaveSession(storage, 42L, Collections.singleton(1));
    }
}
