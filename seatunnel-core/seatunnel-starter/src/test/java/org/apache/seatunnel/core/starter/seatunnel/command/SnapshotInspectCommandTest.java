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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.core.starter.seatunnel.args.SnapshotInspectCommandArgs;
import org.apache.seatunnel.engine.cluster.metadata.MetadataCodec;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.beust.jcommander.ParameterException;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotInspectCommandTest {

    @TempDir Path tempDir;

    @Test
    void writesTheDumpOfAControllerSnapshot() throws Exception {
        Path snapshot = tempDir.resolve("snapshot");
        Files.write(snapshot, MetadataCodec.encodeSnapshot(MetadataSnapshot.empty()));
        Path output = tempDir.resolve("snapshot.txt");

        SnapshotInspectCommandArgs args = new SnapshotInspectCommandArgs();
        args.setParameters(Collections.singletonList("inspect"));
        args.setSnapshotFile(snapshot.toString());
        args.setOutputPath(output.toString());
        new SnapshotInspectCommand(args).execute();

        String dump = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
        assertTrue(dump.contains("feature level"));
        assertTrue(dump.contains("jobs: 0"));
        assertEquals(dump, new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
    }

    @Test
    void rejectsAFileThatIsNotASnapshot() throws Exception {
        Path notASnapshot = tempDir.resolve("random.bin");
        Files.write(notASnapshot, new byte[] {1, 2, 3});

        SnapshotInspectCommandArgs args = new SnapshotInspectCommandArgs();
        args.setSnapshotFile(notASnapshot.toString());

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new SnapshotInspectCommand(args).execute());
        assertTrue(error.getMessage().contains("is not a metadata snapshot"));
    }

    @Test
    void reportsAMissingSnapshotFile() {
        SnapshotInspectCommandArgs args = new SnapshotInspectCommandArgs();
        args.setSnapshotFile(tempDir.resolve("absent").toString());

        CommandExecuteException error =
                assertThrows(
                        CommandExecuteException.class,
                        () -> new SnapshotInspectCommand(args).execute());
        assertTrue(error.getMessage().contains("Failed to read metadata snapshot"));
    }

    @Test
    void acceptsTheSnapshotInspectOperation() {
        SnapshotInspectCommandArgs bothWords = new SnapshotInspectCommandArgs();
        bothWords.setParameters(Arrays.asList("snapshot", "inspect"));
        bothWords.setSnapshotFile("/tmp/snapshot");
        bothWords.validateCommandOptions();
        assertEquals("inspect", bothWords.getOperation());

        SnapshotInspectCommandArgs oneWord = new SnapshotInspectCommandArgs();
        oneWord.setParameters(Collections.singletonList("inspect"));
        oneWord.setSnapshotFile("/tmp/snapshot");
        oneWord.validateCommandOptions();
        assertEquals("inspect", oneWord.getOperation());

        SnapshotInspectCommandArgs noWords = new SnapshotInspectCommandArgs();
        noWords.setSnapshotFile("/tmp/snapshot");
        noWords.validateCommandOptions();
        assertEquals("inspect", noWords.getOperation());
    }

    @Test
    void rejectsOtherOperationsAndAMissingFile() {
        SnapshotInspectCommandArgs otherOperation = new SnapshotInspectCommandArgs();
        otherOperation.setParameters(Collections.singletonList("format"));
        otherOperation.setSnapshotFile("/tmp/snapshot");
        assertThrows(ParameterException.class, otherOperation::validateCommandOptions);

        SnapshotInspectCommandArgs missingFile = new SnapshotInspectCommandArgs();
        missingFile.setParameters(Collections.singletonList("inspect"));
        assertThrows(ParameterException.class, missingFile::validateCommandOptions);
    }
}
