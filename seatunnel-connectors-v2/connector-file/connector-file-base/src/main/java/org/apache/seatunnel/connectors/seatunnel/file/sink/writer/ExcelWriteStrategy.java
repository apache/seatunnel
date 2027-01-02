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

package org.apache.seatunnel.connectors.seatunnel.file.sink.writer;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.util.ExcelGenerator;

import org.apache.hadoop.fs.FSDataOutputStream;

import lombok.NonNull;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

public class ExcelWriteStrategy extends AbstractWriteStrategy<ExcelGenerator> {
    private final LinkedHashMap<String, ExcelGenerator> beingWrittenWriter;

    public ExcelWriteStrategy(FileSinkConfig fileSinkConfig) {
        super(fileSinkConfig);
        this.beingWrittenWriter = new LinkedHashMap<>();
    }

    @Override
    public synchronized void write(SeaTunnelRow seaTunnelRow) {
        super.write(seaTunnelRow);
        String filePath = getOrCreateFilePathBeingWritten(seaTunnelRow);
        ExcelGenerator excelGenerator = getOrCreateOutputStream(filePath);
        excelGenerator.writeData(seaTunnelRow);
    }

    @Override
    public synchronized void finishAndCloseFile() {
        Throwable failure = null;
        try {
            for (Map.Entry<String, ExcelGenerator> entry : this.beingWrittenWriter.entrySet()) {
                String filePath = entry.getKey();
                ExcelGenerator generator = entry.getValue();
                try {
                    hadoopFileSystemProxy.createFile(filePath);
                    try (FSDataOutputStream fileOutputStream =
                            hadoopFileSystemProxy.getOutputStream(filePath)) {
                        generator.flushAndCloseExcel(fileOutputStream);
                    }
                    needMoveFiles.put(filePath, getTargetLocation(filePath));
                } catch (IOException e) {
                    RuntimeException wrapped =
                            CommonError.fileOperationFailed("ExcelFile", "write", filePath, e);
                    failure = wrapped;
                    throw wrapped;
                } catch (RuntimeException | Error e) {
                    failure = e;
                    throw e;
                }
            }
        } finally {
            closeAllOpenGenerators(failure);
        }
    }

    @Override
    public synchronized void abortPrepare(String transactionId) {
        Throwable failure = null;
        try {
            super.abortPrepare(transactionId);
        } catch (RuntimeException | Error e) {
            failure = e;
            throw e;
        } finally {
            closeAllOpenGenerators(failure);
        }
    }

    @Override
    public synchronized void close() throws IOException {
        Throwable failure = null;
        try {
            closeAllOpenGenerators(null);
        } catch (RuntimeException | Error e) {
            failure = e;
            throw e;
        } finally {
            try {
                super.close();
            } catch (IOException | RuntimeException | Error closeException) {
                if (failure != null) {
                    failure.addSuppressed(closeException);
                } else {
                    throw closeException;
                }
            }
        }
    }

    private void closeAllOpenGenerators(Throwable primaryFailure) {
        Throwable closeFailure = null;
        try {
            for (ExcelGenerator generator : this.beingWrittenWriter.values()) {
                if (generator == null) {
                    continue;
                }
                try {
                    generator.close();
                } catch (IOException | RuntimeException | Error e) {
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(e);
                    } else if (closeFailure == null) {
                        closeFailure = e;
                    } else {
                        closeFailure.addSuppressed(e);
                    }
                }
            }
        } finally {
            this.beingWrittenWriter.clear();
        }
        if (primaryFailure == null && closeFailure != null) {
            if (closeFailure instanceof RuntimeException) {
                throw (RuntimeException) closeFailure;
            }
            if (closeFailure instanceof Error) {
                throw (Error) closeFailure;
            }
            throw CommonError.fileOperationFailed("ExcelFile", "close", "", closeFailure);
        }
    }

    @Override
    public ExcelGenerator getOrCreateOutputStream(@NonNull String filePath) {
        ExcelGenerator excelGenerator = this.beingWrittenWriter.get(filePath);
        if (excelGenerator == null) {
            excelGenerator =
                    new ExcelGenerator(sinkColumnsIndexInRow, seaTunnelRowType, fileSinkConfig);
            this.beingWrittenWriter.put(filePath, excelGenerator);
        }
        return excelGenerator;
    }
}
