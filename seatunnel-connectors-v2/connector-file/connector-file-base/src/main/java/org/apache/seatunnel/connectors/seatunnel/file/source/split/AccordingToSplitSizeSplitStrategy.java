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
package org.apache.seatunnel.connectors.seatunnel.file.source.split;

import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.exception.FileConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.HadoopFileSystemProxy;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.security.AccessControlException;

import lombok.extern.slf4j.Slf4j;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.charset.Charset;
import java.nio.file.AccessDeniedException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

/**
 * {@link AccordingToSplitSizeSplitStrategy} defines a split strategy for text-like files by using
 * {@code rowDelimiter} as the minimum indivisible unit and generating {@link FileSourceSplit}s by
 * merging one or more contiguous rows according to the configured split size.
 *
 * <p>This strategy will never break a row delimiter, ensuring each split starts at a row boundary.
 *
 * <p>To avoid scanning the whole file for large files, this strategy uses {@link FSDataInputStream}
 * seek to locate the next delimiter around each split boundary.
 */
@Slf4j
public class AccordingToSplitSizeSplitStrategy implements FileSplitStrategy, Closeable {

    private static final int BUFFER_SIZE = 64 * 1024;
    private static final long HEADER_END_NOT_FOUND = -1L;

    private final HadoopFileSystemProxy hadoopFileSystemProxy;
    private final long skipHeaderRowNumber;
    private final long splitSize;
    /** The row delimiter in code units, so that it never matches across two characters. */
    private final long[] delimiter;
    /**
     * For each position, the length of the longest delimiter prefix that also ends there, as in
     * {@code StreamLineSplitter}. After a mismatch the search goes on with it, so {@code ||#} is
     * found in {@code |||#}.
     */
    private final int[] delimiterPrefix;
    /** The bytes of one code unit, for example 2 in {@code UTF-16LE} and 1 in {@code UTF-8}. */
    private final int unitLength;
    /** Whether the charset writes a byte order mark, as {@code UTF-16} does. */
    private final boolean delimiterWithByteOrderMark;

    /** Whether the readers also end a line at the other line ends, as {@code readLine} does. */
    private final boolean lineEndDelimiter;

    private final long carriageReturn;
    private final long lineFeed;

    public AccordingToSplitSizeSplitStrategy(
            HadoopConf hadoopConf,
            String rowDelimiter,
            long skipHeaderRowNumber,
            String encodingName,
            long splitSize) {
        if (splitSize <= 0) {
            throw new SeaTunnelRuntimeException(
                    FileConnectorErrorCode.FILE_SPLIT_SIZE_ILLEGAL,
                    String.format(
                            "file_split_size must be greater than 0 when enable_file_split=true, but got: %d",
                            splitSize));
        }
        if (rowDelimiter == null || rowDelimiter.isEmpty()) {
            throw new SeaTunnelRuntimeException(
                    FileConnectorErrorCode.FILE_SPLIT_FAIL, "rowDelimiter must not be empty");
        }
        this.hadoopFileSystemProxy = new HadoopFileSystemProxy(hadoopConf);
        this.skipHeaderRowNumber = skipHeaderRowNumber;
        this.splitSize = splitSize;
        Charset charset = Charset.forName(encodingName);
        byte[] delimiterBytes = rowDelimiter.getBytes(charset);
        if (delimiterBytes.length == 0) {
            throw new SeaTunnelRuntimeException(
                    FileConnectorErrorCode.FILE_SPLIT_FAIL,
                    "rowDelimiter must not be empty after encoding");
        }
        this.delimiterWithByteOrderMark =
                (rowDelimiter + rowDelimiter).getBytes(charset).length < 2 * delimiterBytes.length;
        this.lineEndDelimiter =
                "\n".equals(rowDelimiter)
                        || "\r".equals(rowDelimiter)
                        || "\r\n".equals(rowDelimiter);
        byte[] lineFeedBytes = "\n".getBytes(charset);
        this.unitLength = lineFeedBytes.length;
        this.carriageReturn = toLong("\r".getBytes(charset), 0, unitLength);
        this.lineFeed = toLong(lineFeedBytes, 0, unitLength);
        this.delimiter = new long[delimiterBytes.length / unitLength];
        for (int i = 0; i < delimiter.length; i++) {
            delimiter[i] = toLong(delimiterBytes, i * unitLength, unitLength);
        }
        this.delimiterPrefix = new int[delimiter.length];
        for (int i = 1; i < delimiter.length; i++) {
            delimiterPrefix[i] = matchNext(delimiterPrefix[i - 1], delimiter[i]);
        }
    }

    /**
     * @param matched the number of delimiter units matched so far, less than the whole delimiter
     * @param unit the next unit
     * @return the number of delimiter units matched after {@code unit}
     */
    private int matchNext(int matched, long unit) {
        while (matched > 0 && unit != delimiter[matched]) {
            matched = delimiterPrefix[matched - 1];
        }
        return unit == delimiter[matched] ? matched + 1 : 0;
    }

    private static long toLong(byte[] bytes, int offset, int length) {
        long value = 0;
        for (int i = offset; i < offset + length; i++) {
            value = value << 8 | bytes[i] & 0xFF;
        }
        return value;
    }

    @Override
    public List<FileSourceSplit> split(String tableId, String filePath) {
        String normalizedPath = normalizePath(filePath);
        List<FileSourceSplit> splits = new ArrayList<>();
        long fileSize = safeGetFileSize(normalizedPath);
        if (fileSize == 0) {
            return splits;
        }
        if (delimiterWithByteOrderMark) {
            // The encoded delimiter starts with a byte order mark, so it can only match by
            // accident, for example when a value ends with U+FEFF.
            log.warn(
                    "The configured encoding writes a byte order mark, so the row delimiter cannot be found in file [{}]. The file is read as one split.",
                    normalizedPath);
            splits.add(new FileSourceSplit(tableId, normalizedPath));
            return splits;
        }
        try (FSDataInputStream input = hadoopFileSystemProxy.getInputStream(normalizedPath)) {
            long currentStart = 0;
            if (skipHeaderRowNumber > 0) {
                currentStart = skipLinesUsingBuffer(input, skipHeaderRowNumber);
                if (currentStart == HEADER_END_NOT_FOUND) {
                    log.warn(
                            "The first {} line(s) of file [{}] do not end with the configured row delimiter in the configured encoding. The file is read as one split.",
                            skipHeaderRowNumber,
                            normalizedPath);
                    splits.add(new FileSourceSplit(tableId, normalizedPath));
                    return splits;
                }
            }
            while (currentStart < fileSize) {
                long tentativeEnd = currentStart + splitSize;
                if (tentativeEnd >= fileSize) {
                    splits.add(
                            new FileSourceSplit(
                                    tableId,
                                    normalizedPath,
                                    currentStart,
                                    fileSize - currentStart));
                    break;
                }
                long actualEnd =
                        findNextDelimiterWithSeek(input, currentStart, tentativeEnd, fileSize);
                if (actualEnd <= currentStart) {
                    actualEnd = tentativeEnd;
                }
                splits.add(
                        new FileSourceSplit(
                                tableId, normalizedPath, currentStart, actualEnd - currentStart));
                currentStart = actualEnd;
            }
            return splits;
        } catch (IOException e) {
            throw mapToRuntimeException(normalizedPath, "Split file", e);
        }
    }

    private long safeGetFileSize(String filePath) {
        try {
            return hadoopFileSystemProxy.getFileStatus(filePath).getLen();
        } catch (IOException e) {
            throw mapToRuntimeException(filePath, "Get file status", e);
        }
    }

    private static SeaTunnelRuntimeException mapToRuntimeException(
            String filePath, String operation, IOException e) {
        IOException unwrapped = unwrapRemoteException(e);
        FileConnectorErrorCode errorCode = mapIOExceptionToErrorCode(unwrapped);
        String message =
                String.format(
                        "%s for [%s] failed, cause=%s: %s",
                        operation,
                        filePath,
                        unwrapped.getClass().getSimpleName(),
                        unwrapped.getMessage());
        return new SeaTunnelRuntimeException(errorCode, message, unwrapped);
    }

    private static FileConnectorErrorCode mapIOExceptionToErrorCode(IOException e) {
        if (hasCause(e, FileNotFoundException.class) || hasCause(e, NoSuchFileException.class)) {
            return FileConnectorErrorCode.FILE_NOT_FOUND;
        }
        if (hasCause(e, AccessDeniedException.class) || hasCause(e, AccessControlException.class)) {
            return FileConnectorErrorCode.FILE_ACCESS_DENIED;
        }
        if (hasCause(e, SocketTimeoutException.class)
                || hasCause(e, InterruptedIOException.class)) {
            return FileConnectorErrorCode.FILE_IO_TIMEOUT;
        }
        return FileConnectorErrorCode.FILE_READ_FAILED;
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> type) {
        Throwable current = throwable;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static IOException unwrapRemoteException(IOException e) {
        if (e instanceof RemoteException) {
            return ((RemoteException) e)
                    .unwrapRemoteException(
                            FileNotFoundException.class,
                            NoSuchFileException.class,
                            AccessControlException.class,
                            AccessDeniedException.class,
                            SocketTimeoutException.class,
                            InterruptedIOException.class);
        }
        return e;
    }

    /**
     * Finds the end of the header.
     *
     * <p>The readers end a line at {@code \n}, {@code \r} and {@code \r\n}, whichever of them is
     * the row delimiter. If the header has more of these line ends than row delimiters, the
     * position after the row delimiters is behind the first data rows, so it must not be used.
     *
     * @return the position after {@code skipLines} row delimiters, or {@link #HEADER_END_NOT_FOUND}
     *     when the file has fewer of them, or when a header line has another line end
     */
    private long skipLinesUsingBuffer(FSDataInputStream input, long skipLines) throws IOException {
        input.seek(0);
        byte[] buffer = new byte[BUFFER_SIZE];
        int matched = 0;
        long lines = 0;
        long lineEnds = 0;
        long current = 0;
        boolean afterCarriageReturn = false;
        long pos = 0;
        int n;
        while ((n = input.read(buffer)) != -1) {
            for (int i = 0; i < n; i++) {
                pos++;
                current = current << 8 | buffer[i] & 0xFF;
                if (pos % unitLength != 0) {
                    continue;
                }
                long unit = current;
                current = 0;
                if (unit == carriageReturn || unit == lineFeed && !afterCarriageReturn) {
                    lineEnds++;
                }
                afterCarriageReturn = unit == carriageReturn;
                matched = matchNext(matched, unit);
                if (matched == delimiter.length) {
                    matched = 0;
                    lines++;
                    if (lines >= skipLines) {
                        return lineEndDelimiter && lineEnds > lines ? HEADER_END_NOT_FOUND : pos;
                    }
                }
            }
        }
        return HEADER_END_NOT_FOUND;
    }

    /**
     * Finds the end of the first row delimiter that ends at or after {@code startPos}.
     *
     * <p>The scan must not start inside an earlier delimiter whose rest can begin a new match: with
     * {@code --}, the second hyphen and the minus sign of the next row look like a delimiter. For
     * such a delimiter the scan starts at the row start {@code splitStart}. For any other delimiter
     * it is enough to go back to the first unit of a delimiter that ends at {@code startPos}.
     */
    private long findNextDelimiterWithSeek(
            FSDataInputStream input, long splitStart, long startPos, long fileSize)
            throws IOException {
        long scanStart = splitStart;
        if (delimiterPrefix[delimiter.length - 1] == 0) {
            long lookBack = startPos - (delimiter.length * unitLength - 1);
            // Round up to a whole unit
            lookBack += Math.floorMod(-lookBack, (long) unitLength);
            scanStart = Math.max(splitStart, lookBack);
        }
        input.seek(scanStart);
        byte[] buffer = new byte[BUFFER_SIZE];
        int matched = 0;
        long current = 0;
        long pos = scanStart;
        int n;
        while ((n = input.read(buffer)) != -1) {
            for (int i = 0; i < n; i++) {
                pos++;
                current = current << 8 | buffer[i] & 0xFF;
                if (pos % unitLength != 0) {
                    continue;
                }
                long unit = current;
                current = 0;
                matched = matchNext(matched, unit);
                if (matched == delimiter.length) {
                    if (pos >= startPos) {
                        return pos;
                    }
                    matched = 0;
                }
            }
        }
        return Math.min(fileSize, pos);
    }

    @Override
    public void close() throws IOException {
        hadoopFileSystemProxy.close();
    }

    private static String normalizePath(String filePath) {
        if (filePath == null) {
            return null;
        }
        if (filePath.contains("://")) {
            return filePath;
        }
        if (filePath.length() >= 3
                && Character.isLetter(filePath.charAt(0))
                && filePath.charAt(1) == ':'
                && (filePath.charAt(2) == '\\' || filePath.charAt(2) == '/')) {
            return Paths.get(filePath).toUri().toString();
        }
        return filePath;
    }
}
