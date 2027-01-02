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

package org.apache.seatunnel.connectors.seatunnel.starrocks.client;

import org.apache.seatunnel.shade.org.apache.commons.lang3.EnumUtils;

import org.apache.seatunnel.common.utils.function.FunctionWithException;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SinkConfig;

import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;

import com.github.luben.zstd.Zstd;
import lombok.RequiredArgsConstructor;
import net.jpountz.lz4.LZ4FrameOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import static net.jpountz.lz4.LZ4FrameOutputStream.BLOCKSIZE.SIZE_256KB;

/** Encodes each JSON Stream Load request as a single payload before HTTP retries or redirects. */
@RequiredArgsConstructor
enum StreamLoadCompression {
    NO_COMPRESSION(data -> data),
    ZSTD(data -> Zstd.compress(data, 1)),
    LZ4_FRAME(stream(out -> new LZ4FrameOutputStream(out, SIZE_256KB))),
    GZIP(stream(GZIPOutputStream::new)),
    BZIP2(stream(BZip2CompressorOutputStream::new));

    private final FunctionWithException<byte[], byte[], IOException> encoder;

    byte[] compress(byte[] data) throws IOException {
        return encoder.apply(data);
    }

    static StreamLoadCompression from(SinkConfig config) {
        if (config.getLoadFormat() != SinkConfig.StreamLoadFormat.JSON) {
            return NO_COMPRESSION;
        }
        String codec = null;
        for (Map.Entry<String, Object> entry : config.getStreamLoadProps().entrySet()) {
            String key = entry.getKey();
            if (!"compression".equalsIgnoreCase(key) && !"Content-Encoding".equalsIgnoreCase(key)) {
                continue;
            }
            if (codec != null) {
                throw new IllegalArgumentException(
                        "Specify only one of compression and Content-Encoding in starrocks.config");
            }
            codec = entry.getValue().toString().trim();
        }
        if (codec == null || codec.isEmpty()) {
            return NO_COMPRESSION;
        }
        StreamLoadCompression compression =
                EnumUtils.getEnumIgnoreCase(StreamLoadCompression.class, codec);
        if (compression == null) {
            throw new IllegalArgumentException(
                    "Unsupported StarRocks JSON Stream Load compression: " + codec);
        }
        return compression;
    }

    private static FunctionWithException<byte[], byte[], IOException> stream(
            FunctionWithException<OutputStream, OutputStream, IOException> factory) {
        return data -> {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            try (OutputStream out = factory.apply(buffer)) {
                out.write(data);
            }
            return buffer.toByteArray();
        };
    }
}
