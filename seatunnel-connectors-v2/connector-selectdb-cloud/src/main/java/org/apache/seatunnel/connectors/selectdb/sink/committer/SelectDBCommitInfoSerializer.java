// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.seatunnel.connectors.selectdb.sink.committer;

import org.apache.seatunnel.api.serialization.Serializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** define how to serialize SelectDBCommitInfo. */
public class SelectDBCommitInfoSerializer implements Serializer<SelectDBCommitInfo> {

    /** The longest encoded string {@link DataOutputStream#writeUTF} can write. */
    private static final int MAX_UTF_LENGTH = 65535;

    /**
     * Writes the three fields as strings. The copy SQL lists every file of its checkpoint and can
     * be too long for {@link DataOutputStream#writeUTF}; such a copy SQL is written as an empty
     * string followed by its length and its bytes, so that a shorter one keeps its former bytes.
     */
    @Override
    public byte[] serialize(SelectDBCommitInfo obj) throws IOException {
        try (final ByteArrayOutputStream baos = new ByteArrayOutputStream();
                final DataOutputStream out = new DataOutputStream(baos)) {
            out.writeUTF(obj.getHostPort());
            out.writeUTF(obj.getClusterName());
            String copySQL = obj.getCopySQL();
            if (writeUTFLength(copySQL) <= MAX_UTF_LENGTH) {
                out.writeUTF(copySQL);
            } else {
                byte[] copySQLBytes = copySQL.getBytes(StandardCharsets.UTF_8);
                out.writeUTF("");
                out.writeInt(copySQLBytes.length);
                out.write(copySQLBytes);
            }
            out.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public SelectDBCommitInfo deserialize(byte[] serialized) throws IOException {
        try (final ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
                final DataInputStream in = new DataInputStream(bais)) {
            final String hostPort = in.readUTF();
            final String clusterName = in.readUTF();
            String copySQL = in.readUTF();
            if (copySQL.isEmpty() && in.available() > 0) {
                byte[] copySQLBytes = new byte[in.readInt()];
                in.readFully(copySQLBytes);
                copySQL = new String(copySQLBytes, StandardCharsets.UTF_8);
            }
            return new SelectDBCommitInfo(hostPort, clusterName, copySQL);
        }
    }

    /** The number of bytes {@link DataOutputStream#writeUTF} needs for the string. */
    private static long writeUTFLength(String value) {
        long length = 0;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c >= 0x0001 && c <= 0x007F) {
                length += 1;
            } else if (c <= 0x07FF) {
                length += 2;
            } else {
                length += 3;
            }
        }
        return length;
    }
}
