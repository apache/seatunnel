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

package org.apache.seatunnel.connectors.selectdb.serialize;

import org.apache.seatunnel.connectors.selectdb.config.SelectDBConfig;
import org.apache.seatunnel.connectors.selectdb.sink.committer.SelectDBCommitInfo;
import org.apache.seatunnel.connectors.selectdb.sink.committer.SelectDBCommitInfoSerializer;
import org.apache.seatunnel.connectors.selectdb.sink.writer.CopySQLBuilder;
import org.apache.seatunnel.connectors.selectdb.sink.writer.LabelGenerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

public class SelectDBCommitInfoSerializerTest {

    private final SelectDBCommitInfoSerializer serializer = new SelectDBCommitInfoSerializer();

    @Test
    void testCommitInfoKeepsItsFormerBytes() throws Exception {
        SelectDBCommitInfo commitInfo = commitInfo(3);
        ByteArrayOutputStream former = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(former)) {
            out.writeUTF(commitInfo.getHostPort());
            out.writeUTF(commitInfo.getClusterName());
            out.writeUTF(commitInfo.getCopySQL());
        }

        byte[] serialized = serializer.serialize(commitInfo);

        Assertions.assertArrayEquals(former.toByteArray(), serialized);
        Assertions.assertEquals(commitInfo, serializer.deserialize(serialized));
    }

    @Test
    void testCommitInfoWithCopySQLTooLongForWriteUTF() throws Exception {
        // The copy SQL lists every file of its checkpoint, and a batch job has one checkpoint.
        SelectDBCommitInfo commitInfo = commitInfo(2000);
        Assertions.assertTrue(commitInfo.getCopySQL().length() > 65535);

        Assertions.assertEquals(
                commitInfo, serializer.deserialize(serializer.serialize(commitInfo)));
    }

    /** The commit info a writer prepares for a checkpoint in which it uploaded the given files. */
    private static SelectDBCommitInfo commitInfo(int files) {
        LabelGenerator labelGenerator =
                new LabelGenerator("0a8b6ffd-5b0c-4a3e-9c1b-6f1c1f4f8d2e_1000000000000000001_0");
        List<String> fileList = new ArrayList<>(files);
        for (int i = 0; i < files; i++) {
            fileList.add(labelGenerator.generateLabel(1, i));
        }
        SelectDBConfig config = new SelectDBConfig();
        config.setTableIdentifier("db.table");
        config.setEnableDelete(false);
        config.setStageLoadProps(new Properties());
        return new SelectDBCommitInfo(
                "localhost:8080", "cluster", new CopySQLBuilder(config, fileList).buildCopySQL());
    }
}
