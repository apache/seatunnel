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

package org.apache.seatunnel.transform.split;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.common.utils.SerializationUtils;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class GenerateLegacySplitFixture {
    private static final String HEADER =
            "# Licensed to the Apache Software Foundation (ASF) under one or more\n"
                    + "# contributor license agreements.  See the NOTICE file distributed with\n"
                    + "# this work for additional information regarding copyright ownership.\n"
                    + "# The ASF licenses this file to You under the Apache License, Version 2.0\n"
                    + "# (the \"License\"); you may not use this file except in compliance with\n"
                    + "# the License.  You may obtain a copy of the License at\n"
                    + "#\n"
                    + "#    http://www.apache.org/licenses/LICENSE-2.0\n"
                    + "#\n"
                    + "# Unless required by applicable law or agreed to in writing, software\n"
                    + "# distributed under the License is distributed on an \"AS IS\" BASIS,\n"
                    + "# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n"
                    + "# See the License for the specific language governing permissions and\n"
                    + "# limitations under the License.\n"
                    + "-----BEGIN BASE64-----\n";

    public static void main(String[] args) throws Exception {
        boolean pinnedUid = false;
        boolean splitFieldIndexFinal = false;
        for (Field field : SplitTransform.class.getDeclaredFields()) {
            if (field.getName().equals("serialVersionUID")) {
                pinnedUid = true;
            }
            if (field.getName().equals("splitFieldIndex")) {
                splitFieldIndexFinal = Modifier.isFinal(field.getModifiers());
            }
        }
        if (pinnedUid || !splitFieldIndexFinal) {
            throw new IllegalStateException("Load the pre-#13906 SplitTransform first");
        }
        Map<String, Object> config = new HashMap<>();
        config.put("separator", " ");
        config.put("split_field", "name");
        config.put("output_fields", Arrays.asList("first_name", "last_name"));
        PhysicalColumn id = PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null);
        PhysicalColumn name =
                PhysicalColumn.of("name", BasicType.STRING_TYPE, 32, true, null, null);
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("test", "test", "xyz"),
                        TableSchema.builder().column(id).column(name).build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null);
        SplitMultiCatalogTransform transform =
                new SplitMultiCatalogTransform(
                        Collections.singletonList(table), ReadonlyConfig.fromMap(config));
        byte[] bytes = SerializationUtils.serialize(transform);
        String payload =
                HEADER
                        + new String(
                                Base64.getMimeEncoder(76, new byte[] {'\n'}).encode(bytes),
                                StandardCharsets.US_ASCII);
        Files.write(Paths.get(args[0]), payload.getBytes(StandardCharsets.US_ASCII));
    }
}
