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

package org.apache.seatunnel.connectors.seatunnel.hudi.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SchemaSaveMode;

import lombok.Builder;
import lombok.Data;
import lombok.ToString;

import java.io.Serializable;
import java.util.List;
import java.util.Optional;

@Data
@Builder(builderClassName = "Builder")
public class HudiSinkConfig implements Serializable {

    private static final long serialVersionUID = 2L;

    private String tableDfsPath;

    private List<HudiTableConfig> tableList;

    private String confFilesPath;

    @ToString.Exclude private String kerberosPrincipal;

    @ToString.Exclude private String kerberosKeytabPath;

    @ToString.Exclude private String krb5Path;

    private SchemaSaveMode schemaSaveMode;

    private DataSaveMode dataSaveMode;

    private HudiSemantics semantics;

    public static HudiSinkConfig of(ReadonlyConfig config) {
        Builder builder = HudiSinkConfig.builder();
        Optional<SchemaSaveMode> optionalSchemaSaveMode =
                config.getOptional(HudiSinkOptions.SCHEMA_SAVE_MODE);
        Optional<DataSaveMode> optionalDataSaveMode =
                config.getOptional(HudiSinkOptions.DATA_SAVE_MODE);

        builder.tableDfsPath(config.get(HudiSinkOptions.TABLE_DFS_PATH));
        builder.confFilesPath(config.get(HudiSinkOptions.CONF_FILES_PATH));
        builder.kerberosPrincipal(
                config.getOptional(HudiSinkOptions.KERBEROS_PRINCIPAL).orElse(null));
        builder.kerberosKeytabPath(
                config.getOptional(HudiSinkOptions.KERBEROS_KEYTAB_PATH).orElse(null));
        builder.krb5Path(config.getOptional(HudiSinkOptions.KRB5_PATH).orElse(null));
        builder.tableList(HudiTableConfig.of(config));

        builder.schemaSaveMode(
                optionalSchemaSaveMode.orElseGet(HudiSinkOptions.SCHEMA_SAVE_MODE::defaultValue));
        builder.dataSaveMode(
                optionalDataSaveMode.orElseGet(HudiSinkOptions.DATA_SAVE_MODE::defaultValue));
        builder.semantics(
                config.getOptional(HudiSinkOptions.SEMANTICS)
                        .orElseGet(HudiSinkOptions.SEMANTICS::defaultValue));
        return builder.build();
    }

    /**
     * Whether the sink writes with the two-phase commit protocol of the engine.
     *
     * @return true when the sink must only commit after a checkpoint completes
     */
    public boolean isExactlyOnce() {
        return HudiSemantics.EXACTLY_ONCE.equals(semantics);
    }
}
