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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportParallelism;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiConnectorException;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiErrorCode;
import org.apache.seatunnel.connectors.seatunnel.hudi.util.HudiAuthenticationContext;
import org.apache.seatunnel.connectors.seatunnel.hudi.util.HudiUtil;

import org.apache.hadoop.conf.Configuration;

import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.List;

/** Bounded source that reads the latest snapshot of a COPY_ON_WRITE Hudi table. */
public class HudiSource
        implements SeaTunnelSource<SeaTunnelRow, HudiSourceSplit, HudiSourceState>,
                SupportParallelism {

    private static final long serialVersionUID = 1L;

    private final ReadonlyConfig config;
    private final HudiSnapshot snapshot;

    public HudiSource(ReadonlyConfig config) {
        // SNAPSHOT is the only query type. Reading the option rejects every other value.
        config.get(HudiSourceOptions.QUERY_TYPE);
        this.config = config;
        this.snapshot =
                withAuthentication(
                        configuration ->
                                HudiSnapshot.latest(
                                        configuration, config.get(HudiSourceOptions.TABLE_PATH)));
    }

    @Override
    public String getPluginName() {
        return HudiSourceFactory.IDENTIFIER;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return Collections.singletonList(snapshot.getCatalogTable());
    }

    @Override
    public SourceReader<SeaTunnelRow, HudiSourceSplit> createReader(SourceReader.Context context) {
        return new HudiSourceReader(context, this::createAuthentication, snapshot);
    }

    @Override
    public SourceSplitEnumerator<HudiSourceSplit, HudiSourceState> createEnumerator(
            SourceSplitEnumerator.Context<HudiSourceSplit> context) {
        return restoreEnumerator(context, snapshot.initialState());
    }

    @Override
    public SourceSplitEnumerator<HudiSourceSplit, HudiSourceState> restoreEnumerator(
            SourceSplitEnumerator.Context<HudiSourceSplit> context, HudiSourceState state) {
        // A job that is submitted again with a savepoint resolves the latest commit again, but has
        // to go on with the commit that it was reading.
        HudiSnapshot restored = snapshot.restore(state);
        return new HudiSourceSplitEnumerator(
                context, () -> withAuthentication(restored::plan), state);
    }

    private HudiAuthenticationContext createAuthentication() {
        return new HudiAuthenticationContext(
                HudiUtil.getConfiguration(config.get(HudiSourceOptions.CONF_FILES_PATH)),
                config.get(HudiSourceOptions.KERBEROS_PRINCIPAL),
                config.get(HudiSourceOptions.KERBEROS_KEYTAB_PATH),
                config.get(HudiSourceOptions.KRB5_PATH));
    }

    private <T> T withAuthentication(TableAction<T> action) {
        HudiAuthenticationContext authentication = createAuthentication();
        PrivilegedExceptionAction<T> privilegedAction =
                () -> action.run(authentication.getConfiguration());
        try {
            return authentication.execute(privilegedAction, HudiSource::describeFailure);
        } finally {
            authentication.close(() -> null);
        }
    }

    /**
     * With Kerberos, the messages of other libraries may contain credentials, so only the errors of
     * this connector are kept as they are.
     */
    static RuntimeException describeFailure(Exception error) {
        return error instanceof HudiConnectorException
                ? (HudiConnectorException) error
                : new HudiConnectorException(
                        HudiErrorCode.READ_TABLE_FAILED,
                        HudiAuthenticationContext.failureCategory(error));
    }

    private interface TableAction<T> {
        T run(Configuration configuration) throws Exception;
    }
}
