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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.analyticdb;

import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectFactory;

import com.google.auto.service.AutoService;

/** Selects the AnalyticDB for MySQL dialect when explicitly configured via {@code dialect}. */
@AutoService(JdbcDialectFactory.class)
public class AnalyticDBMySqlDialectFactory implements JdbcDialectFactory {

    @Override
    public String dialectFactoryName() {
        return DatabaseIdentifier.ANALYTICDB_MYSQL;
    }

    @Override
    public boolean acceptsURL(String url) {
        // AnalyticDB for MySQL uses standard jdbc:mysql:// URLs; require explicit dialect
        // selection so existing MySQL configurations continue to select MysqlDialect.
        return false;
    }

    @Override
    public JdbcDialect create() {
        return new AnalyticDBMySqlDialect();
    }

    @Override
    public JdbcDialect create(String compatibleMode, String fieldIde) {
        return fieldIde == null || fieldIde.isEmpty()
                ? create()
                : new AnalyticDBMySqlDialect(fieldIde);
    }
}
