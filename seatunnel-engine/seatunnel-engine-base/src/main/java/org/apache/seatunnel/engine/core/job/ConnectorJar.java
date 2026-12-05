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

package org.apache.seatunnel.engine.core.job;

import java.util.ServiceLoader;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;

/**
 * Contents and identity of a connector or common plugin archive. The packaged transport may supply
 * a wire-compatible concrete type through {@link ConnectorJarFactory}.
 */
public class ConnectorJar {

    protected byte[] connectorJarID;

    protected ConnectorJarType type;

    /** The byte buffer storing the actual data. */
    protected byte[] data;

    protected String fileName;

    public ConnectorJar() {}

    protected ConnectorJar(ConnectorJarType type, byte[] data, String fileName) {
        checkNotNull(data);
        if (data.length == 0) {
            throw new IllegalArgumentException("The Jar package file for the connector is empty!");
        }
        checkNotNull(type);
        checkNotNull(fileName);
        this.type = type;
        this.data = data;
        this.fileName = fileName;
    }

    protected ConnectorJar(
            byte[] connectorJarID, ConnectorJarType type, byte[] data, String fileName) {
        checkNotNull(data);
        if (data.length == 0) {
            throw new IllegalArgumentException("The Jar package file for the connector is empty!");
        }
        checkNotNull(connectorJarID);
        checkNotNull(type);
        checkNotNull(fileName);
        this.connectorJarID = connectorJarID;
        this.type = type;
        this.data = data;
        this.fileName = fileName;
    }

    public static ConnectorJar createConnectorJar(
            ConnectorJarType type, byte[] data, String fileName) {
        return FactoryHolder.FACTORY.create(null, type, data, fileName);
    }

    public static ConnectorJar createConnectorJar(
            byte[] connectorJarID, ConnectorJarType type, byte[] data, String fileName) {
        return FactoryHolder.FACTORY.create(checkNotNull(connectorJarID), type, data, fileName);
    }

    private static final class FactoryHolder {
        private static final ConnectorJarFactory FACTORY =
                ServiceLoader.load(ConnectorJarFactory.class, ConnectorJar.class.getClassLoader())
                        .findFirst()
                        .orElse(
                                (id, type, data, name) ->
                                        id == null
                                                ? new ConnectorJar(type, data, name)
                                                : new ConnectorJar(id, type, data, name));
    }

    public byte[] getConnectorJarID() {
        return connectorJarID;
    }

    public ConnectorJarType getType() {
        return type;
    }

    public byte[] getData() {
        return data;
    }

    public String getFileName() {
        return fileName;
    }
}
